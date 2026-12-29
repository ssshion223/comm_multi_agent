"""离线验证历史采集、跨智能体传输、候选筛选和第四步联合评分。"""
import importlib.util
import json
import os
from collections import deque
from math import hypot
from pathlib import Path
from random import Random
import sys
import unittest
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ops_agent.data_class import Node, Link, NetworkTopology, Service, QoS, Cluster, ClusterGraph, OpsSnapshot
from ops_agent.reliability_history import ReliabilityHistory, apply_events
from resctl_agent.routing.dynamic_reliability import DynamicReliability, summarize_intervals
from resctl_agent.routing.workflow import RoutingWorkflow


def offline(name, file):
    spec = importlib.util.spec_from_file_location(name, ROOT / file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


Analyzer = offline('ops_agent.offline.budget', 'ops_agent/perception/link_budget_analyzer.py').LinkBudgetAnalyzer
Topology = offline('ops_agent.offline.topo', 'ops_agent/perception/topology_manager.py').TopologyManager
serialize = offline('ops_agent.offline.wire', 'ops_agent/a2a/serializer.py').serialize
decode = offline('resctl_agent.offline.wire', 'resctl_agent/a2a/serializer.py').decode_input
with patch.dict(sys.modules, {'http_utility': Mock()}):
    Sensor = offline('ops_agent.offline.sensor', 'ops_agent/perception/network_sensor.py').NetworkSensor


def flow(sid='TSV1', rate=20, priority=4, reverse=False):
    src, dst, route = ('C', 'A', ['BC', 'AB']) if reverse else ('A', 'C', ['AB', 'BC'])
    return Service(sid, 'background' if sid.startswith('BGV') else 'test', 'data',
                   src, dst, priority, True, QoS(10, 5, rate, .01, .04), route)


def change(t, lid, event):
    return dict(tsUs=t, type='link_state_changed', payload=dict(linkId=lid, event=event))


class DynamicTest(unittest.TestCase):
    def setUp(self):
        # 仅隔离时间权重，逐段核对原始合格时间，仍使用统一的方案比较逻辑。
        env = patch.dict(os.environ, {"ROUTING_HALF_LIFE_S": "0",
                                      "ROUTING_TOLERANCE": "0.005",
                                      "ROUTING_CONTINUITY_WEIGHT": "0.20",
                                      "ROUTING_HORIZON_S": "100",
                                      "ROUTING_SWITCH_FALLBACK_S": "1",
                                      "ROUTING_CONTINUITY_MIN_GOOD_S": "30"})
        env.start()
        self.addCleanup(env.stop)
        self.manager = Topology()
        self.net = self.manager.topology = NetworkTopology(
            {n: Node(n, 'ground', None, True) for n in 'ABCD'}, {}, {n: {} for n in 'ABCD'})
        self.add('AB')
        self.add('BC')
        self.graph = ClusterGraph({'c': Cluster('c', 'A', set(self.net.nodes), self.net.adjacency, {})}, {}, {})
        self.budget = Analyzer()
        self.budget.services = {'TSV1': flow()}
        self.history = ReliabilityHistory(0)
        self.client = Mock()
        self.workflow = RoutingWorkflow.__new__(RoutingWorkflow)
        self.workflow.install_samples = deque(maxlen=31)

    def add(self, lid):
        a, b = lid
        self.net.links[lid] = Link(lid, '5g', a, b, True, QoS(1, 1, 100, .001, .01))
        self.net.adjacency[a].setdefault(b, set()).add(lid)
        self.net.adjacency[b].setdefault(a, set()).add(lid)

    def record(self, t):
        self.services = self.budget.link_budget_compute(self.net)
        self.history.record(t, self.net, self.budget.residual_bw)

    def batch(self, until, *events):
        stamp = apply_events(self.history, self.manager, self.budget, events, self.client, until)
        self.record(stamp)
        self.history.advance(until)

    def state(self, history=None):
        snap = OpsSnapshot(self.budget.residual_bw, self.net, self.graph, self.services,
                           reliability_history=self.history.snapshot() if history is None else history)
        data = decode(json.loads(json.dumps(serialize(snap)), parse_int=float))
        state = self.workflow._initial_state(data)
        state.update(self.workflow._path_finder(state))
        return state

    def plan(self, history=None):
        return self.workflow._route_planner(self.state(history))['planning_result']

    def score(self):
        return self.plan().solver_info['reliability_by_service']['TSV1']

    def test_300_seconds(self):
        self.budget.services['TSV1'].requirement.bandwidth_bps = 20_000_000
        self.net.links['BC'].link_qos.bandwidth_bps = 100_000_000
        for t, bw in [(0, 50), (100, 30), (160, 10), (200, 0), (250, 40)]:
            self.net.links['AB'].link_qos.bandwidth_bps = bw * 1_000_000
            self.record(t * 1_000_000)
        self.batch(300_000_000)
        info = self.plan().solver_info
        self.assertEqual(info['history_duration_us'], 300_000_000)
        self.assertEqual(info['reliability_by_service']['TSV1'], .7)
        self.assertEqual(info['weighted_reliability'], 2.8)
        report = info['history_by_service']['TSV1']
        self.assertEqual(report['bad_intervals'], 1)
        self.assertEqual(report['longest_bad_us'], 90_000_000)
        self.assertAlmostEqual(report['continuity'], (160**2 + 50**2) / 210**2)

    def two_paths(self, end_of_outage):
        self.add('AD')
        self.add('DC')
        self.record(0)
        events = []
        # AB 的合格段为 20、20、20、20 秒，AD 为 40、40 秒（恢复时刻为 60 秒时）。
        for a, b in [(20, 26), (46, 53), (73, 80)]:
            events.extend([change(a*10**6, 'AB', 'link_down'), change(b*10**6, 'AB', 'link_up')])
        self.batch(100_000_000, *events, change(40_000_000, 'AD', 'link_down'),
                   change(end_of_outage, 'AD', 'link_up'))

    @patch.dict(os.environ, {"ROUTING_SWITCH_FALLBACK_S": "0"})
    def test_equal_availability_prefers_continuity(self):
        self.two_paths(60_000_000)
        plan = self.plan()
        self.assertEqual(plan.accepted['TSV1'].link_ids, ('AD', 'DC'))
        self.assertEqual(plan.solver_info['weighted_reliability'], 3.2)
        self.assertEqual(plan.solver_info['weighted_continuity'], 2.0)
        self.assertEqual(plan.solver_info['history_by_service']['TSV1'], dict(
            good_us=80_000_000, bad_us=20_000_000, bad_intervals=1, longest_bad_us=20_000_000,
            current_good_us=40_000_000, continuity=.5))

    @patch.dict(os.environ, {"ROUTING_TOLERANCE": "0"})
    def test_one_microsecond_advantage_wins_with_zero_tolerance(self):
        self.two_paths(60_000_001)
        plan = self.plan()
        self.assertEqual(plan.accepted['TSV1'].link_ids, ('AB', 'BC'))
        report = plan.solver_info['history_by_service']['TSV1']
        self.assertEqual(report['continuity'], .25)
        self.assertEqual(report['bad_intervals'], 3)

    @patch.dict(os.environ, {"ROUTING_SWITCH_FALLBACK_S": "0"})
    def test_continuity_before_peak_on_shared_resources(self):
        self.budget.services['TSV2'] = flow('TSV2', 20, 2)
        self.two_paths(60_000_000)
        plan = self.plan()
        self.assertEqual(plan.solver_info['method'], 'input_cost_selected_exact_search')
        self.assertEqual([p.link_ids for p in plan.accepted.values()], [('AD','DC')]*2)
        self.assertEqual(plan.solver_info['weighted_continuity'], 3.0)

    @patch.dict(os.environ, {"ROUTING_SWITCH_FALLBACK_S": "0"})
    def test_local_search_matches_full_recalculation(self):
        # 8 条业务各 2 个候选，使规划器走多起点和局部换路分支。
        self.budget.services = {f'TSV{i}': flow(f'TSV{i}', 8, i) for i in range(1, 9)}
        self.two_paths(60_000_000)
        result = self.plan()
        self.assertEqual(result.solver_info['method'], 'capacity_aware_multistart_with_local_exchanges')
        self.assertEqual(len(result.accepted), 8)
        self.assertTrue(all(p.link_ids == ('AD','DC') for p in result.accepted.values()))
        self.assertEqual(result.solver_info['peak_utilization'], .64)
        self.assertEqual(result.solver_info['weighted_reliability'], 28.8)
        self.assertEqual(result.solver_info['weighted_continuity'], 18.0)
        self.assertEqual(result.link_load_bps, {'pos-AD': 64, 'pos-DC': 64})

    def test_no_history_and_no_outages(self):
        self.record(0)
        fixed = self.plan().solver_info
        self.assertIsNone(fixed['weighted_continuity'])
        self.assertEqual(fixed['history_by_service'], {})
        self.batch(90)
        self.assertEqual(self.plan().solver_info['history_by_service']['TSV1'],
                         dict(good_us=90, bad_us=0, bad_intervals=0, longest_bad_us=0,
                              current_good_us=90, continuity=1.0))

    def test_interval_union_randomized(self):
        # 用每微秒的布尔值独立检查相交、相邻、嵌套、观察期末恢复等情形。
        from itertools import groupby
        rng = Random(104)
        for _ in range(200):
            intervals = [tuple(sorted(rng.sample(range(101), 2))) for _ in range(rng.randrange(12))]
            good = [not any(a <= t < b for a,b in intervals) for t in range(100)]
            runs = [(ok, len(list(group))) for ok, group in groupby(good)]
            bad = [n for ok,n in runs if not ok]
            expected = (sum(good), sum(n*n for ok,n in runs if ok), len(bad), max(bad, default=0),
                        runs[-1][1] if good[-1] else 0, None)
            self.assertEqual(summarize_intervals(100, intervals), expected)

    def test_degraded_parameters_overlap_node_and_background(self):
        self.budget.services['BGV1'] = flow('BGV1', 90)
        self.budget.services['BGV1'].status = False
        self.record(0)
        def params(t, delay):
            event = change(t, 'AB', 'param_change')
            event['payload']['params'] = dict(delayMs=delay, jitterMs=1, bandwidthBps=100,
                                             ber=.001, packetLossRate=.01)
            return event
        def node(t, state):
            return dict(tsUs=t, type='node_state_changed', payload=dict(nodeId='B', state=state))
        def bg(t, status):
            return dict(tsUs=t, type='service_state_changed',
                        payload=dict(serviceId='BGV1', status=status, pathChanged=False))
        self.batch(100, params(10,20), node(20,'offline'), params(30,1), node(40,'online'),
                   bg(40,'running'), bg(60,'stopped'))
        self.assertEqual(self.plan().solver_info['history_by_service']['TSV1'],
                         dict(good_us=50, bad_us=50, bad_intervals=1, longest_bad_us=50,
                              current_good_us=40, continuity=.68))

    def test_overlapping_failures_in_one_poll(self):
        self.record(0)
        self.batch(100, change(70, 'BC', 'link_up'), change(20, 'AB', 'link_down'),
                   change(40, 'BC', 'link_down'), change(60, 'AB', 'link_up'))
        self.assertEqual(self.score(), .5)

    def test_simultaneous_and_quiet_intervals(self):
        self.record(0)
        self.batch(40, change(10, 'BC', 'link_down'), change(10, 'BC', 'link_up'))
        self.assertEqual(self.history.snapshot(), {'duration_us': 40, 'links': {}})
        self.assertEqual(self.score(), 1)
        self.batch(50, change(40, 'AB', 'link_down'), change(50, 'AB', 'link_up'))
        self.assertEqual(self.score(), .8)
        self.batch(100)
        self.assertEqual(self.score(), .9)
        self.history = ReliabilityHistory(100)
        self.record(100)
        self.assertEqual(self.history.snapshot(), {})
        self.assertEqual(self.plan().solver_info['reliability_model'], 'fixed')

    def test_qos_joint_path_and_tolerance(self):
        # 单跳都合格，合成后依次因时延、抖动、误码、丢包和带宽失败。
        for t, q in enumerate([(6,1,100,.001,.01), (1,4,100,.001,.01),
                               (1,1,100,.006,.01), (1,1,100,.001,.025),
                               (1,1,19,.001,.01), (5.5,3,20,.005,.02)]):
            for edge in self.net.links.values():
                edge.link_qos = QoS(*q)
            self.record(t)
        self.batch(6)
        self.assertAlmostEqual(self.score(), 1/6)

    def test_node_offline(self):
        self.record(0)
        self.batch(100, *(dict(tsUs=t, type='node_state_changed', payload=dict(nodeId='B', state=s))
                          for t, s in [(10,'offline'), (40,'online')]))
        self.assertEqual(self.score(), .7)

    def test_background_direction(self):
        self.budget.services.update(BGV1=flow('BGV1', 90), TSV2=flow('TSV2', reverse=True))
        self.record(0)
        self.batch(100, dict(tsUs=75, type='service_state_changed',
                             payload=dict(serviceId='BGV1', status='stopped', pathChanged=False)))
        self.assertEqual(self.plan().solver_info['reliability_by_service'], {'TSV1': .25, 'TSV2': 1})

    def test_shared_load_recomputed(self):
        self.budget.services['TSV2'] = flow('TSV2', 20, 3)
        self.net.links['AB'].link_qos.bandwidth_bps = 30
        self.record(0)
        self.net.links['AB'].link_qos.bandwidth_bps = 100
        self.record(60)
        self.batch(100)
        state = self.state()
        model = DynamicReliability(state['reliability_history'], state['network_topo'], state['link_res'])
        for c in state['candidates']:
            p = c.paths[0]
            for load, expected in [(20, 1), (40, .4), (20, 1)]:
                self.assertEqual(model.score(c.service, p, dict.fromkeys(p.resource_ids, load)), expected)
        # 当前容量可承载两条业务，优先保护优先级和 7，按共享负载计算历史主分。
        plan = self.plan()
        self.assertEqual(set(plan.accepted), {'TSV1', 'TSV2'})
        self.assertEqual(plan.solver_info['priority_sum'], 7)
        self.assertEqual(plan.solver_info['weighted_reliability'], 2.8)

    def test_current_gate_and_route_choice(self):
        self.add('AD')
        self.add('DC')
        self.record(0)
        self.batch(80, change(10, 'AB', 'link_down'), change(70, 'AB', 'link_up'))
        self.assertEqual(self.plan().accepted['TSV1'].link_ids, ('AD', 'DC'))
        self.batch(100, change(100, 'DC', 'link_down'))
        self.assertEqual(self.plan().accepted['TSV1'].link_ids, ('AB', 'BC'))
        self.assertEqual(self.score(), .4)

    def test_zero_history_recovered(self):
        self.net.links['AB'].up = False
        self.record(0)
        self.batch(100, change(100, 'AB', 'link_up'))
        self.assertEqual(self.score(), 0)
        self.assertEqual(self.plan().solver_info['history_by_service']['TSV1'],
                         dict(good_us=0, bad_us=100, bad_intervals=1, longest_bad_us=100,
                              current_good_us=0, continuity=0.0))
        self.budget.services['TSV2'] = flow('TSV2', 90, 2)
        self.record(100)
        self.assertEqual(set(self.plan().accepted), {'TSV1'})

    def test_fixed_and_invalid_snapshots(self):
        self.budget.services['TSV1'].requirement.bandwidth_bps = 90
        self.record(0)
        self.assertAlmostEqual(self.score(), .875)
        good = [5, True, 1, 1, .001, .01, 100, 100]
        for rows in [[good], [good,good], [good[:-1]], [[10,True,1,1,.001,.01,-1,100]]]:
            info = self.plan({'duration_us': 10, 'links': {'AB': rows}}).solver_info
            self.assertEqual(info['history_fallback'], 'invalid_history')
            self.assertAlmostEqual(info['reliability_by_service']['TSV1'], .875)

    def test_poll_watermark(self):
        sensor = Sensor()
        events = [change(t, 'AB', 'link_up') for t in range(1, 1001)]
        sensor._publish(events, 2000)
        self.assertEqual(sensor.drain_timed_events(), (events, 1000))
        sensor._publish([], 2000)
        self.assertEqual(sensor.drain_timed_events(), ([], 2000))

    def test_repeated_background_reports(self):
        self.add('AD')
        self.add('DC')
        self.budget.services['BGV1'] = flow('BGV1', 90)
        self.record(0)
        self.budget.on_qos_changed = Mock()
        segments = [dict(type='link', id=lid) for lid in ('AD', 'DC')]
        self.client.get_json.return_value = {'data': {'path': {'segments': segments}}}
        self.batch(100, *(dict(tsUs=t, type='service_state_changed',
                               payload=dict(serviceId='BGV1', status='running', pathChanged=True))
                          for t in (10, 60)))
        self.client.get_json.assert_called_once()
        self.budget.on_qos_changed.assert_called_once()
        self.assertEqual(self.score(), .4)

    def test_against_direct_time_integration(self):
        # 不等长时段，两个跳点独立变化。直接逐段计算，与压缩历史的结果比较。
        rng = Random(2314)
        elapsed = 0
        expected = {load: 0 for load in (20, 35, 60, 90)}
        for _ in range(200):
            dt = rng.randint(1, 99)
            for edge in self.net.links.values():
                if rng.random() < .65:
                    edge.up = rng.random() > .15
                    edge.link_qos = QoS(rng.randrange(8), rng.randrange(5),
                                        rng.choice([15, 25, 40, 80, 100]), rng.random()*.007,
                                        rng.random()*.03)
            self.record(elapsed)
            elapsed += dt
            a, b = self.net.links.values()
            x, y = a.link_qos, b.link_qos
            if (a.up and b.up and x.delay_ms+y.delay_ms <= 11
                    and hypot(x.jitter_ms,y.jitter_ms) <= 5
                    and x.ber+y.ber <= .01 and 1-(1-x.packet_loss_rate)*(1-y.packet_loss_rate) <= .04):
                for load in expected:
                    if min(x.bandwidth_bps, y.bandwidth_bps) >= load:
                        expected[load] += dt
        for edge in self.net.links.values():
            edge.up = True
            edge.link_qos = QoS(1, 1, 100, .001, .01)
        self.record(elapsed)
        state = self.state()
        model = DynamicReliability(state['reliability_history'], state['network_topo'], state['link_res'])
        c = state['candidates'][0]
        path = c.paths[0]
        for load, good in expected.items():
            self.assertEqual(model.score(c.service, path, dict.fromkeys(path.resource_ids, load)), good/elapsed)


if __name__ == '__main__':
    unittest.main()
