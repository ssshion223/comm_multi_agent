"""Offline integration tests. No simulator or agent runtime required."""
import importlib.util
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from ops_agent.data_class import Node, Link, NetworkTopology, Service, QoS, Cluster, ClusterGraph
from ops_agent.background_prediction import BackgroundRouter
from resctl_agent.routing.path_finder import PathFinder
from resctl_agent.routing.route_planner import RoutePlanner


def offline(name, file):
    # Avoid importing the HTTP / LangGraph adapters in package initializers.
    spec = importlib.util.spec_from_file_location(name, ROOT / file)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


Analyzer = offline('ops_agent.offline.budget', 'ops_agent/perception/link_budget_analyzer.py').LinkBudgetAnalyzer
Topology = offline('ops_agent.offline.topo', 'ops_agent/perception/topology_manager.py').TopologyManager
wire = offline('resctl_agent.offline.serializer', 'resctl_agent/a2a/serializer.py')


def link(lid, event='link_down', **kwargs):
    return dict(type='link_state_changed', payload=dict(linkId=lid, event=event, **kwargs))


def node(nid, state='offline'):
    return dict(type='node_state_changed', payload=dict(nodeId=nid, state=state))


def report(sid='BGV1', status='running', changed=True):
    return dict(type='service_state_changed', payload=dict(serviceId=sid, status=status, pathChanged=changed))


def flow(sid='BGV1', rate=70, reverse=False):
    a, b, route = ('D', 'A', ['BD', 'AB']) if reverse else ('A', 'D', ['AB', 'BD'])
    return Service(sid, 'test' if sid.startswith('TSV') else 'background',
                   'data', a, b, 1, True, QoS(20, 5, rate, .01, .04), route)


class BackgroundTest(unittest.TestCase):
    def setUp(self):
        self.top = Topology()
        self.net = self.top.topology = NetworkTopology(
            {n: Node(n, 'ground', None, True) for n in 'ABCDE'}, {}, {n: {} for n in 'ABCDE'})
        for lid, delay in zip(('AB','BD','AC','CD','AE','ED'), (1,1,2,2,3,3)):
            self.add(lid, delay)
        self.budget = Analyzer()
        self.budget.services = {'BGV1': flow(), 'TSV1': flow('TSV1', 50)}
        self.notify = self.budget.on_qos_changed = Mock()
        self.client = Mock()

    def add(self, lid, delay):
        a, b = lid[:2]
        self.net.links[lid] = Link(lid, '5g', a, b, True, QoS(delay, 1, 100, .001, .01))
        self.net.adjacency[a].setdefault(b, set()).add(lid)
        self.net.adjacency[b].setdefault(a, set()).add(lid)

    def update(self, *events, actual=None):
        path = None if not actual else {'segments': [dict(type='link', id=k) for k in actual]}
        self.client.get_json.return_value = {'code': 0, 'data': {'path': path}}
        self.top.topo_event_update(events)
        self.budget.service_event_update(events, self.client)
        self.tsv = self.budget.link_budget_compute(self.net)
        return self.budget.residual_bw

    def plan(self):
        graph = ClusterGraph({'c': Cluster('c', 'A', set(self.net.nodes), self.net.adjacency, {})}, {}, {})
        state = wire.decode_input(wire.to_jsonable(dict(
            network_topo=self.net, services=self.tsv, clusters_graph=graph, link_res=self.budget.residual_bw)))
        state.update(PathFinder(state['network_topo'], state['clusters_graph'], state['link_res']).compute(state))
        return RoutePlanner(state['link_res']).plan(state)['planning_result'].accepted['TSV1'].link_ids

    def test_end_to_end(self):
        self.assertEqual(self.update()['pos-AB'], 30)
        self.assertEqual(self.plan(), ('AC','CD'))
        residual = self.update(link('AB'))
        self.assertEqual(set(self.tsv), {'TSV1'})
        self.assertEqual(self.plan(), ('AE','ED'))
        self.assertEqual([residual[k] for k in ('pos-BD','pos-AC','neg-AC')], [100,30,100])
        self.assertEqual(self.budget.services['BGV1'].paths, ['AB','BD'])
        self.assertEqual(self.update(), residual)
        self.client.get_json.assert_not_called()

    def test_shared_and_reverse(self):
        self.budget.services.update(BGV2=flow('BGV2',20), BGV3=flow('BGV3',40,True))
        r = self.update(node('B'))
        self.assertEqual((r['pos-AC'], r['neg-AC']), (10,60))
        self.assertEqual(self.update(report(status='stopped',changed=False))['pos-AC'], 80)

    def test_qos(self):
        for field, bad in [('bandwidth_bps',69),('ber',.0095),('jitter_ms',5),
                           ('packet_loss_rate',.035),('delay_ms',20)]:
            with self.subTest(field=field):
                q = self.net.links['AB'].link_qos
                old = getattr(q, field)
                setattr(q, field, bad)
                self.assertEqual(BackgroundRouter(self.net).find(flow()), ('AC','CD'))
                setattr(q, field, old)

    def test_latency_event(self):
        params = dict(delayMs=8, jitterMs=1, bandwidthBps=100, ber=.001, packetLossRate=.01)
        self.assertEqual(self.update(link('AB','param_change',params=params))['pos-AC'],30)

    def test_disconnect_and_recovery(self):
        self.budget.services['BGV1'].requirement.delay_ms = 1
        self.update(link('BD','link_up'))
        self.assertEqual(self.budget.forecast.reasons['BGV1'],'keep_live')
        self.update(link('AB'))
        self.assertEqual(self.budget.forecast.reasons['BGV1'],'best_effort')
        self.assertEqual(self.update(node('D'))['pos-AC'],100)
        self.assertEqual(self.budget.forecast.reasons['BGV1'],'disconnected')
        self.assertEqual(self.update(node('D','online'))['pos-AC'],30)

    def test_real_confirmation(self):
        self.update(link('AB'))
        self.update(report(), actual=['AC','CD'])
        self.notify.assert_not_called()
        r = self.update(report(), actual=['AE','ED'])
        self.assertEqual((r['pos-AC'], r['pos-AE']), (100,30))
        self.assertNotIn('BGV1', self.budget.forecast.paths)
        self.notify.assert_called_once_with()
        self.update(report('TSV1'), actual=['AC','CD'])
        self.notify.assert_called_once_with()

    def test_correct_misprediction_without_measured_qos(self):
        # 预测经 C 绕行，测试业务选择 E。真实背景改走 E 后，测试业务必须离开 E。
        self.update(link('AB'))
        self.assertEqual(self.plan(), ('AE', 'ED'))
        self.budget.services['TSV1'].paths = ['AE', 'ED']
        self.update(report(), actual=['AE', 'ED'])
        self.notify.assert_called_once_with()
        self.assertIsNone(self.tsv['TSV1'].qos_meet)
        self.assertEqual(self.plan(), ('AC', 'CD'))

    def test_empty_report(self):
        self.update(link('AB'))
        self.assertEqual(self.update(report())['pos-AC'],100)
        self.assertEqual(self.update()['pos-AC'],100)
        self.assertEqual(self.update(link('AB','link_up'))['pos-AB'],30)

    def test_batch_order(self):
        self.update(link('AE','link_up'), report(), actual=['AE','ED'])
        self.assertNotIn('BGV1', self.budget.forecast.paths)
        self.update(report(), link('AE','link_up'), actual=['AE','ED'])
        self.assertEqual(self.budget.forecast.paths['BGV1'], ('AB','BD'))

    def test_parallel_and_unrelated(self):
        self.add('AB2',.5)
        self.budget._budget_paths['BGV1'] = ['AB2','BD']
        self.assertEqual(self.update(node('air'),link('unknown'),link('AC'))['pos-AB2'],30)
        self.assertFalse(self.budget.forecast.paths)
        self.assertEqual(self.update(link('AB2'))['pos-AB'],30)

    def test_uav_binding(self):
        self.net.nodes['A'] = Node('A','uav','AB',True)
        self.assertEqual(self.update(link('AB'))['pos-AC'],30)
        self.assertEqual(self.net.nodes['A'].master_link_id, 'AB')


if __name__ == '__main__':
    unittest.main()
