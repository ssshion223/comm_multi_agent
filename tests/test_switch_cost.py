"""确认耗时仅用作代价估计，不依赖评分软件的实际业务 QoS。"""
from collections import deque
from unittest import TestCase
from unittest.mock import Mock, patch

import test_dynamic_reliability as fixture
from resctl_agent.routing.dynamic_reliability import summarize_intervals
from resctl_agent.routing.route_planner import RoutePlanner
from resctl_agent.routing.route_submitter import RouteSubmitter, _ACCEPTED_PATHS
from resctl_agent.routing.routing_policy import RoutingPolicy


class SwitchTest(TestCase):
    def setUp(self):
        self.c = fixture.DynamicTest()
        self.c.setUp()
        self.addCleanup(self.c.doCleanups)

    def plan(self, seconds, horizon=100):
        state = self.c.state()
        policy = RoutingPolicy(half_life_s=0, switch_fallback_s=seconds, horizon_s=horizon)
        return RoutePlanner(state['link_res'], policy=policy).plan(state)['planning_result']

    def test_benefit_vs_switch_delay(self):
        c = self.c
        c.add('AD')
        c.add('DC')
        c.record(0)
        # 原路可用 95 秒，新路可用 97 秒，均为单一合格段。
        c.batch(100_000_000, fixture.change(95_000_000, 'AB', 'link_down'),
                fixture.change(97_000_000, 'AD', 'link_down'),
                fixture.change(100_000_000, 'AB', 'link_up'),
                fixture.change(100_000_000, 'AD', 'link_up'))
        for seconds, horizon, expected in [(3, 100, 'AB'), (1, 100, 'AD'), (3, 300, 'AD')]:
            plan = self.plan(seconds, horizon)
            info = plan.solver_info
            self.assertEqual(plan.accepted['TSV1'].link_ids[0], expected)
            self.assertAlmostEqual(info['switch_penalty'], 0 if expected == 'AB' else .04)
            self.assertAlmostEqual(info['net_reliability'], 3.8 if expected == 'AB' else 3.84)
            self.assertEqual(info['switch_estimate_source'], 'fallback')

    def test_ineligible_or_missing_old_path_is_free(self):
        c = self.c
        c.add('AD')
        c.add('DC')
        c.record(0)
        c.batch(100, fixture.change(100, 'AB', 'link_down'))
        for previous in [['AB', 'BC'], []]:
            c.budget.services['TSV1'].paths = previous
            c.record(100)
            plan = self.plan(1000)
            self.assertEqual(plan.accepted['TSV1'].link_ids, ('AD', 'DC'))
            self.assertEqual(plan.solver_info['switch_penalty'], 0)
            self.assertEqual(plan.solver_info['switch_charged_services'], [])

    def test_aggregate_capacity_overrides_cost(self):
        c = self.c
        c.add('AD')
        c.add('DC')
        c.budget.services = {sid: fixture.flow(sid, 60, 3) for sid in ('TSV1','TSV2')}
        c.record(0)
        plan = self.plan(200)
        self.assertEqual(plan.solver_info['priority_sum'], 6)
        self.assertEqual(plan.solver_info['route_changes'], 1)
        self.assertEqual(max(plan.link_load_bps.values()), 60)

    def test_continuity_and_short_history(self):
        for gaps, raw, scored in [([], 1, 1), ([(5, 100)], 1, 1/6),
                                  ([(20, 80)], .5, .5), ([(0, 100)], 0, 0)]:
            item = summarize_intervals(100, gaps)
            self.assertAlmostEqual(item.continuity, raw)
            self.assertAlmostEqual(item.supported_continuity(30), scored)
            self.assertAlmostEqual(item.supported_continuity(0), raw)

    def test_confirmations_are_learned_only_after_matching(self):
        c = self.c
        c.add('AD')
        c.add('DC')
        c.record(0)
        c.batch(100, fixture.change(100, 'AB', 'link_down'))
        state = c.state()
        state.update(c.workflow._route_planner(state))
        client = Mock()
        samples = c.workflow.install_samples
        reply = dict(code=0, data=dict(pathId='xyz', segments=[
            dict(type='link', id=k) for k in ('AD','DC')]))
        client.post_json.return_value = dict(code=0, tsUs=1_000_000,
                                               data=dict(result='accepted', pathId='xyz'))
        c.workflow.client = client
        c.workflow.stopping = c.workflow.interrupt = Mock()
        c.workflow.stopping.is_set.return_value = False
        with patch.dict(_ACCEPTED_PATHS, {}, clear=True), patch('time.sleep'):
            for dt in [None, -1, 0, 1, 90, 2]:
                _ACCEPTED_PATHS.clear()
                client.get_json.return_value = dict(reply, tsUs=None if dt is None else (dt+1)*10**6)
                c.workflow._route_submitter(state)
            submitter = RouteSubmitter(client, install_samples=samples)
            with self.assertLogs(level='WARNING'):
                result = submitter._wait_installed('TSV1', state['all_routes']['TSV1'],
                                                   dict(data=dict(pathId='wrong'), tsUs=100))
            self.assertIsNone(result)
        self.assertEqual(list(samples), [1, 90, 2])
        info = c.plan().solver_info
        self.assertEqual(info['switch_estimate_source'], 'server_median')
        self.assertEqual(info['switch_estimate_s'], 2)
        self.assertEqual(info['switch_sample_count'], 3)
        self.assertEqual(RoutePlanner({}, install_samples=deque([70, 90])).switch_s, 1)

    def test_cost_config(self):
        for kwargs in [dict(horizon_s=0), dict(horizon_s=float('nan')),
                       dict(switch_fallback_s=-1), dict(continuity_min_good_s=float('inf'))]:
            with self.assertRaises(ValueError):
                RoutingPolicy(**kwargs)
