"""Regression tests for the planning, admission, ACK and receiver boundaries."""
import asyncio
from dataclasses import replace
import unittest
from unittest.mock import patch
from types import SimpleNamespace

from test_rollout import fixture, Clock, Gateway
from ops_agent.perception.switch_feedback import SwitchFeedback
from ops_agent.perception.link_budget_analyzer import LinkBudgetAnalyzer
from ops_agent.perception.workflow import PerceptionWorkflow
from ops_agent.a2a.serializer import serialize
from ops_agent.data_class import OpsSnapshot
from resctl_agent.a2a.serializer import decode_input
from resctl_agent.data_class import CandidateResult, ClusterGraph
from resctl_agent.routing.switch_guard import SwitchGuard, threshold
from resctl_agent.routing.path_finder import PathFinder
from resctl_agent.routing.route_planner import RoutePlanner
from resctl_agent.routing import route_submitter as submit
from resctl_agent.routing.rollout import Rollout


def change(a='A', b='B', reason='release_capacity', rate=1., n=4, request='req1'):
    return dict(before=[a], after=[b], switch=dict(
        request=request, age=0., elapsed=4., can_return=True,
        reason=reason, prior_bad=False, counted=False, rate=rate, n=n))


def failed(state, sid='s'):
    svc = state['services'][sid]
    svc.qos_meet = False
    svc.switch_info = dict(prior_bad=True, n=5, rate=0.)
    svc.path_history = {'A': dict(avgDelayMs=200., confidence=1.)}
    return svc


class Decisions(unittest.TestCase):
    def setUp(self):
        self.state = fixture(s=('A', 'B'))
        self.s = failed(self.state)
        self.api = Gateway()
        self.clock = Clock()
        self.rollout = Rollout()
        self.enterContext(patch.dict(submit._ACCEPTED_PATHS, clear=True))
        self.enterContext(patch.dict(submit._CONFIRMED_AT, clear=True))
        self.enterContext(patch.object(submit, 'time', self.clock))

    def decide(self, seconds=4):
        return SwitchGuard(self.state).decide('s', self.state['planning_result'].accepted['s'],
                                              seconds, False)

    def run_plan(self, state=None):
        return submit.RouteSubmitter.run(state or self.state, self.api, rollout=self.rollout)

    def test_static_violation_bypasses_stale_healthy_state(self):
        self.s.qos_meet = True
        self.s.cooldown = True
        edge = self.state['network_topo'].links['A']
        edge.link_qos = replace(edge.link_qos, delay_ms=120)
        self.assertEqual(self.decide().reason, 'static_violation')
        self.assertEqual(self.run_plan()['modified_service_ids'], ['s'])

    def test_observation_defers_ordinary_but_not_physical_break(self):
        self.s.switch_info.update(watching=True)
        self.s.path_history['B'] = dict(avgDelayMs=90, confidence=1.)
        self.assertFalse(self.decide().send)
        self.s.switch_info.update(watching=False, outage=True)
        self.assertEqual(self.decide().tier, 1)

    def test_healthy_and_tiny_gain_never_post(self):
        self.s.path_history['B'] = dict(avgDelayMs=198, confidence=1)
        self.assertEqual(self.decide().reason, 'low_gain')
        self.run_plan()
        self.s.qos_meet = True
        self.run_plan()
        self.assertEqual(self.api.actions, [])

    def test_measured_cost_changes_decision_but_meeting_limit_wins(self):
        self.s.path_history['B'] = dict(avgDelayMs=166, confidence=1)
        self.assertTrue(self.decide().send)
        self.assertFalse(self.decide(16).send)
        self.s.path_history['B']['avgDelayMs'] = 90
        self.assertEqual(self.decide(16).reason, 'constraint_met')
        self.assertEqual([round(threshold(x), 2) for x in (5, 9, 14, 18)], [.15, .2, .25, .3])

    def test_each_receiver_metric_can_drive_a_move(self):
        for metric, bad, good in [('avgDelayMs', 200, 90), ('jitterMs', 31, 5),
                                  ('packetLossRate', .08, .01), ('effBwBps', 2, 8),
                                  ('errPct', .01, .0001)]:
            with self.subTest(metric=metric):
                self.s.path_history = {'A': {metric: bad}, 'B': {metric: good, 'confidence': 1.}}
                self.assertEqual(SwitchGuard(self.state).metric['s'], metric)
                self.assertEqual(self.decide().reason, 'constraint_met')

    def test_directional_correlation_and_release(self):
        state = fixture(s=('A', 'B'), peer=('A', 'C'))
        state['link_res']['pos-A'] = 100
        for sid in ('s', 'peer'):
            failed(state, sid)
        self.assertIn('pos-A', SwitchGuard(state).hot['s'])
        peer = state['services']['peer']
        peer.src_node_id, peer.dst_node_id = 'Y', 'X'
        self.assertFalse(SwitchGuard(state).hot['s'])
        state = fixture(healthy=('A', 'B'), new=('', 'A'))
        state['services']['healthy'].qos_meet = True
        result = self.run_plan(state)
        self.assertEqual(self.api.actions[:3], [('post','healthy'), ('get','healthy'), ('post','new')])
        self.assertEqual(result['confirmed_changes']['healthy']['switch']['reason'], 'release_capacity')

    def test_missing_telemetry_releases_overloaded_link_after_trial(self):
        self.s.qos_meet = None
        self.s.cooldown = True
        self.s.switch_info = dict(n=0, watching=True)
        self.state['link_res']['pos-A'] = -2
        self.assertFalse(self.run_plan()['modified_service_ids'])
        self.s.switch_info['watching'] = False
        result = self.run_plan()
        self.assertEqual(result['confirmed_changes']['s']['switch']['reason'], 'release_capacity')

    def test_blocked_candidate_also_blocked_on_fallback(self):
        self.s.switch_info.update(blocked={'B': 70.})
        self.state['fallback_result'].routes = self.state['planning_result'].accepted
        self.state['planning_result'].accepted = {}
        self.run_plan()
        self.assertFalse(self.api.actions)

    def test_break_preempts_watch_and_failed_memory(self):
        self.s.switch_info.update(blocked={'B': 70.}, watching=True)
        self.state['network_topo'].links['A'].up = False
        result = self.run_plan()
        info = result['confirmed_changes']['s']['switch']
        self.assertEqual(info['reason'], 'broken_path')
        self.assertFalse(info['can_return'])

    def test_rollback_does_not_evict_a_live_user(self):
        state = fixture(s=('B', 'A'), peer=('A', 'C'))
        del state['planning_result'].accepted['peer']
        s = failed(state)
        s.switch_info['rollback'] = 'A'
        self.run_plan(state)
        self.assertEqual(self.api.actions, [])

    def test_rollback_candidate_rechecked_by_planner(self):
        self.s.switch_info['rollback'] = 'B'
        t = self.state['network_topo']
        pf = PathFinder(t, ClusterGraph({}, {}, {}), self.state['link_res'])
        a, b = (pf._validate_return(self.s, k) for k in 'AB')
        self.state['candidates'] = [CandidateResult(self.s, [a, b])]
        plan = RoutePlanner(self.state['link_res']).plan(self.state)
        self.assertEqual(plan['planning_result'].accepted['s'], b)
        t.links['B'].up = False
        self.assertIsNone(pf._validate_return(self.s, 'B'))
        t.links['B'].up = True
        pf.link_res['pos-B'] = 5
        self.assertIsNone(pf._validate_return(self.s, 'B'))

    def test_avoidance_search_preserves_static_and_capacity_checks(self):
        t = self.state['network_topo']
        pf = PathFinder(t, ClusterGraph({}, {}, {}), self.state['link_res'])
        pf.link_res['pos-C'] = 1
        t.links['D'].up = False
        t.links['E'].link_qos = replace(self.s.requirement, delay_ms=400)
        c = CandidateResult(self.s, [pf._validate_return(self.s, 'A')])
        pf._explore(c, SwitchGuard(self.state))
        self.assertEqual([x.link_ids for x in c.paths], [('A',), ('B',)])

    def test_reopened_path_can_be_explored_after_failures(self):
        self.s.switch_info.update(tried=['D','E'], reopened=['B'])
        self.assertEqual(self.decide(20).reason, 'restored_corridor')
        self.s.switch_info['blocked'] = {'B': 10}
        self.assertFalse(self.decide().send)

    def test_end_to_end_confirm_then_observe_and_return(self):
        state = fixture(s=('A','B'), new=('', 'A'))
        svc = state['services']['s']
        analyzer = LinkBudgetAnalyzer()
        analyzer.services = {'s': svc}
        f = analyzer.feedback
        f.started_at = 0

        def observe(t, path, ok):
            data = dict(status='running', tsUs=t*1000000, actual=dict(qosMeet=ok, avgDelayMs=90 if ok else 220),
                        path=dict(segments=[dict(type='link', id=path)]))
            return f.observe(svc, data, t)
        for t in (1, 11, 21):
            observe(t, 'A', True)
        f.decorate(analyzer.services, 22)
        result = self.run_plan(state)
        entry = result['confirmed_changes']['s']
        wf = SimpleNamespace(_sync_lock=asyncio.Lock(), link_budget_analyzer=analyzer)
        with patch('ops_agent.perception.feedback.time.monotonic', return_value=23):
            asyncio.run(PerceptionWorkflow.confirm_installed(wf, {'s': entry}))
        self.assertEqual(svc.paths, ['B'])
        for t in (29, 33, 37, 41, 45):
            observe(t, 'B', False)
        f.decorate(analyzer.services, 46)
        snap = OpsSnapshot(network_topo=state['network_topo'], link_res=state['link_res'],
                           clusters_graph=ClusterGraph({}, {}, {}), services=analyzer.services)
        remote = decode_input(serialize(snap))['services']['s']
        self.assertEqual(remote.switch_info['rollback'], 'A')
        back = fixture(s=('B','A'))
        back['services']['s'] = remote
        result = self.run_plan(back)
        self.assertEqual(result['confirmed_changes']['s']['switch']['reason'], 'rollback')


class Observation(unittest.TestCase):
    def test_settle_samples_cannot_trigger_an_early_return(self):
        sf = SwitchFeedback()
        sf.installed('s', change(), 0)
        for t in (1,2,3,6,10):
            sf.record('s','B',False,False,t)
        self.assertTrue(sf.snapshot('s','B',20)['watching'])
        sf.record('s','B',False,False,25)
        self.assertEqual(sf.snapshot('s','B',25)['rollback'], 'A')
        self.assertEqual(sf.failed['B'][0], 1)
        for t in (26,27,28):
            sf.record('s', 'B', True, False, t)
        self.assertNotIn('B', sf.failed)
        self.assertFalse(sf.rollback)

    def test_pair_limit_and_stale_observation(self):
        sf = SwitchFeedback()
        sf.installed('s', change('B','A','rollback'), 0)
        sf.installed('s', change(request='req2'), 50)
        for t in (56,62,71):
            sf.record('s', 'B', False, False, t)
        self.assertFalse(sf.rollback)
        sf.installed('s', change('B','C',request='req3'), 90)
        self.assertFalse(sf.snapshot('s','C',126)['watching'])
        self.assertNotIn('C', sf.failed)

    def test_one_failure_per_visit_and_selective_reset(self):
        sf = SwitchFeedback()
        for i, seconds in enumerate((120,300,600)):
            now = i * 700
            sf.installed('s', change(request=str(i)), now)
            for offset in (6, 12, 21, 27):
                sf.record('s', 'B', False, False, now+offset)
            self.assertEqual(sf.snapshot('s','B', now+21)['blocked']['B'], seconds)
            self.assertNotIn('B', sf.snapshot('s','B',now+21+seconds)['blocked'])
            sf.record('s', 'A', False, False, now+50)
        sf.reset_links({'C'}, {'C'})
        self.assertIn('B', sf.failed)
        sf.reset_links({'B'}, {'B'})
        self.assertNotIn('B', sf.failed)

    def test_alarm_threshold_and_unrelated_recovery(self):
        f = LinkBudgetAnalyzer().feedback
        state = fixture(s=('A','B'))
        s = state['services']['s']
        f.installed(s, change(), 10)
        h = f.records['s']
        h.switch.failed = {'A': (1, 180), 'D': (2, 300)}
        def update(capacity):
            p = dict(event='param_change', linkId='A', params=dict(bandwidthBps=capacity))
            f.topology_change([dict(type='link_state_changed', payload=p)], state['network_topo'], 20)
        update(6.1)
        self.assertIn('A', h.switch.failed)
        update(9)
        self.assertNotIn('A', h.switch.failed)
        self.assertIn('D', h.switch.failed)
        self.assertFalse(h.switch.trial['can_return'])

    def test_topology_invalidates_trial_and_late_confirmation(self):
        f = LinkBudgetAnalyzer().feedback
        state = fixture(s=('A','B'))
        s = state['services']['s']
        f.installed(s, change(), 10)
        event = dict(type='link_state_changed', payload=dict(event='link_up', linkId='B'))
        f.topology_change([event], state['network_topo'], 11)
        self.assertIsNone(f.records['s'].switch.trial)
        f.installed(s, change(request='req2'), 13)
        self.assertIsNone(f.records['s'].switch.trial)


if __name__ == '__main__':
    unittest.main()
