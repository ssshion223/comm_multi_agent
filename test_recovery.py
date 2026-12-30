"""Offline checks for recovery lookup, observation and scoped replanning."""
import unittest
from types import SimpleNamespace
from ops_agent.perception.feedback import ReceiverFeedback
from ops_agent.perception.network_sensor import classify_events
from ops_agent.perception.recovery_index import RecoveryIndex
from resctl_agent.routing.switch_guard import SwitchGuard
from resctl_agent.a2a.executor import recovery_hints
from test_rollout import fixture


def event(lid='B', action='link_up'):
    return dict(type='link_state_changed', eventId='ev1',
                payload=dict(linkId=lid, event=action))


class Recovery(unittest.TestCase):
    def setUp(self):
        self.state = fixture(s=('A','B'))
        self.topo = self.state['network_topo']
        self.s = self.state['services']['s']
        self.s.qos_meet = False
        self.idx = RecoveryIndex()
        self.feedback = ReceiverFeedback()

    def lookup(self, ev):
        return list(self.idx.recover([ev], self.topo, self.state['services']))

    def test_candidate_survives_detour_and_repeated_plans(self):
        path = self.state['planning_result'].accepted['s']
        candidates = [SimpleNamespace(service=self.s, paths=[path,path])]
        hints = recovery_hints(dict(candidates=candidates))
        self.assertEqual(hints, {'s': [['B']]})
        self.idx.remember(hints, self.state['services'])
        self.idx.remember({'s': [['A']]}, self.state['services'])
        self.assertIn('s', self.lookup(event())[0][1])
        self.s.qos_meet = True
        self.assertEqual(self.lookup(event()), [])
        self.s.qos_meet = False
        self.topo.links['B'].up = False
        self.assertEqual(self.lookup(event()), [])
        self.topo.links['B'].up = True
        self.idx.forget('s')
        self.assertEqual(self.lookup(event()), [])

    def test_remember_installed_route_on_fault(self):
        self.idx.before([event('A','link_down')],self.topo,self.state['services'])
        self.s.paths = ['B']
        self.assertEqual(self.lookup(event('A'))[0][1]['s']['paths'], ['A'])
        self.topo.nodes['X'].online = False
        self.assertFalse(self.lookup(event('A')))

    def test_same_route_watches_then_recovers_without_switch_credit(self):
        self.feedback.recovered(self.lookup(event('A'))[0][1], 10)
        self.feedback.decorate(self.state['services'], 12)
        d = SwitchGuard(self.state).decide('s',self.state['planning_result'].accepted['s'],4,False)
        self.assertEqual(d.reason,'check_self_recovery')
        with self.assertLogs(level='INFO') as logs:
            for t in (12,17,22):
                self.feedback._track_recovery('s','A',True,t)
        self.assertIn('same_path_after_recovery', logs.output[0])
        self.assertNotIn('s', self.feedback.recoveries)

    def test_confirmed_migration_is_separate_from_link_recovery(self):
        self.idx.remember({'s': [['B']]}, self.state['services'])
        self.feedback.recovered(self.lookup(event())[0][1], 10)
        self.s.paths = ['B']
        self.feedback.installed(self.s, dict(before=['A'],after=['B'],switch=dict(
            request='r', reason='restored_corridor', elapsed=3, age=0, prior_bad=False,
            counted=False, can_return=False, n=3, rate=0.)), 16)
        with self.assertLogs(level='INFO') as logs:
            for t in (22,27,32):
                self.feedback._track_recovery('s','B',True,t)
        self.assertIn('after_confirmed_switch',logs.output[0])
        self.assertIn('request=r',logs.output[0])

    def test_wait_expires_and_duplicate_failed_option_stays_idle(self):
        self.feedback.recovered(self.lookup(event('A'))[0][1], 10)
        self.assertFalse(self.feedback._track_recovery('s','A',False,24))
        self.assertTrue(self.feedback._track_recovery('s','A',False,25))
        self.assertFalse(self.feedback._track_recovery('s','A',False,27))
        self.s.switch_info = dict(outage=True, tried=['B'])
        g = SwitchGuard(self.state)
        p = self.state['planning_result'].accepted['s']
        self.assertEqual(g.decide('s', p, 3, False).reason, 'wait_for_change')
        self.assertTrue(g.decide('s', p, 3, True).send)

    def test_recovery_yields_but_down_preempts(self):
        self.assertEqual(classify_events([event()],set()), (True, {'@recovery'}))
        self.assertEqual(classify_events([event(),event('B','link_down')],set()), (True, {'*'}))


if __name__ == '__main__':
    unittest.main()
