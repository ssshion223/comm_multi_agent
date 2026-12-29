"""Offline regression tests. No simulator credentials or scenario files needed."""
import asyncio
from threading import Event, RLock
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from requests.exceptions import Timeout
from config.rollout import INITIAL_WINDOW, MAX_WINDOW, STARTUP, STEADY
from ops_agent.perception.link_budget_analyzer import LinkBudgetAnalyzer
from ops_agent.perception.feedback import ReceiverFeedback, severity
from ops_agent.perception.workflow import PerceptionWorkflow
from ops_agent.perception.network_sensor import classify_events
from orchestrator_agent.body import OrchestratorAgent
from resctl_agent.data_class import (Service, Node, Link, QoS, NetworkTopology, CandidatePath,
                                      PlanningResult, FallbackPlanningResult)
from resctl_agent.routing import route_submitter as submit
from resctl_agent.routing.rollout import Moves, Rollout
from resctl_agent.routing.workflow import Invalidation


class Clock:
    def __init__(self):
        self.t = 1000.

    def monotonic(self):
        return self.t

    def sleep(self, seconds):
        self.t += max(seconds, 1e-6)


def fixture(**changes):
    """Parallel links with 10 units in each direction. Each service needs 6."""
    qos = QoS(100, 10, 6, 1e-5, .02)
    nodes = {n: Node(n, 'ground', True) for n in 'XY'}
    edges = {k: Link(k, 'fiber', 'X', 'Y', True, qos) for k in 'ABCDE'}
    capacity = {d + k: 10 for d in ('pos-', 'neg-') for k in edges}
    routes, services = {}, {}
    for sid, (old, new) in changes.items():
        services[sid] = Service(sid, 'test', 'video', 'X', 'Y', 5, True, qos, list(old))
        routes[sid] = CandidatePath(('X', 'Y'), (new,), qos, 1., 6., ('pos-' + new,))
    return dict(network_topo=NetworkTopology(nodes, edges, {}), services=services,
                link_res=capacity, planning_result=PlanningResult(accepted=routes),
                fallback_result=FallbackPlanningResult(), startup_remaining=300.)


class Gateway:
    def __init__(self):
        self.actions = []
        self.paths = {}

    def post_json(self, path, body):
        sid = path.split('/')[2]
        self.actions.append(('post', sid))
        self.paths[sid] = dict(pathId=sid, segments=body['segments'])
        return dict(code=0, data=dict(pathId=sid, result='accepted'))

    def get_json(self, path):
        sid = path.split('/')[2]
        self.actions.append(('get', sid))
        return dict(code=0, data=self.paths[sid])


class Scheduling(unittest.TestCase):
    def setUp(self):
        self.clock, self.api, self.rollout = Clock(), Gateway(), Rollout()
        self.enterContext(patch.object(submit, 'time', self.clock))
        self.enterContext(patch.dict(submit._ACCEPTED_PATHS, clear=True))
        self.enterContext(patch.dict(submit._CONFIRMED_AT, clear=True))

    def run_plan(self, state, **kwargs):
        return submit.RouteSubmitter.run(state, self.api, rollout=self.rollout, **kwargs)

    def moves(self, state, **work):
        routes = state['planning_result'].accepted
        return Moves(state, routes, {s: work.get(s, 10) for s in routes}, self.rollout, 0.)

    def test_dependency_chain_waits_for_each_get(self):
        state = fixture(urgent=('', 'A'), middle=('A', 'B'), donor=('B', 'C'))
        self.run_plan(state)
        self.assertEqual(self.api.actions, [(op, sid) for sid in ('donor', 'middle', 'urgent')
                                            for op in ('post', 'get')])

    def test_busy_release_does_not_admit_consumer(self):
        state = fixture(urgent=('', 'A'), donor=('A', 'B'))
        post = self.api.post_json

        def busy(path, body):
            post(path, body)
            self.api.paths['donor'] = dict(pathId='old', segments=[dict(type='link', id='A')])
            return {'code': 2003}

        self.api.post_json = busy
        result = self.run_plan(state)
        self.assertTrue(result['follow_up'])
        self.assertFalse(result['modified_service_ids'])
        self.assertEqual({s for _, s in self.api.actions}, {'donor'})
        self.assertLess(self.rollout.window, INITIAL_WINDOW)

    def test_cycle_defers_but_opposite_directions_are_independent(self):
        state = fixture(one=('A', 'B'), two=('B', 'A'))
        self.run_plan(state)
        self.assertEqual(self.api.actions, [])
        state = fixture(one=('A', 'B'), two=('B', 'C'))
        svc = state['services']['two']
        svc.src_node_id, svc.dst_node_id = 'Y', 'X'
        del state['planning_result'].accepted['two']
        self.assertEqual(self.run_plan(state)['modified_service_ids'], ['one'])

    def test_interrupt_preserves_resources_and_reserved_slot(self):
        state = fixture(one=('A', 'B'), two=('C', 'D'))
        inv = Invalidation()
        post = self.api.post_json

        def interrupt(path, body):
            response = post(path, body)
            inv.set()
            return response

        self.api.post_json = interrupt
        self.rollout.window = 2
        result = self.run_plan(state, should_interrupt=inv.is_set, emergency=inv.emergency)
        self.assertTrue(result['follow_up'])
        self.assertEqual(self.api.actions, [('post', 'one')])
        self.assertFalse(result['modified_service_ids'])
        state = self.rollout.freeze(fixture(one=('A', 'B'), two=('C', 'D'), new=('', 'E')))
        self.assertNotIn('one', state['services'])
        self.assertEqual([state['link_res'][k] for k in ('pos-A', 'pos-B', 'neg-A')], [4, 4, 10])
        del state['planning_result'].accepted['one']
        m = self.moves(state)
        self.assertIsNone(m.choose({'two'}, 0., {}))
        self.assertEqual(m.choose({'two', 'new'}, 0., {}), 'new')
        self.api.post_json = post
        self.run_plan(state)
        self.assertEqual(self.api.actions[1], ('post', 'new'))
        self.assertEqual(self.api.actions.count(('post', 'one')), 1)
        self.assertFalse(self.rollout.active)

    def test_soft_interrupt_skips_stale_only(self):
        state = fixture(one=('A', 'B'), two=('C', 'D'))
        inv = Invalidation()
        inv.invalidate(['B'])
        result = self.run_plan(state, should_interrupt=inv.is_set, blocks=inv.blocks,
                               emergency=inv.emergency)
        self.assertTrue(result['follow_up'])
        self.assertEqual(self.api.actions, [('post', 'two')])

    def test_window_adapts_and_has_limits(self):
        r = self.rollout
        for i in range(25):
            r.completed(SimpleNamespace(started=i, slow=False, work=20), i + 1.)
        self.assertEqual(r.window, MAX_WINDOW)
        r.completed(SimpleNamespace(started=20., slow=False, work=20), 36.)
        self.assertEqual(r.window, MAX_WINDOW // 2)
        for stamp in (40, 45, 50):
            r.congested(stamp, 'busy')
        self.assertEqual(r.window, 2)

    def test_efficiency_age_and_outage_priority(self):
        state = fixture(long=('A', 'B'), short=('C', 'D'))
        state['services']['long'].priority = 8
        m = self.moves(state, long=40, short=10)
        ids = {'long', 'short'}
        self.assertEqual(m.choose(ids, 0., {}), 'short')
        self.rollout.waiting_since['long'] = -120.
        self.assertEqual(m.choose(ids, 0., {}), 'long')
        state['network_topo'].links['C'].up = False
        self.assertEqual(self.moves(state, long=40, short=10).choose(ids, 0., {}), 'short')

    def test_timeout_get_busy_then_confirm_once(self):
        post, get = self.api.post_json, self.api.get_json

        def timeout(path, body):
            post(path, body)
            raise Timeout()

        def probe(path):
            data = get(path)
            return {'code': 2003} if len(self.api.actions) < 4 else data

        self.api.post_json, self.api.get_json = timeout, probe
        result = self.run_plan(fixture(one=('A', 'B')))
        self.assertEqual(result['modified_service_ids'], ['one'])
        self.assertEqual(self.api.actions.count(('post', 'one')), 1)

    def test_previous_path_does_not_confirm_new_id(self):
        get = self.api.get_json

        def probe(path):
            data = get(path)
            if len(self.api.actions) == 2:
                return dict(code=0, data={**data['data'], 'pathId': 'old'})
            return data

        self.api.get_json = probe
        result = self.run_plan(fixture(one=('A', 'B')))
        self.assertEqual(result['modified_service_ids'], ['one'])
        self.assertEqual(self.api.actions.count(('get', 'one')), 2)

    def test_simulation_stopped_never_posts_again(self):
        self.api.post_json = lambda path, body: dict(code=2001)
        result = self.run_plan(fixture(one=('A', 'B'), two=('C', 'D')))
        self.assertEqual(result['submission_stop_code'], 2001)
        self.assertEqual(len(result['submission_request_ids']), 1)
        self.assertFalse(self.rollout.active)


class Feedback(unittest.TestCase):
    def setUp(self):
        self.feedback = ReceiverFeedback()
        self.feedback.started_at = 0.
        self.services = fixture(a=('A', 'B'), b=('C', 'D'))['services']
        self.analyzer = SimpleNamespace(services=self.services, services_lock=RLock(), _qos_stop=Event())

    def test_hard_events_preempt_soft_events_and_echoes_do_not(self):
        echo = dict(type='service_state_changed', payload=dict(
            serviceId='a', status='running', pathChanged=True))
        pulse = dict(type='link_state_changed', payload=dict(linkId='A', event='param_change'))
        self.assertEqual(classify_events([echo], {'a'}), (False, set()))
        self.assertEqual(classify_events([echo, pulse], {'a'}), (True, {'A'}))
        for hard in (echo, dict(type='node_state_changed', payload=dict(nodeId='X', state='offline')),
                     dict(type='link_state_changed', payload=dict(linkId='B', event='link_down'))):
            self.assertEqual(classify_events([pulse, hard], set()), (True, {'*'}))

    def test_review_timer_accounts_for_work_and_pending_refresh(self):
        interval = OrchestratorAgent._interval
        self.assertEqual(interval(dict(ops_snapshot=dict(startup_remaining=100)), 4), 16)
        self.assertEqual(interval(dict(ops_snapshot=dict(startup_remaining=0)), 4), 41)
        self.assertEqual(interval(dict(ops_snapshot=dict(refresh_pending=True)), 1), 1)
        self.assertEqual(interval(dict(follow_up=True), 1), .5)

    def test_policy_and_per_service_cadence(self):
        f = self.feedback
        self.assertIs(f.policy(299.99), STARTUP)
        self.assertIs(f.policy(300.), STEADY)
        self.services['b'].qos_meet = False
        calls = []

        def read(path):
            calls.append(path.split('/')[-1])
            return dict(code=2003)

        api = SimpleNamespace(get_json=read)
        for t in (0, 3, 4, 10, 300, 305, 306, 312):
            f.sample(self.analyzer, api, t)
        self.assertEqual(calls, list('babbababba'))

    def test_distinct_samples_and_invalid_reads(self):
        svc = self.services['a']
        f = self.feedback
        for bad in (-1., float('nan')):
            self.assertIsNone(severity(dict(qosMeet=False, effBwBps=bad), svc.requirement))
        data = dict(status='running', path=dict(segments=[dict(type='link', id='A')]),
                    tsUs=1, actual=dict(qosMeet=False, effBwBps=0))
        self.assertFalse(f.observe(svc, data, 0.))
        self.assertFalse(f.observe(svc, data, 4.))
        self.assertTrue(f.observe(svc, {**data, 'tsUs': 2}, 8.))
        self.assertFalse(svc.cooldown)

    def test_busy_service_detail_leaves_other_events_runnable(self):
        analyzer = LinkBudgetAnalyzer()
        analyzer.services = self.services
        events = [dict(type='service_state_changed', payload=dict(
            serviceId=s, status='running', pathChanged=True)) for s in ('a', 'b')]
        live = dict(code=0, data=dict(path=dict(segments=[dict(type='link', id='D')])))
        api = SimpleNamespace(get_json=lambda path: {'code': 2003} if path.endswith('/a') else live)
        deferred = []
        updated = analyzer.service_event_update(events, api, deferred)
        self.assertEqual(deferred, events[:1])
        self.assertEqual(updated, ['b'])
        self.assertEqual(self.services['a'].paths, ['A'])
        self.assertEqual(self.services['b'].paths, ['D'])

    def test_late_ack_cannot_overwrite_newer_path(self):
        wf = SimpleNamespace(_sync_lock=asyncio.Lock(), link_budget_analyzer=self.analyzer)
        changes = {'a': dict(before=['A'], after=['B']), 'b': dict(before=['A'], after=['B'])}
        asyncio.run(PerceptionWorkflow.confirm_installed(wf, changes))
        self.assertEqual(self.services['a'].paths, ['B'])
        self.assertEqual(self.services['b'].paths, ['C'])


if __name__ == '__main__':
    unittest.main()
