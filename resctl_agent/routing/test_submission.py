"""Submission graph regressions with no simulator writes."""
import asyncio
import copy
import unittest
from unittest.mock import patch

from resctl_agent.routing import RoutingWorkflow
from resctl_agent.a2a.serializer import decode_input
from resctl_agent.a2a.test_service import payload


class Transport:
    def __init__(self):
        self.calls = []
        self.fail = False

    def post_json(self, path, body):
        self.calls.append((path, body))
        return {'code': 1 if self.fail else 0, 'data': {'result': 'accepted'}}


class SubmissionTests(unittest.TestCase):
    def test_normal_and_fallback_submit_final_routes(self):
        for residual in (10, 0):
            with self.subTest(residual=residual):
                data = payload()
                data['link_res']['pos-L'] = residual
                client = Transport()
                result = RoutingWorkflow(client).routing_plan(decode_input(data))
                self.assertEqual(len(client.calls), 1)
                self.assertEqual(client.calls[0][1]['segments'], [{'type': 'link', 'id': 'L'}])
                self.assertEqual(set(result['submission_receipts']), set(result['all_routes']))
                self.assertEqual(bool(result['fallback_result'].routes), residual == 0)

    def test_unchanged_paths_are_not_submitted(self):
        data = payload()
        data['services']['s']['paths'] = ['L']
        client = Transport()
        result = RoutingWorkflow(client).routing_plan(decode_input(data))
        self.assertEqual(result['service_paths_snapshot'], {'s': ['L']})
        self.assertEqual(client.calls, [])
        self.assertEqual(result['modified_service_ids'], [])
        self.assertEqual(result['submission_receipts'], {})

    def test_only_changed_paths_are_submitted(self):
        data = payload()
        data['services']['s']['paths'] = ['L']
        data['services']['t'] = copy.deepcopy(data['services']['s'])
        data['services']['t'].update(service_id='t', paths=[])
        client = Transport()
        result = RoutingWorkflow(client).routing_plan(decode_input(data))
        self.assertEqual([call[0] for call in client.calls], ['/services/t/path'])
        self.assertEqual(result['modified_service_ids'], ['t'])
        self.assertEqual(result['service_paths_snapshot'], {'s': ['L'], 't': []})

    def test_default_client_is_created_and_closed(self):
        with patch('http_utility.sim_client.SimClient') as factory:
            factory.return_value.post_json.return_value = {
                'code': 0, 'data': {'result': 'accepted'}}
            RoutingWorkflow().routing_plan(decode_input(payload()))
            factory.return_value.post_json.assert_called_once()
            factory.return_value.close.assert_called_once()

    def test_mixed_result_and_async_state_isolation(self):
        data = payload()
        data['services']['t'] = copy.deepcopy(data['services']['s'])
        data['services']['t']['service_id'] = 't'
        client = Transport()
        workflow = RoutingWorkflow(client)
        result = workflow.routing_plan(decode_input(data))
        self.assertEqual(len(result['planning_result'].accepted), 1)
        self.assertEqual(len(result['fallback_result'].routes), 1)
        self.assertEqual(set(result['submission_receipts']), {'s', 't'})
        result = asyncio.run(workflow.routing_plan_async(decode_input(payload())))
        self.assertEqual(set(result['submission_receipts']), {'s'})
        self.assertEqual(len(client.calls), 3)

    def test_submission_failure_propagates_and_next_call_recovers(self):
        client = Transport()
        workflow = RoutingWorkflow(client)
        client.fail = True
        with self.assertRaisesRegex(RuntimeError, 'Path submission failed'):
            workflow.routing_plan(decode_input(payload()))
        client.fail = False
        self.assertEqual(set(workflow.routing_plan(decode_input(payload()))['submission_receipts']), {'s'})


if __name__ == '__main__':
    unittest.main()


