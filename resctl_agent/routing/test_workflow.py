"""Routing workflow entry points and state isolation regressions."""
import asyncio
import copy
import unittest

from ..body import ResctlAgent, build_graph
from ..service.executor import decode_input, to_jsonable
from ..service.test_service import payload
from .workflow import RoutingWorkflow


class RoutingWorkflowTests(unittest.TestCase):
    def test_legacy_and_workflow_entry_points_agree(self):
        data = decode_input(payload())
        expected = to_jsonable(build_graph().invoke(data))
        agent = ResctlAgent()
        self.assertEqual(to_jsonable(agent.start(data)), expected)
        self.assertEqual(to_jsonable(agent.plan(data)), expected)
        self.assertIs(agent.graph, agent.routing_workflow.graph)
        self.assertIsNotNone(agent.result)

    def test_reused_workflow_does_not_keep_fallback_state(self):
        workflow = RoutingWorkflow()
        fallback = payload()
        fallback["link_res"]["pos-L"] = 0
        previous = workflow.routing_plan(decode_input(fallback))
        self.assertEqual(set(previous["fallback_result"].routes), {"s"})
        # Even when a caller passes an earlier output, recompute from inputs.
        previous["link_res"]["pos-L"] = 10
        result = workflow.routing_plan(previous)
        self.assertEqual(set(result["planning_result"].accepted), {"s"})
        self.assertFalse(result["fallback_result"].routes)
        self.assertFalse(result["fallback_result"].conflicts)

    def test_async_requests_are_isolated(self):
        workflow = RoutingWorkflow()
        normal = payload()
        fallback = copy.deepcopy(normal)
        fallback["link_res"]["pos-L"] = 0

        async def run():
            return await asyncio.gather(
                workflow.routing_plan_async(decode_input(normal)),
                workflow.routing_plan_async(decode_input(fallback)),
            )

        first, second = asyncio.run(run())
        self.assertEqual(set(first["planning_result"].accepted), {"s"})
        self.assertFalse(first["fallback_result"].routes)
        self.assertEqual(set(second["fallback_result"].routes), {"s"})

    def test_agent_async_entry_point(self):
        agent = ResctlAgent()
        result = asyncio.run(agent.start_async(decode_input(payload())))
        self.assertEqual(set(result["all_routes"]), {"s"})

    def test_empty_batch_and_recovery_after_failure(self):
        workflow = RoutingWorkflow()
        with self.assertRaises(KeyError):
            workflow.routing_plan({})
        data = payload()
        data["services"] = {}
        result = workflow.routing_plan(decode_input(data))
        self.assertFalse(result["all_routes"])
        self.assertFalse(result["planning_result"].rejected)
        result = workflow.routing_plan(decode_input(payload()))
        self.assertEqual(set(result["all_routes"]), {"s"})


if __name__ == "__main__":
    unittest.main()
