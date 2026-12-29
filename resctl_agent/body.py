"""Resource control agent entry point."""
from .data_class import RoutingState
from .routing import RoutingWorkflow


def build_graph(client=None):
    """Compatibility entry point for callers of the compiled graph."""
    return RoutingWorkflow(client=client).graph


class ResctlAgent:
    """Delegate routing computation to the routing workflow."""

    def __init__(self, client=None):
        self.routing_workflow = RoutingWorkflow(client=client)
        self.result = None

    @property
    def graph(self):
        """Expose the compiled graph for existing callers."""
        return self.routing_workflow.graph

    def start(self, data: RoutingState) -> RoutingState:
        self.result = None
        self.result = self.routing_workflow.routing_plan(data)
        return self.result

    async def start_async(self, data: RoutingState) -> RoutingState:
        return await self.routing_workflow.routing_plan_async(data)

    def stop(self):
        self.routing_workflow.stopping.set()
        self.routing_workflow.interrupt.set()

    plan = start
