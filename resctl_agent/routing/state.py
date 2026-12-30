"""State contract for the routing workflow."""
from ..data_class import RoutingState


class RoutingGraphState(RoutingState):
    """Per-invocation inputs and replacement node outputs.

    Inherit the public routing contract used by the compute modules.
    No invocation state is stored on the workflow instance.
    """
    planning_started: float
