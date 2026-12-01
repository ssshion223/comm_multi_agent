from .data_class import WorkflowState, Decision
class Supervisor:
    def __init__(self):
        pass
    async def decide(self, state: WorkflowState) -> Decision:
        if state["error"] is not None:
            return Decision("call_end")

        if not state["ops_initialized"]:
            return Decision("call_ops_initialize")

        if not state["route_initialized"]:
            return Decision("call_route_initialize")

        if not state["event_trigger"]:
            return Decision("start_event_poll")
        
        if state["event_trigger"]:
            return Decision("call_ops_update")

        if state["has_affected_service"]:
            return Decision("call_route_update")

        return Decision("call_end")
