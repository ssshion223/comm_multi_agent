from .state import OrchestrateGraphState, Decision


class Supervisor:
    def decide(self, state: OrchestrateGraphState) -> Decision:
        if state.get("submission_interrupted"):
            return Decision(next_action="end")
        if state.get("error") is not None:
            return Decision(next_action="recovery")
        if not state.get("ops_initialized", False):
            return Decision(
                next_action="invoke_ops",
                ops_message_type="OPS_INITIALIZE"    
            )
        if state.get("ops_snapshot") is None:
            return Decision(
                next_action="invoke_ops",
                ops_message_type="OPS_SYNC_NET_STATE"
            )
        if state.get("assigned_services") is None:
            return Decision(
                next_action="invoke_resctl",
                resctl_message_type="PLAN_PATH"
            )
        if not state.get("report_job_submitted", False):
            return Decision(
                next_action="invoke_ops",
                ops_message_type="OPS_REPORT_CONTEXT"
            )
        return Decision(next_action="end")
