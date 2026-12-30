from a2a_utility import AgentClient
from .state import OrchestrateGraphState
class OpsDispatcher:
    def __init__(self, ops_client: AgentClient):
        self.ops_client = ops_client


    async def dispatch(self, state: OrchestrateGraphState):
        cmd = state.get("ops_message_type")
        if cmd == "OPS_INITIALIZE":
            return await self._send_initialize_cmd(state)
        if cmd == "OPS_SYNC_NET_STATE":
            return await self._send_sync_net_state_cmd(state)
        if cmd == "OPS_REPORT_CONTEXT":
            return await self._send_report_cmd(state)
        
    async def _send_initialize_cmd(self, state) -> dict:
        return await self.ops_client.call({
            "type": "OPS_INITIALIZE",
            "payload": {}
        })

    async def _send_sync_net_state_cmd(self, state) -> dict:
        return await self.ops_client.call({
            "type": "OPS_SYNC_NET_STATE",
            "payload": {}
        })

    async def _send_report_cmd(self, state) -> dict:
        return await self.ops_client.call({
            "type": "OPS_REPORT_CONTEXT",
            "payload": {
                "ack_seq": state.get("ack_seq"),
                "recovery_hints": state.get("recovery_hints", {}),
                "confirmed_changes": state.get("confirmed_changes", {}),
                "assigned_services": state.get("assigned_services")
            }
        })
