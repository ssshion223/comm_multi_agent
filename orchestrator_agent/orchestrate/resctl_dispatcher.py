import os

from a2a_utility import AgentClient
from .state import OrchestrateGraphState

class ResctlDispatcher:
    def __init__(self, resctl_client: AgentClient):
        self.resctl_client = resctl_client

    async def dispatch(self, state: OrchestrateGraphState):
        cmd = state.get("resctl_message_type")
        if cmd == "PLAN_PATH":
            return await self._send_plan_path_cmd(state)

    async def _send_plan_path_cmd(self, state):
        # Both modes now wait for each installation before the next POST.
        return await self.resctl_client.call({
            "type": "PLAN_PATH",
            "payload": {"opsSnapshot": state.get("ops_snapshot"),
                        "initialization": state.get("initialization", False),
                        "generation": os.getenv("AGENT_GENERATION", "")}
        }, timeout=86400)
