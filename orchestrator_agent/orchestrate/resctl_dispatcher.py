import asyncio
import logging
import os
from uuid import uuid4

from a2a_utility import AgentClient
from .state import OrchestrateGraphState

class ResctlDispatcher:
    def __init__(self, resctl_client: AgentClient):
        self.resctl_client = resctl_client
        self.replan = asyncio.Event()

    async def dispatch(self, state: OrchestrateGraphState):
        cmd = state.get("resctl_message_type")
        if cmd == "PLAN_PATH":
            if self.replan.is_set():
                return {"status": "interrupted", "payload": {"assigned_services": []}}
            batch = uuid4().hex
            plan = asyncio.create_task(self._send_plan_path_cmd(state, batch))
            wake = asyncio.create_task(self.replan.wait())
            try:
                await asyncio.wait((plan, wake), return_when=asyncio.FIRST_COMPLETED)
                if not plan.done():
                    try:
                        await self.resctl_client.call({
                            "type": "INTERRUPT_PLAN", "payload": {"batch": batch}
                        }, timeout=3)
                    except Exception:
                        logging.exception("Interrupt delivery failed, waiting for batch completion")
                return await plan
            finally:
                wake.cancel()
                plan.cancel()
                await asyncio.gather(wake, plan, return_exceptions=True)

    async def _send_plan_path_cmd(self, state, batch):
        # Both modes now wait for each installation before the next POST.
        return await self.resctl_client.call({
            "type": "PLAN_PATH",
            "payload": {"opsSnapshot": state.get("ops_snapshot"), "batch": batch,
                        "initialization": state.get("initialization", False),
                        "generation": os.getenv("AGENT_GENERATION", "")}
        }, timeout=86400)
