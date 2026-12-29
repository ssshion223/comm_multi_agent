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
        self.preempt = asyncio.Event()

        self.changed = set()

    def invalidate(self, objects):
        self.changed.update(objects if isinstance(objects, list) else ["*"])
        self.preempt.set()

    def reset_changes(self):
        self.preempt.clear()
        self.changed.clear()

    async def dispatch(self, state: OrchestrateGraphState):
        if state.get("resctl_message_type") != "PLAN_PATH":
            raise ValueError("Expected PLAN_PATH")
        batch = uuid4().hex
        plan = asyncio.create_task(self._send_plan_path_cmd(state, batch))
        wake = None
        try:
            while not plan.done():
                wake = asyncio.create_task(self.preempt.wait())
                await asyncio.wait((plan, wake), return_when=asyncio.FIRST_COMPLETED)
                if plan.done():
                    break
                self.preempt.clear()
                try:
                    await self.resctl_client.call({
                        "type": "INTERRUPT_PLAN",
                        "payload": {"batch": batch, "changed": sorted(self.changed)}
                    }, timeout=3)
                except Exception:
                    logging.exception("Interrupt delivery failed, waiting for batch completion")
                    break
            return await plan
        finally:
            tasks = [t for t in (wake, plan) if t is not None]
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _send_plan_path_cmd(self, state, batch):
        # Resctl can yield an in-flight window to a newer snapshot.
        return await self.resctl_client.call({
            "type": "PLAN_PATH",
            "payload": {"opsSnapshot": state.get("ops_snapshot"), "batch": batch,
                        "changed": sorted(self.changed),
                        "initialization": bool(state.get("initialization")),
                        "generation": os.getenv("AGENT_GENERATION", "")}
        }, timeout=86400)
