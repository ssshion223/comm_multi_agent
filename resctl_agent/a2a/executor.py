"""Dispatch resource-control A2A commands."""
import asyncio
from a2a_utility import BaseAgentExecutor
from a2a_utility.process_lifecycle import generation_status, request_restart, switch_id
from ..body import ResctlAgent
from .serializer import decode_input


class ResctlAgentExecutor(BaseAgentExecutor):
    def __init__(self, resctl_agent: ResctlAgent):
        super().__init__()
        self.resctl_agent = resctl_agent
        self.active = set()

    async def dispatch(self, request: dict) -> dict:
        try:
            if isinstance(request, dict) and request.get("type") == "AGENT_GENERATION":
                return generation_status()
            if isinstance(request, dict) and request.get("type") == "RESTART_AGENT":
                value = switch_id(request)
                if generation_status()["payload"]["generation"] == value:
                    return {"status": "accept"}
                self.resctl_agent.routing_workflow.stopping.set()
                if self.active:
                    await asyncio.gather(*(asyncio.shield(task) for task in tuple(self.active)),
                                         return_exceptions=True)
                await request_restart(value)
                return {"status": "accept"}
            if not isinstance(request, dict) or request.get("type") != "PLAN_PATH":
                raise ValueError("Unsupported command; expected PLAN_PATH")
            payload = request.get("payload")
            if not isinstance(payload, dict) or not isinstance(payload.get("opsSnapshot"), dict):
                raise ValueError("payload.opsSnapshot must be a complete snapshot object")
            generation = generation_status()["payload"]["generation"]
            if (("generation" in payload and payload["generation"] != generation)
                    or self.resctl_agent.routing_workflow.stopping.is_set()):
                return {"status": "batch_stopped", "payload": {"assigned_services": [], "code": None},
                        "error": None}
            data = decode_input(payload["opsSnapshot"])
            data["initialization"] = payload.get("initialization") is True
            task = asyncio.create_task(self.resctl_agent.start_async(data))
            self.active.add(task)
            task.add_done_callback(self.active.discard)
            result = await asyncio.shield(task)
            code = result.get("submission_stop_code")
            if code in (2001, 2002):
                return {"status": "batch_stopped", "payload": {
                    "assigned_services": list(result["modified_service_ids"]), "code": code,
                }, "error": None}
            return {"status": "success", "payload": {
                "assigned_services": list(result["modified_service_ids"]),
            }, "error": None}
        except Exception as error:
            return {"status": "failed", "payload": None,
                    "error": f"{type(error).__name__}: {error}"}


def create_resctl_agent_executor(resctl_agent: ResctlAgent):
    return ResctlAgentExecutor(resctl_agent)
