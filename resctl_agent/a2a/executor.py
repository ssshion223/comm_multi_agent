"""Dispatch resource-control A2A commands."""
import asyncio
from a2a_utility import BaseAgentExecutor
from a2a_utility.process_lifecycle import generation_status, request_restart, switch_id
from ..body import ResctlAgent
from .serializer import decode_input


def recovery_hints(result):
    """Compress ranked candidates to one cover of the reachable links."""
    hints = {}
    for c in result.get("candidates", ()):
        covered, paths = set(), []
        for path in c.paths:
            if not covered.issuperset(path.link_ids):
                paths.append(list(path.link_ids))
                covered.update(path.link_ids)
        if paths:
            hints[c.service.service_id] = paths
    return hints


class ResctlAgentExecutor(BaseAgentExecutor):
    def __init__(self, resctl_agent: ResctlAgent):
        super().__init__()
        self.resctl_agent = resctl_agent
        self.active = set()
        self.batch = None
        self.pending_interrupt = None

    async def dispatch(self, request: dict) -> dict:
        try:
            if isinstance(request, dict) and request.get("type") == "AGENT_GENERATION":
                return generation_status()
            if request.get("type") == "INTERRUPT_PLAN":
                batch = request["payload"]["batch"]
                changed = request["payload"].get("changed") or ["*"]
                if batch and batch == self.batch:
                    self.resctl_agent.routing_workflow.interrupt.invalidate(changed)
                else:
                    # Each message contains the cumulative change set.
                    self.pending_interrupt = (batch, changed)
                return {"status": "accept"}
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
            if self.active:
                raise RuntimeError("A routing batch is still running")
            batch = payload.get("batch")
            changes = set(payload.get("changed") or ())
            if self.pending_interrupt and self.pending_interrupt[0] == batch:
                changes.update(self.pending_interrupt[1])
                self.pending_interrupt = None
            data = decode_input(payload["opsSnapshot"])
            # The initial rollout is marked by the orchestrator so the submitter
            # can post independent routes before waiting for their installs.
            data["initialization"] = bool(payload.get("initialization"))
            self.batch = batch
            interrupt = self.resctl_agent.routing_workflow.interrupt
            interrupt.clear()
            if changes:
                interrupt.invalidate(changes)
            task = asyncio.create_task(self.resctl_agent.start_async(data))
            self.active.add(task)
            task.add_done_callback(self.active.discard)
            result = await asyncio.shield(task)
            code = result.get("submission_stop_code")
            if code in (2001, 2002):
                return {"status": "batch_stopped", "payload": {
                    "assigned_services": list(result["modified_service_ids"]), "code": code,
                }, "error": None}
            return {"status": "interrupted" if interrupt.is_set() else "success", "payload": {
                "assigned_services": list(result["modified_service_ids"]),
                "recovery_hints": recovery_hints(result),
                "confirmed_changes": result.get("confirmed_changes", {}),
                "follow_up": result.get("follow_up", False),
            }, "error": None}
        except Exception as error:
            return {"status": "failed", "payload": None,
                    "error": f"{type(error).__name__}: {error}"}


def create_resctl_agent_executor(resctl_agent: ResctlAgent):
    return ResctlAgentExecutor(resctl_agent)
