"""Dispatch resource-control A2A commands."""
import asyncio
from config.configuration import metrics
from a2a_utility import BaseAgentExecutor
from a2a_utility.process_lifecycle import generation_status, request_restart, switch_id
from ..body import ResctlAgent
from .serializer import decode_input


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
                if batch and batch == self.batch:
                    self.resctl_agent.routing_workflow.interrupt.set()
                else:
                    # The small interrupt message can arrive before the snapshot.
                    self.pending_interrupt = batch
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
            if not isinstance(request, dict) or request.get("type") not in ("PLAN_PATH", "HOLD_AFFECTED", "CHECK_INSTALLATION"):
                raise ValueError("Unsupported command; expected PLAN_PATH")
            payload = request.get("payload")
            if not isinstance(payload, dict) or (request["type"] == "PLAN_PATH" and
                                                 not isinstance(payload.get("opsSnapshot"), dict)):
                raise ValueError("payload.opsSnapshot must be a complete snapshot object")
            generation = generation_status()["payload"]["generation"]
            if (("generation" in payload and payload["generation"] != generation)
                    or self.resctl_agent.routing_workflow.stopping.is_set()):
                return {"status": "batch_stopped", "payload": {"assigned_services": [], "code": None},
                        "error": None}
            workflow = self.resctl_agent.routing_workflow
            if request["type"] == "CHECK_INSTALLATION":
                return await asyncio.to_thread(workflow.check_installation)
            if request["type"] == "HOLD_AFFECTED":
                workflow.hold_affected(payload)
                return {"status": "accept"}
            batch = payload.get("batch")
            if batch and batch == self.pending_interrupt:
                self.pending_interrupt = None
                return {"status": "interrupted", "payload": {"assigned_services": []}}
            data = decode_input(payload["opsSnapshot"])
            sequence = int(payload.get("sequence", workflow.latest_sequence + 1))
            if not workflow.register_plan(sequence, data):
                return {"status": "interrupted", "payload": {"assigned_services": []}}
            data["plan_sequence"] = sequence
            data["event_replan"] = payload.get("eventReplan", False)
            snapshot = payload["opsSnapshot"]
            if snapshot.get("metrics_run"):
                metrics.start("resctl", snapshot["metrics_run"])
            metrics.emit("plan_start", seq=sequence, events=snapshot.get("metrics_events", {}),
                         mode="qos" if data.get("qos_only") else "event" if data["event_replan"] else "initial",
                         affected=data["affected_service_ids"], repairs=data["qos_repair_ids"])
            self.batch = batch
            interrupt = self.resctl_agent.routing_workflow.interrupt
            interrupt.clear()
            task = asyncio.create_task(self.resctl_agent.start_async(data))
            self.active.add(task)
            task.add_done_callback(self.active.discard)
            result = await asyncio.shield(task)
            code = result.get("submission_stop_code")
            metrics.emit("plan_end", seq=sequence, code=code, confirmed=result["modified_service_ids"],
                         replaced=sequence < workflow.ready_sequence,
                         unconfirmed=result.get("installation_unconfirmed", False))
            if result.get("installation_unconfirmed"):
                return {"status": "installation_unconfirmed", "payload": {
                    "assigned_services": list(result["modified_service_ids"]),
                    "service_id": result["pending_installation"]["service_id"],
                    "affected_service_ids": data.get("affected_service_ids", [])}}
            if code in (2001, 2002):
                return {"status": "batch_stopped", "payload": {
                    "assigned_services": list(result["modified_service_ids"]), "code": code,
                }, "error": None}
            return {"status": "interrupted" if interrupt.is_set() or sequence < workflow.ready_sequence else "success", "payload": {
                "assigned_services": list(result["modified_service_ids"]),
            }, "error": None}
        except Exception as error:
            return {"status": "failed", "payload": None,
                    "error": f"{type(error).__name__}: {error}"}


def create_resctl_agent_executor(resctl_agent: ResctlAgent):
    return ResctlAgentExecutor(resctl_agent)
