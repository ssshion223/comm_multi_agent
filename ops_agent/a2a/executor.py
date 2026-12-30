from a2a_utility import BaseAgentExecutor
from a2a_utility.process_lifecycle import generation_status, request_restart, switch_id
from ..body import OpsAgent
from .serializer import serialize
from ..data_class import OpsReportJob
from queue import Empty
class OpsAgentExecutor(BaseAgentExecutor):
    def __init__(self, ops_agent: OpsAgent):
        super().__init__()
        self.ops_agent = ops_agent

    async def dispatch(self, request: dict) -> dict:
        if request.get("type") == "AGENT_GENERATION":
            return generation_status()
        if request.get("type") == "RESTART_AGENT":
            value = switch_id(request)
            await request_restart(value)
            return {"status": "accept"}
        if request.get("type") == "OPS_RESUME_BACKGROUND":
            self.ops_agent.perception_workflow.resume_background()
            return {"status": "success", "payload": {}, "error": None}
        result = None
        message_type = request["type"]
        if message_type == "OPS_INITIALIZE":
            result = await self.ops_agent.perception_initial_acquire()
        if message_type == "OPS_SYNC_NET_STATE":
            result = await self.ops_agent.perception_sync_net_state()
        if message_type == "OPS_REPORT_CONTEXT":
            changes = request["payload"].get("confirmed_changes")
            hints = request["payload"].get("recovery_hints")
            if changes or hints:
                await self.ops_agent.perception_workflow.confirm_installed(changes or {}, hints)
            seq = request["payload"].get("ack_seq")
            if seq is not None:
                self.ops_agent.perception_workflow.impacts.acknowledge(seq)
            if self.ops_agent.report_event_queue.empty():
                events = []
            else:
                events = self.ops_agent.report_event_queue.get_nowait()
            job = OpsReportJob(
                events=events,
                assigned_services=request["payload"]["assigned_services"]
            )
            if events or job.assigned_services:
                await self.ops_agent.report_job_queue.put(job)
            return {
                "status": "success",
                "payload": {"report_job_submitted": True},
                "error": None
            }
        if result.get("error"):
            return {
                "status": "failed",
                "payload": None,
                "error": result["error"]
            }
        else:
            return {
                "status": "success",
                "payload": {"snapshot": serialize(result["snapshot"])},
                "error": None
            }
def create_ops_agent_executor(ops_agent: OpsAgent):
    return OpsAgentExecutor(ops_agent=ops_agent)
