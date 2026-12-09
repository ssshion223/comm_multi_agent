from .perception import PerceptionWorkflow
from .report import ReportWorkflow
from .report.worker import ReportWorker
import queue
import asyncio

class OpsAgent:
    def __init__(self):
        self.report_event_queue = queue.Queue()
        self.report_job_queue = asyncio.Queue()
        self.perception_workflow = PerceptionWorkflow(self.report_event_queue)
        self.report_workflow = ReportWorkflow()
        self.report_worker = ReportWorker(job_queue=self.report_job_queue, report_workflow=self.report_workflow)
    # def _has_pending_events(self) -> bool:
    #     return not self.network_sensor.event_queue.empty()
    def start(self):
        self.report_worker.start()
    async def stop(self):
        self.perception_workflow.link_budget_analyzer._qos_stop.set()
        await self.report_worker.stop()

    async def perception_initial_acquire(self):
        return await self.perception_workflow.perception_initialize()

    async def perception_sync_net_state(self):
        return await self.perception_workflow.perception_sync_net_state()