import asyncio
import logging
import queue

from a2a_utility import create_agent_client

from .perception import PerceptionWorkflow
from .report import ReportWorkflow
from .report.worker import ReportWorker

class OpsAgent:
    def __init__(self, orchestrator_url: str):
        self.orchestrator_url = orchestrator_url
        self.orchestrator_client = create_agent_client(self.orchestrator_url)
        self.orchestrator_connected = False
        self.orchestrator_needed = False
        self.event_available = None
        self.notifier_task = None
        self.report_event_queue = queue.Queue()
        self.report_job_queue = asyncio.Queue()
        self.perception_workflow = PerceptionWorkflow(self.report_event_queue)
        self.report_workflow = ReportWorkflow()
        self.report_worker = ReportWorker(job_queue=self.report_job_queue, report_workflow=self.report_workflow)

    async def start(self):
        loop = asyncio.get_running_loop()
        self.event_available = asyncio.Event()
        self.perception_workflow.network_sensor.bind_notifier(
            lambda needed: loop.call_soon_threadsafe(
                self._signal_events,
                needed,
            )
        )
        self.notifier_task = asyncio.create_task(
            self._notify_orchestrator()
        )
        self.report_worker.start()

    async def stop(self):
        self.perception_workflow.link_budget_analyzer._qos_stop.set()
        await self.report_worker.stop()

        if self.notifier_task is not None:
            self.notifier_task.cancel()
            try:
                await self.notifier_task
            except asyncio.CancelledError:
                pass

        if self.orchestrator_connected:
            await self.orchestrator_client.close()

    async def _notify_orchestrator(self):
        while True:
            await self.event_available.wait()
            self.event_available.clear()
            needs_orchestrator = self.orchestrator_needed
            self.orchestrator_needed = False

            try:
                if needs_orchestrator:
                    if not self.orchestrator_connected:
                        await self.orchestrator_client.connect()
                        self.orchestrator_connected = True

                    await self.orchestrator_client.call({
                        "type": "EVENT_AVAILABLE",
                        "payload": {},
                    })
                else:
                    await self.perception_workflow.perception_sync_net_state()
            except Exception:
                logging.exception(
                    "Failed to process available events"
                )
                self.orchestrator_connected = False
                self._signal_events(needs_orchestrator)
                await asyncio.sleep(1)

    def _signal_events(self, needs_orchestrator: bool):
        self.orchestrator_needed = (
            self.orchestrator_needed or needs_orchestrator
        )
        self.event_available.set()

    async def perception_initial_acquire(self):
        return await self.perception_workflow.perception_initialize()

    async def perception_sync_net_state(self):
        return await self.perception_workflow.perception_sync_net_state()
