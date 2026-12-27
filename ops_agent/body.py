import asyncio
import logging
import os
import queue
from uuid import uuid4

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
        self.urgent = set()
        self.event_available = None
        self.notifier_task = None
        self.switch_id = None
        self.report_event_queue = queue.Queue()
        self.report_job_queue = asyncio.Queue()
        self.perception_workflow = PerceptionWorkflow(self.report_event_queue)
        self.report_workflow = ReportWorkflow()
        self.report_worker = ReportWorker(job_queue=self.report_job_queue, report_workflow=self.report_workflow)

    async def start(self):
        loop = asyncio.get_running_loop()
        self.event_available = asyncio.Event()
        self.perception_workflow.link_budget_analyzer.on_qos_changed = (
            lambda: loop.call_soon_threadsafe(self._signal_events, True)
        )
        def drift(sid):
            self.perception_workflow.network_sensor.event_queue.put([{
                "type": "service_state_changed",
                "payload": {"serviceId": sid, "status": "running", "pathChanged": True},
            }])
            loop.call_soon_threadsafe(self._signal_events, True)
        self.perception_workflow.link_budget_analyzer.on_path_drift = drift
        if os.getenv("AGENT_CONTROL_SOCKET"):
            self.perception_workflow.network_sensor.on_simulation_ended = (
                lambda: loop.call_soon_threadsafe(self._signal_simulation_ended)
            )
        self.perception_workflow.network_sensor.bind_notifier(
            lambda needed, urgent=False: loop.call_soon_threadsafe(
                self._signal_events,
                needed, urgent,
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
            urgent, self.urgent = self.urgent, set()
            needs_orchestrator = self.orchestrator_needed
            self.orchestrator_needed = False

            try:
                if needs_orchestrator or self.switch_id:
                    if not self.orchestrator_connected:
                        await self.orchestrator_client.connect()
                        self.orchestrator_connected = True

                    if self.switch_id:
                        response = await self.orchestrator_client.call({
                            "type": "SIMULATION_ENDED",
                            "payload": {"switch_id": self.switch_id,
                                        "generation": os.getenv("AGENT_GENERATION", "")},
                        })
                        if not response or response.get("status") != "accept":
                            raise RuntimeError("Simulation end notification was not acknowledged")
                        continue
                    response = await self.orchestrator_client.call({
                        "type": "EVENT_AVAILABLE",
                        "payload": {"urgent": sorted(urgent)},
                    })
                    if not response or response.get("status") != "accept":
                        raise RuntimeError("Event not acknowledged")
                else:
                    result = await self.perception_workflow.perception_sync_net_state()
                    if result.get("error"):
                        self._signal_events(True)
            except Exception:
                logging.exception(
                    "Failed to process available events"
                )
                self.orchestrator_connected = False
                self._signal_events(needs_orchestrator, urgent)
                await asyncio.sleep(1)

    def _signal_simulation_ended(self):
        self.switch_id = self.switch_id or uuid4().hex
        logging.info("Events returned 2001 three times; switching scenario: %s", self.switch_id)
        self.event_available.set()

    def _signal_events(self, needs_orchestrator: bool, urgent=False):
        self.urgent.update(urgent or ())
        self.orchestrator_needed = (
            self.orchestrator_needed or needs_orchestrator
        )
        self.event_available.set()

    async def perception_initial_acquire(self):
        return await self.perception_workflow.perception_initialize()

    async def perception_sync_net_state(self):
        return await self.perception_workflow.perception_sync_net_state()
