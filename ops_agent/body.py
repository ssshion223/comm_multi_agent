import asyncio
import logging
import os
import queue
from uuid import uuid4

from a2a_utility import create_agent_client
from config.configuration import qos_poll_seconds

from .perception import PerceptionWorkflow
from .report import ReportWorkflow
from .report.worker import ReportWorker

class OpsAgent:
    def __init__(self, orchestrator_url: str):
        self.orchestrator_url = orchestrator_url
        self.orchestrator_client = create_agent_client(self.orchestrator_url)
        self.orchestrator_connected = False
        self.orchestrator_needed = False
        self.pending_changes = {"links": set(), "nodes": set(), "services": set()}
        self.event_available = None
        self.notifier_task = None
        self.qos_task = None
        self.qos_needed = False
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
        if os.getenv("AGENT_CONTROL_SOCKET"):
            self.perception_workflow.network_sensor.on_simulation_ended = (
                lambda: loop.call_soon_threadsafe(self._signal_simulation_ended)
            )
        self.perception_workflow.network_sensor.bind_notifier(
            lambda needed, events: loop.call_soon_threadsafe(
                self._signal_events,
                needed,
                events,
            )
        )
        self.notifier_task = asyncio.create_task(
            self._notify_orchestrator()
        )
        self.report_worker.start()
        if qos_poll_seconds:
            self.qos_task = asyncio.create_task(self._monitor_qos())

    async def _monitor_qos(self):
        workflow = self.perception_workflow
        while not self.switch_id:
            await asyncio.sleep(qos_poll_seconds)
            if not workflow._initial_ready or self.switch_id:
                continue
            try:
                due = await asyncio.to_thread(workflow.link_budget_analyzer.sample_actual_qos,
                                              workflow.network_sensor.client)
                if due and not self.switch_id:
                    self.qos_needed = True
                    self.event_available.set()
            except Exception:
                logging.exception("Actual QoS monitoring failed")

    async def stop(self):
        self.perception_workflow.link_budget_analyzer._qos_stop.set()
        await self.perception_workflow.stop_path_retries()
        if self.qos_task:
            self.qos_task.cancel()
            await asyncio.gather(self.qos_task, return_exceptions=True)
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
            qos_needed, self.qos_needed = self.qos_needed, False

            try:
                if needs_orchestrator or self.switch_id or qos_needed:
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
                    if not needs_orchestrator:
                        if not self.perception_workflow.network_sensor.event_queue.empty():
                            await self.perception_workflow.perception_sync_net_state(background=True)
                        await self.orchestrator_client.call({"type": "QOS_AVAILABLE", "payload": {}})
                        continue
                    changes = {k: sorted(v) for k, v in self.pending_changes.items()}
                    self.pending_changes = {k: set() for k in changes}
                    try:
                        await self.orchestrator_client.call({
                            "type": "EVENT_AVAILABLE",
                            "payload": changes,
                        })
                    except Exception:
                        for key, ids in changes.items():
                            self.pending_changes[key].update(ids)
                        raise
                else:
                    await self.perception_workflow.perception_sync_net_state(background=True)
            except Exception:
                logging.exception(
                    "Failed to process available events"
                )
                self.orchestrator_connected = False
                self._signal_events(needs_orchestrator)
                await asyncio.sleep(1)

    def _signal_simulation_ended(self):
        self.switch_id = self.switch_id or uuid4().hex
        logging.info("Events returned 2001 three times; switching scenario: %s", self.switch_id)
        self.event_available.set()

    def _signal_events(self, needs_orchestrator: bool, events=()):
        for event in events:
            payload = event["payload"]
            for key, field in (("links", "linkId"), ("nodes", "nodeId"), ("services", "serviceId")):
                if payload.get(field) and not payload.get("pathChanged"):
                    self.pending_changes[key].add(payload[field])
        self.orchestrator_needed = (
            self.orchestrator_needed or needs_orchestrator
        )
        self.event_available.set()

    async def perception_initial_acquire(self):
        return await self.perception_workflow.perception_initialize()

    async def perception_sync_net_state(self):
        return await self.perception_workflow.perception_sync_net_state()
