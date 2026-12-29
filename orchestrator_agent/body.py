import asyncio
import time
from config.rollout import STARTUP, STEADY
import logging
import os

from .orchestrate import OrchestrateWorkflow
from a2a_utility import create_agent_client
from a2a_utility.process_lifecycle import request_restart, switch_id
from .data_class import InitializationError


class OrchestratorAgent:
    def __init__(self, ops_url: str, resctl_url: str):
        self.ops_client = create_agent_client(ops_url)
        self.resctl_client = create_agent_client(resctl_url)
        self.orchestrate_workflow = OrchestrateWorkflow(
            ops_client=self.ops_client, resctl_client=self.resctl_client
        )
        self.event_lock = asyncio.Lock()
        self.replan = self.orchestrate_workflow.resctl_dispatcher.replan
        self.switch_task = None
        self.switch_id = None
        self.orchestrate_workflow.is_switching = lambda: self.switch_id is not None

    async def client_connect(self):
        await self._connect_client(self.ops_client)
        await self._connect_client(self.resctl_client)

    @staticmethod
    async def _connect_client(client):
        while True:
            try:
                await client.connect()
                return
            except Exception as error:
                logging.warning("Agent unavailable at %s (%s)", client.base_url, type(error).__name__)
                await asyncio.sleep(1)

    async def network_initialize(self):
        while self.switch_id is None:
            try:
                return (
                    await self.orchestrate_workflow
                    .network_initialize()
                )
            except InitializationError as error:
                print(f"initialization failed: {error}")
                await asyncio.sleep(1)

    async def event_handle(self, urgent=True):
        # Acknowledge without waiting for the running graph or its submission lock.
        if urgent:
            self.orchestrate_workflow.resctl_dispatcher.invalidate(urgent)
        self.replan.set()

    @staticmethod
    def _interval(result, elapsed):
        if not result or result.get("error"):
            return 3.
        if result.get("follow_up"):
            return .5
        snapshot = result.get("ops_snapshot") or {}
        if snapshot.get("refresh_pending"):
            return 1.
        if snapshot.get("impacts"):
            return 3.
        period = STARTUP.review if snapshot.get("startup_remaining", 0) > 0 else STEADY.review
        return max(1., period - elapsed)

    async def run_plans(self):
        started = time.monotonic()
        async with self.event_lock:
            initial = await self.network_initialize()
        # Never interrupt a submission for a timer. An actual event can wake
        # us immediately, even during the short post-repair settling window.
        interval = self._interval(initial, time.monotonic() - started)
        while self.switch_id is None:
            try:
                await asyncio.wait_for(self.replan.wait(), timeout=interval)
            except asyncio.TimeoutError:
                pass
            async with self.event_lock:
                if self.switch_id is not None:
                    return
                self.replan.clear()
                self.orchestrate_workflow.resctl_dispatcher.reset_changes()
                try:
                    started = time.monotonic()
                    result = await self.orchestrate_workflow.event_update()
                    interval = self._interval(result, time.monotonic() - started)
                except Exception:
                    logging.exception("Event planning failed, retrying with a fresh snapshot")
                    self.replan.set()
                    await asyncio.sleep(1)

    def simulation_ended(self, request):
        value = switch_id(request)
        if request["payload"].get("generation") != os.getenv("AGENT_GENERATION", ""):
            return {"status": "accept"}
        if self.switch_id is None:
            self.switch_id = value
            self.switch_task = asyncio.create_task(self._switch_processes(value))
        return {"status": "accept"}

    async def _restart_peer(self, client, name, value):
        restart_accepted = False
        while True:
            try:
                await client.connect()
                response = await client.call({"type": "AGENT_GENERATION", "payload": {}}, timeout=5)
                if response and (response.get("payload") or {}).get("generation") == value:
                    logging.info("%s new process ready: %s", name, value)
                    return
                if not restart_accepted:
                    response = await client.call({
                        "type": "RESTART_AGENT", "payload": {"switch_id": value},
                    }, timeout=60)
                    restart_accepted = bool(response and response.get("status") == "accept")
            except Exception as error:
                logging.info("Waiting for %s during switch %s: %s", name, value, error)
            await asyncio.sleep(1)

    async def _switch_processes(self, value):
        logging.info("Restarting agent processes for scenario switch %s", value)
        await self._restart_peer(self.resctl_client, "Resctl", value)
        async with self.event_lock:
            await self._restart_peer(self.ops_client, "Ops", value)
            while True:
                try:
                    await request_restart(value)
                    return
                except (OSError, RuntimeError, TimeoutError) as error:
                    logging.info("Waiting for local supervisor for switch %s: %s", value, error)
                    await asyncio.sleep(1)
