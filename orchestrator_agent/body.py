import asyncio
import inspect
import logging
import os

from .orchestrate import OrchestrateWorkflow
from a2a_utility import create_agent_client
from a2a_utility.process_lifecycle import request_restart, switch_id


class OrchestratorAgent:
    def __init__(
            self,
            ops_url: str | None = None,
            resctl_url: str | None = None,
            *,
            ops_client=None,
            resctl_client=None,
            manage_processes: bool = True,
            on_scenario_end=None,
    ):
        if ops_client is None:
            if not ops_url:
                raise ValueError("ops_url or ops_client is required")
            ops_client = create_agent_client(ops_url)
        if resctl_client is None:
            if not resctl_url:
                raise ValueError("resctl_url or resctl_client is required")
            resctl_client = create_agent_client(resctl_url)
        self.ops_client = ops_client
        self.resctl_client = resctl_client
        self.manage_processes = manage_processes
        self.on_scenario_end = on_scenario_end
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
            except Exception:
                await asyncio.sleep(0.5)

    async def network_initialize(self):
        attempt = 0
        while self.switch_id is None:
            attempt += 1
            try:
                result = (
                    await self.orchestrate_workflow
                    .network_initialize()
                )
                if attempt > 1:
                    logging.info(
                        "Network initialization recovered after %d attempts",
                        attempt,
                    )
                return result
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if attempt == 1 or attempt % 10 == 0:
                    logging.warning(
                        "Network initialization waiting for simulator "
                        "(attempt %d): %s",
                        attempt,
                        error,
                    )
                await asyncio.sleep(1)

    async def event_handle(self):
        # Acknowledge without waiting for the running graph or its submission lock.
        self.replan.set()

    async def run_plans(self):
        async with self.event_lock:
            await self.network_initialize()
        while self.switch_id is None:
            await self.replan.wait()
            async with self.event_lock:
                if self.switch_id is not None:
                    return
                self.replan.clear()
                try:
                    await self.orchestrate_workflow.event_update()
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
            self.replan.set()
            if self.manage_processes:
                self.switch_task = asyncio.create_task(self._switch_processes(value))
            elif self.on_scenario_end is not None:
                result = self.on_scenario_end(value)
                if inspect.isawaitable(result):
                    self.switch_task = asyncio.create_task(result)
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
