"""Generation lifecycle for the single-process multi-agent runtime."""

import asyncio
from dataclasses import dataclass
import logging
import os
from typing import Any, Callable

from a2a_utility import GenerationAgentExecutor, LocalAgentClient
from http_utility import SimClient
from ops_agent.a2a.executor import create_ops_agent_executor
from ops_agent.body import OpsAgent
from orchestrator_agent.a2a.executor import create_orchestrator_agent_executor
from orchestrator_agent.body import OrchestratorAgent
from resctl_agent.a2a.executor import create_resctl_agent_executor
from resctl_agent.body import ResctlAgent
from resctl_agent.routing.route_submitter import reset_runtime_state


ROLES = ("ops", "resctl", "orchestrator")


@dataclass
class AgentGeneration:
    generation: str
    sim_client: SimClient
    ops_agent: OpsAgent
    resctl_agent: ResctlAgent
    orchestrator_agent: OrchestratorAgent
    executors: dict[str, Any]

    async def stop(self, timeout: float = 15.0):
        """Stop one generation and release all of its simulation resources."""
        self.sim_client.stop_service_operations()
        self.resctl_agent.stop()
        resctl_executor = self.executors["resctl"]
        active = tuple(getattr(resctl_executor, "active", ()))
        if active:
            _done, pending = await asyncio.wait(active, timeout=timeout)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
        try:
            await self.ops_agent.stop()
        finally:
            reset_runtime_state()
            self.sim_client.close()


async def create_agent_generation(
        controller: "SingleProcessController",
        generation: str,
) -> AgentGeneration:
    sim_client = SimClient(use_operation_scheduler=True)
    ops_agent = None
    resctl_agent = None
    try:
        ops_agent = OpsAgent(
            sim_client=sim_client,
            notify_simulation_end=True,
        )
        resctl_agent = ResctlAgent(client=sim_client)

        ops_executor = create_ops_agent_executor(ops_agent)
        resctl_executor = create_resctl_agent_executor(resctl_agent)
        ops_client = LocalAgentClient(ops_executor.dispatch)
        resctl_client = LocalAgentClient(resctl_executor.dispatch)

        orchestrator_agent = OrchestratorAgent(
            ops_client=ops_client,
            resctl_client=resctl_client,
            manage_processes=False,
            on_scenario_end=controller.request_restart,
        )
        orchestrator_executor = create_orchestrator_agent_executor(
            orchestrator_agent
        )
        ops_agent.bind_orchestrator_client(
            LocalAgentClient(orchestrator_executor.dispatch)
        )

        await ops_agent.start()
        await orchestrator_agent.client_connect()
    except Exception:
        try:
            if resctl_agent is not None:
                resctl_agent.stop()
            if ops_agent is not None:
                await ops_agent.stop()
        finally:
            try:
                sim_client.close()
            except Exception:
                logging.exception(
                    "Failed to close simulator client after generation error"
                )
        raise

    return AgentGeneration(
        generation=generation,
        sim_client=sim_client,
        ops_agent=ops_agent,
        resctl_agent=resctl_agent,
        orchestrator_agent=orchestrator_agent,
        executors={
            "ops": ops_executor,
            "resctl": resctl_executor,
            "orchestrator": orchestrator_executor,
        },
    )


class SingleProcessController:
    """Own stable external executors and replace their backing generation."""

    def __init__(self, initial_generation: str | None = None):
        if initial_generation is None:
            initial_generation = os.getenv("AGENT_GENERATION", "")
        self._generation = initial_generation
        self._runtime: AgentGeneration | None = None
        self._ready = asyncio.Event()
        self._reset_requested = asyncio.Event()
        self._shutdown = asyncio.Event()
        self._requested_generation: str | None = None
        self.executors = {
            role: GenerationAgentExecutor(role, self)
            for role in ROLES
        }

    @property
    def generation(self) -> str:
        return self._generation

    @property
    def shutdown_requested(self) -> bool:
        return self._shutdown.is_set()

    @property
    def reset_pending(self) -> bool:
        return self._reset_requested.is_set()

    def generation_status(self) -> dict:
        return {
            "status": "success",
            "payload": {"generation": self._generation},
        }

    def request_restart(self, value: str) -> dict:
        if value == self._generation and self._ready.is_set():
            return {"status": "accept"}
        self._requested_generation = value
        self._ready.clear()
        self._reset_requested.set()
        logging.info(
            "Single-process generation reset requested: %s -> %s",
            self._generation,
            value,
        )
        return {"status": "accept"}

    def request_internal_restart(self) -> None:
        self._requested_generation = self._generation
        self._ready.clear()
        self._reset_requested.set()

    def request_shutdown(self) -> None:
        self._shutdown.set()
        self._ready.clear()

    async def wait_role_executor(self, role: str):
        await self._ready.wait()
        runtime = self._runtime
        if self._shutdown.is_set() or runtime is None:
            raise RuntimeError("Single-process runtime is not ready")
        return runtime.executors[role]

    async def wait_for_reset(self):
        await self._reset_requested.wait()

    async def wait_for_shutdown(self):
        await self._shutdown.wait()

    def claim_generation(self) -> str:
        generation = self._requested_generation
        if generation is None:
            generation = self._generation
        self._requested_generation = None
        return generation

    def activate(self, runtime: AgentGeneration, generation: str) -> None:
        self._runtime = runtime
        self._generation = generation
        os.environ["AGENT_GENERATION"] = generation
        if self._requested_generation is not None or self._shutdown.is_set():
            self._ready.clear()
        else:
            self._reset_requested.clear()
            self._ready.set()
        logging.info("Single-process generation ready: %s", generation)

    async def stop_runtime(self):
        self._ready.clear()
        runtime = self._runtime
        self._runtime = None
        if runtime is not None:
            await runtime.stop()


async def run_generation_loop(
        controller: SingleProcessController,
        runtime_factory: Callable[
            [SingleProcessController, str],
            Any,
        ] = create_agent_generation,
):
    """Run and replace generations until the process receives shutdown."""
    while not controller.shutdown_requested:
        generation = controller.claim_generation()
        try:
            runtime = await runtime_factory(controller, generation)
        except asyncio.CancelledError:
            raise
        except Exception:
            logging.exception(
                "Failed to create single-process generation %s; retrying",
                generation,
            )
            await asyncio.sleep(1)
            continue

        controller.activate(runtime, generation)
        if controller.reset_pending or controller.shutdown_requested:
            await controller.stop_runtime()
            continue

        worker = asyncio.create_task(
            runtime.orchestrator_agent.run_plans(),
            name=f"orchestrator-worker-{generation or 'initial'}",
        )
        reset_waiter = asyncio.create_task(controller.wait_for_reset())
        shutdown_waiter = asyncio.create_task(controller.wait_for_shutdown())
        try:
            done, _pending = await asyncio.wait(
                (worker, reset_waiter, shutdown_waiter),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if worker in done:
                error = worker.exception()
                if error is not None:
                    logging.error(
                        "Orchestrator generation %s stopped unexpectedly",
                        generation,
                        exc_info=(
                            type(error),
                            error,
                            error.__traceback__,
                        ),
                    )
                    controller.request_internal_restart()
                elif (
                        not controller.reset_pending
                        and not controller.shutdown_requested
                ):
                    # The old process supervisor restarted an exited agent.
                    controller.request_internal_restart()
        finally:
            for task in (reset_waiter, shutdown_waiter):
                if not task.done():
                    task.cancel()
            if not worker.done():
                worker.cancel()
            await asyncio.gather(
                worker,
                reset_waiter,
                shutdown_waiter,
                return_exceptions=True,
            )
            await controller.stop_runtime()
