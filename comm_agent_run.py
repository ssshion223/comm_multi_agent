"""Run all three agents in one process while keeping their external APIs.

Inter-agent commands use direct in-process dispatch. The Ops, Resctl, and
Orchestrator A2A servers remain available for external callers, but no agent
calls another agent over HTTP. Scenario switches replace the in-process agent
generation without closing those external endpoints.
"""

import asyncio
import logging
import signal

from ops_agent.a2a.server import create_ops_server
from orchestrator_agent.a2a.server import create_orchestrator_server
from resctl_agent.a2a.server import create_resctl_server
from single_process_runtime import (
    SingleProcessController,
    run_generation_loop,
)


async def run():
    loop = asyncio.get_running_loop()
    controller = SingleProcessController()

    def install_signal_handlers():
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, controller.request_shutdown)
            except NotImplementedError:
                pass

    def remove_signal_handlers():
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.remove_signal_handler(sig)
            except NotImplementedError:
                pass

    install_signal_handlers()

    # External A2A endpoints stay alive across scenario generations. Their
    # stable GenerationAgentExecutor proxies swap the backing agent instances.
    servers = [
        create_ops_server(executor=controller.executors["ops"]),
        create_resctl_server(executor=controller.executors["resctl"]),
        create_orchestrator_server(
            executor=controller.executors["orchestrator"],
        ),
    ]

    server_tasks = [
        asyncio.create_task(
            server.run_async(install_signal_handlers=False),
            name=f"a2a-server-{index}",
        )
        for index, server in enumerate(servers, start=1)
    ]
    generation_task = asyncio.create_task(
        run_generation_loop(controller),
        name="single-process-generations",
    )

    try:
        done, _pending = await asyncio.wait(
            (*server_tasks, generation_task),
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in done:
            # Propagate listener failures and unexpected generation-loop exits.
            task.result()
    finally:
        controller.request_shutdown()
        for server in servers:
            server.stop()
        if not generation_task.done():
            try:
                await asyncio.wait_for(
                    asyncio.shield(generation_task),
                    timeout=20,
                )
            except asyncio.TimeoutError:
                generation_task.cancel()
        pending_servers = {task for task in server_tasks if not task.done()}
        if pending_servers:
            await asyncio.wait(pending_servers, timeout=5)
        for task in (*server_tasks, generation_task):
            if not task.done():
                task.cancel()
        await asyncio.gather(
            *server_tasks,
            generation_task,
            return_exceptions=True,
        )
        remove_signal_handlers()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    asyncio.run(run())


if __name__ == "__main__":
    main()
