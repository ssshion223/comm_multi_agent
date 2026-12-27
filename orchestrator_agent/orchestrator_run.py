import asyncio
from .a2a import create_orchestrator_server
from .body import OrchestratorAgent

from config.configuration import ops_url as OPS_URL, resctl_url as RESCTL_URL
async def main():
    orchestrator_agent = OrchestratorAgent(ops_url=OPS_URL, resctl_url=RESCTL_URL)
    await orchestrator_agent.client_connect()
    server = create_orchestrator_server(orchestrator_agent=orchestrator_agent)
    # Accept OPS notifications while the first routing batch is still running.
    worker = asyncio.create_task(orchestrator_agent.run_plans())
    listener = asyncio.create_task(server.run_async())
    try:
        await asyncio.wait((listener, worker), return_when=asyncio.FIRST_COMPLETED)
        if worker.done():
            worker.result()  # Propagate startup failures to the agent supervisor.
        await listener
    finally:
        worker.cancel()
        listener.cancel()
        await asyncio.gather(worker, listener, return_exceptions=True)


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(main())
