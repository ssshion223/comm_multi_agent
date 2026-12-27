import asyncio
from .a2a import create_ops_server
from .body import OpsAgent
from config.configuration import orchestrator_url

async def main():
    ops_agent = OpsAgent(orchestrator_url=orchestrator_url)
    await ops_agent.start()
    try:
        server = create_ops_server(ops_agent=ops_agent)
        await server.run_async()
    finally:
        await ops_agent.stop()


if __name__ == "__main__":
    import logging
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(main())
