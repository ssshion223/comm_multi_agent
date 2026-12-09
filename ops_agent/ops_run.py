import asyncio
from .a2a import create_ops_server
from .body import OpsAgent

async def main():
    ops_agent = OpsAgent()
    ops_agent.start()
    try:
        server = create_ops_server(ops_agent=ops_agent)
        await server.run_async()
    finally:
        await ops_agent.stop()


if __name__ == "__main__":
    asyncio.run(main())
