import asyncio
from .a2a import create_ops_server
from .body import OpsAgent

async def main():
    ops_agent = OpsAgent()
    ops_agent.start()
    try:
        await server = create_ops_server(ops_agent=ops_agent)
    finally:
        await ops_agent.stop()


if __name__ == "__main__":
    asyncio.run(main())