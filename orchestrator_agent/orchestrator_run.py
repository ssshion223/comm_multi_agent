import asyncio
from .a2a import create_orchestrator_server
from .body import OrchestratorAgent

OPS_URL = "http://127.0.0.1:9001"
RESCTL_URL = "http://127.0.0.1:9003"
async def main():
    orchestrator_agent = OrchestratorAgent(ops_url=OPS_URL, resctl_url=RESCTL_URL)
    await orchestrator_agent.client_connect()
    await orchestrator_agent.network_initialize()
    server = create_orchestrator_server(orchestrator_agent=orchestrator_agent)
    await server.run_async()


if __name__ == "__main__":
    asyncio.run(main())