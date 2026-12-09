import asyncio

from .orchestrate import OrchestrateWorkflow
from a2a_utility import create_agent_client
from .data_class import InitializationError


class OrchestratorAgent:
    def __init__(self, ops_url: str, resctl_url: str):
        self.ops_client = create_agent_client(ops_url)
        self.resctl_client = create_agent_client(resctl_url)
        self.orchestrate_workflow = OrchestrateWorkflow(
            ops_client=self.ops_client, resctl_client=self.resctl_client
        )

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
        while True:
            try:
                return (
                    await self.orchestrate_workflow
                    .network_initialize()
                )
            except InitializationError as error:
                print(f"initialization failed: {error}")
                await asyncio.sleep(1)

    async def event_handle(self):
        await self.orchestrate_workflow.event_update()
