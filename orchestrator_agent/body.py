from .orchestrate import OrchestrateWorkflow
from ..a2a_utility import create_agent_client
class OrchestratorAgent:
    def __init__(self, ops_url: str, resctl_url: str):
        self.ops_client = create_agent_client(ops_url)
        self.resctl_client = create_agent_client(resctl_url)
        self.orchestrate_workflow = OrchestrateWorkflow(
            ops_client=self.ops_client, resctl_client=self.resctl_client
        )

    async def netwokr_initialize(self):
        pass

    async def event_handle(self):
        pass