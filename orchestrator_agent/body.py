

class OrchestratorAgent:
    def __init__(self, ops_agent: OpsAgent, route_agent: RouteAgent):
        self.supervisor_workflow = Supervisor()

    def start(self):
        self.workflow_manager.start()

    async def run(self):
        return await self.workflow_manager.run()
