from a2a_utility import BaseAgentExecutor
from ..body import OrchestratorAgent
class OrchestratorAgentExecutor(BaseAgentExecutor):
    def __init__(self, orchestrator_agent: OrchestratorAgent):
        super().__init__()
        self.orchestrator_agent = orchestrator_agent

    async def dispatch(self, request):
        message_type = request["type"]
        if message_type == "SIMULATION_ENDED":
            return self.orchestrator_agent.simulation_ended(request)
        if message_type == "QOS_AVAILABLE":
            self.orchestrator_agent.qos_available()
            return {"status": "accept"}
        if message_type == "EVENT_AVAILABLE":
            await self.orchestrator_agent.event_handle(request.get("payload", {}))
            return {
                "status": "accept"
            }

def create_orchestrator_agent_executor(orchestrator_agent: OrchestratorAgent):
    return OrchestratorAgentExecutor(orchestrator_agent=orchestrator_agent)
