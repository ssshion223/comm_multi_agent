from a2a_utility import BaseAgentExecutor
from ..body import OrchestratorAgent
class OrchestratorAgentExecutor(BaseAgentExecutor):
    def __init__(self, orchestrator_agent: OrchestratorAgent):
        super().__init__()
        self.orchestrator_agent = orchestrator_agent

    def dispatch(self, request):
        pass


def create_orchestrator_agent_executor(orchestrator_agent: OrchestratorAgent):
    return OrchestratorAgentExecutor(orchestrator_agent=orchestrator_agent)