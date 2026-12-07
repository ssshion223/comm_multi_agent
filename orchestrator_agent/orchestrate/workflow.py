from .state import OrchestrateGraphState
from langgraph.graph import START, END, StateGraph
from .supervisor import Supervisor

class OrchestrateWorkflow:
    def __init__(self):
        self.supervisor = Supervisor()
        self.graph = self._build_graph()

    def _supervisor(self, state: OrchestrateGraphState):
        try:
            pass
        except Exception:
            raise RuntimeError("suerpvisor failed")
    def _invoke_ops_agent(self, state: OrchestrateGraphState):
        try:
            pass
        except Exception:
            raise RuntimeError("invoke ops agent failed")
    def _invoke_resctl_agent(self, state: OrchestrateGraphState):
        try:    
            pass
        except Exception:
            raise RuntimeError("invoke resctl failed")
    def _recovery_planner(self, state: OrchestrateGraphState):
        try:
            pass
        except Exception:
            raise RuntimeError("recovery_planner failed")

    def _build_graph(self):
        builder = StateGraph(OrchestrateGraphState)
        builder.add_node("SUPERVISOR", self._supervisor)
        builder.add_node("INVOKE_OPS_AGENT", self._invoke_ops_agent)
        builder.add_node("INVOKE_RESCTL_AGENT", self._invoke_resctl_agent)
        builder.add_node("RECOVERY_PLANNER", self._recovery_planner)
        builder.add_edge(START, "SUPERVISOR")
        builder.add_edge("INVOKE_OPS_AGENT", "SUPERVISOR")
        builder.add_edge("INVOKE_RESCTL_AGENT", "SUPERVISOR")
        builder.add_edge("RECOVERY_PLANNER", "SUPERVISOR")

        builder.add_conditional_edges(
            "SUPERVISOR",
            lambda state: state["next_action"],
            {
                "invoke_ops": "INVOKE_OPS_AGENT",
                "invoke_resctl": "INVOKE_RESCTL_AGENT",
                "recovery": "RECOVERY_PLANNER",
                "end": END
            }
        )
        return builder.compile()

        