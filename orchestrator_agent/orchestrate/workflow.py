from .state import OrchestrateGraphState
from langgraph.graph import START, END, StateGraph
from .supervisor import Supervisor

class OrchestrateWorkflow:
    def __init__(self, ops_client, resctl_client):
        self.supervisor = Supervisor()
        self.graph = self._build_graph()
        self.ops_client = ops_client
        self.resctl_client = resctl_client
        
    def _supervisor(self, state: OrchestrateGraphState):
        try:
            decision = self.supervisor.decide(state)
            return {
                "next_action": decision.next_action,
                "ops_message_type": decision.ops_message_type,
                "resctl_message_type": decision.resctl_message_type,
            }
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

    async def network_initialize(self):
        try:
            await self.graph.ainvoke({
                "ops_initialized": False,
                "ops_snapshot": None,
                "route_result": None,
                "report_job_submitted": False,
                "error": None,
                "ops_message_type": None,
                "resctl_message_type": None
            })
        except Exception as error:
            return {"error": error}

    async def event_update(self):
        try:
            await self.graph.ainvoke({
                "ops_initialized": True,
                "ops_snapshot": None,
                "route_result": None,
                "report_job_submitted": False,
                "error": None,
                "ops_message_type": None,
                "resctl_message_type": None
            })
        except Exception as error:
            return {"error": error}