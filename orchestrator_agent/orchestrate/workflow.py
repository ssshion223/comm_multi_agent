from .state import OrchestrateGraphState
from langgraph.graph import START, END, StateGraph
from .supervisor import Supervisor
from .ops_dispatcher import OpsDispatcher
from .resctl_dispatcher import ResctlDispatcher
from .recovery_planner import RecoveryPlanner
from a2a_utility import AgentClient
from ..data_class import InitializationError
class OrchestrateWorkflow:
    def __init__(self, ops_client: AgentClient, resctl_client: AgentClient):
        self.supervisor = Supervisor()
        self.ops_dispatcher = OpsDispatcher(ops_client=ops_client)
        self.resctl_dispatcher = ResctlDispatcher(resctl_client=resctl_client)
        self.recovery_planner = RecoveryPlanner()
        self.graph = self._build_graph()
        self.ops_client = ops_client
        self.resctl_client = resctl_client

    async def _supervisor(self, state: OrchestrateGraphState):
        try:
            decision = self.supervisor.decide(state)
            return {
                "next_action": decision.next_action,
                "ops_message_type": decision.ops_message_type,
                "resctl_message_type": decision.resctl_message_type,
            }
        except Exception:
            raise RuntimeError("supervisor failed")
    async def _invoke_ops_agent(self, state: OrchestrateGraphState):
        try:
            response = await self.ops_dispatcher.dispatch(state=state)
            if response.get("status") == "failed":
                if state["ops_message_type"] == "OPS_INITIALIZE":
                    raise InitializationError("initialize error")
                return {
                    "ops_snapshot": None,
                    "error": response.get("error", "unknown ops agent error")
                }

            message_type = state.get("ops_message_type")
            if message_type == "OPS_INITIALIZE":
                return {
                    "ops_initialized": True,
                    "ops_snapshot": response["payload"]["snapshot"],
                    "error": None
                }
            if message_type == "OPS_SYNC_NET_STATE":
                return {
                    "ops_snapshot": response["payload"]["snapshot"],
                    "error": None
                }
            if message_type == "OPS_REPORT_CONTEXT":
                return {
                    "report_job_submitted": True,
                    "error": None
                }
        except InitializationError:
            raise InitializationError("initialize error")
    async def _invoke_resctl_agent(self, state: OrchestrateGraphState):
        try:    
            response = await self.resctl_dispatcher.dispatch(state=state)
            if response.get("status") == "success":
                return {
                    "assigned_services": response["payload"]["assigned_services"],
                    "error": None
                }
            if response.get("status") == "failed":
                return {
                    "assigned_services": None,
                    "error": response.get("error", "unknown resctl agent error")
                }
        except Exception:
            return {"error": "invoke resctl agent failed"}
    async def _recovery_planner(self, state: OrchestrateGraphState):
        try:
            decision = await self.recovery_planner.decide(state)
            return {
                "next_action": decision.next_action,
                "ops_message_type": decision.ops_message_type,
                "resctl_message_type": decision.resctl_message_type,
                "error": None
            }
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
        builder.add_conditional_edges(
            "RECOVERY_PLANNER",
            lambda state: state["next_action"],
            {
                "invoke_ops": "INVOKE_OPS_AGENT",
                "invoke_resctl": "INVOKE_RESCTL_AGENT",
                "end": END
            }
        )
        return builder.compile()

    async def network_initialize(self):
        try:
            return await self.graph.ainvoke({
                "initialization": True,
                "ops_initialized": False,
                "ops_snapshot": None,
                "assigned_services": None,
                "report_job_submitted": False,
                "error": None,
                "ops_message_type": None,
                "resctl_message_type": None
            })
        except InitializationError:
            raise InitializationError("initialize error")
        finally:
            await self.ops_client.call({"type": "OPS_RESUME_BACKGROUND", "payload": {}})

    async def event_update(self):
        try:
            return await self.graph.ainvoke({
                "initialization": False,
                "ops_initialized": True,
                "ops_snapshot": None,
                "assigned_services": None,
                "report_job_submitted": False,
                "error": None,
                "ops_message_type": None,
                "resctl_message_type": None
            })
        except Exception as error:
            raise RuntimeError(error)