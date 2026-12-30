import logging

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
        self.is_switching = lambda: False

    async def _supervisor(self, state: OrchestrateGraphState):
        try:
            if self.is_switching():
                return {"next_action": "end"}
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
                logging.error("OPS failed: command=%s error=%r initialization=%s",
                              state.get("ops_message_type"), response.get("error"),
                              state.get("initialization", False))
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
        except Exception:
            logging.exception("OPS invocation failed: command=%s", state.get("ops_message_type"))
            raise
    async def _invoke_resctl_agent(self, state: OrchestrateGraphState):
        try:    
            response = await self.resctl_dispatcher.dispatch(state=state)
            if response.get("status") == "batch_stopped":
                payload = response["payload"]
                logging.info("Route submission batch stopped: code=%s accepted=%s",
                             payload["code"], len(payload["assigned_services"]))
                return {"assigned_services": payload["assigned_services"],
                        "submission_interrupted": True, "error": None}
            # A superseded batch still reports installed services. The scheduler
            # will sync OPS next, without restarting initial acquisition.
            if response.get("status") in ("success", "interrupted"):
                return {
                    "recovery_hints": response["payload"].get("recovery_hints", {}),
                    "confirmed_changes": response["payload"].get("confirmed_changes", {}),
                    "follow_up": response["status"] == "interrupted" or response["payload"].get("follow_up", False),
                    "ack_seq": (state["ops_snapshot"].get("impact_seq")
                                if response["status"] == "success" else None),
                    "assigned_services": response["payload"]["assigned_services"],
                    "error": None
                }
            if response.get("status") == "failed":
                logging.error("RESCTL failed: command=%s error=%r",
                              state.get("resctl_message_type"), response.get("error"))
                return {
                    "assigned_services": None,
                    "error": response.get("error", "unknown resctl agent error")
                }
        except Exception:
            logging.exception("RESCTL invocation failed: command=%s", state.get("resctl_message_type"))
            return {"error": "invoke resctl agent failed"}
    async def _recovery_planner(self, state: OrchestrateGraphState):
        if self.is_switching():
            return {"next_action": "end"}
        logging.error("Entering recovery: error=%r ops_command=%s resctl_command=%s "
                      "initialization=%s snapshot_present=%s assigned_present=%s model=%s",
                      state.get("error"), state.get("ops_message_type"),
                      state.get("resctl_message_type"), state.get("initialization", False),
                      state.get("ops_snapshot") is not None,
                      state.get("assigned_services") is not None, self.recovery_planner.model)
        try:
            decision = await self.recovery_planner.decide(state)
            return {
                "next_action": decision.next_action,
                "ops_message_type": decision.ops_message_type,
                "resctl_message_type": decision.resctl_message_type,
                "error": None
            }
        except Exception:
            logging.exception("Recovery planner failed: original_error=%r model=%s",
                              state.get("error"), self.recovery_planner.model)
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
        result = await self.graph.ainvoke({
            "initialization": True,
            "ops_initialized": False,
            "ops_snapshot": None,
            "assigned_services": None,
            "report_job_submitted": False,
            "error": None,
            "ops_message_type": None,
            "resctl_message_type": None
        })
        if result.get("submission_interrupted") or not result.get("report_job_submitted"):
            raise InitializationError("initialization workflow did not complete")
        return result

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
