import asyncio

from langgraph.graph import END, START, StateGraph

from .data_class import WorkflowState
from .supervisor import Supervisor
from .worker_gateway import WorkerGateway


class WorkflowManager:
    INITIALIZE_RETRY_SECONDS = 2.0
    EVENT_POLL_SECONDS = 0.2

    def __init__(self, supervisor: Supervisor, gateway: WorkerGateway):
        self.supervisor = supervisor
        self.gateway = gateway
        self.graph = None

    def start(self):
        self.graph = self._build_graph()

    def _build_graph(self):
        builder = StateGraph(WorkflowState)

        builder.add_node("SUPERVISOR", self._supervisor_node)
        builder.add_node("OPS_INITIALIZE", self._ops_initialize_node)
        builder.add_node("OPS_UPDATE", self._ops_update_node)
        builder.add_node("ROUTE_INITIALIZE", self._route_initialize_node)
        builder.add_node("ROUTE_UPDATE", self._route_update_node)

        builder.add_edge(START, "SUPERVISOR")
        builder.add_conditional_edges(
            "SUPERVISOR",
            lambda state: state["action"],
            {
                "call_ops_initialize": "OPS_INITIALIZE",
                "call_ops_update": "OPS_UPDATE",
                "call_route_initialize": "ROUTE_INITIALIZE",
                "call_route_update": "ROUTE_UPDATE",
                "call_end": END,
            },
        )
        builder.add_edge("OPS_INITIALIZE", "SUPERVISOR")
        builder.add_edge("OPS_UPDATE", "SUPERVISOR")
        builder.add_edge("ROUTE_INITIALIZE", "SUPERVISOR")
        builder.add_edge("ROUTE_UPDATE", "SUPERVISOR")

        return builder.compile()

    async def _supervisor_node(self, state: WorkflowState):
        decision = await self.supervisor.decide(state)
        return {"action": decision.action}

    async def _ops_initialize_node(self, state: WorkflowState):
        while True:
            try:
                initialized = self.gateway.ops_initialize()
                if initialized:
                    break
            except Exception:
                pass

            await asyncio.sleep(self.INITIALIZE_RETRY_SECONDS)

        try:
            self.gateway.start_event_polling()
            return {
                "ops_initialized": True,
                "event_poll_start": True,
                "total_poll_interval": self.EVENT_POLL_SECONDS,
                "event_trigger": False,
                "has_affected_service": False,
                "error": None,
                **self.gateway.ops_agent.get_data(),
            }
        except Exception as error:
            return {"error": str(error)}

    async def _ops_update_node(self, state: WorkflowState):
        try:
            data = self.gateway.ops_update()
            return {
                **data,
                "event_trigger": False,
                "has_affected_service": bool(
                    data["affected_services"]
                ),
                "error": None,
            }
        except Exception as error:
            return {
                "event_trigger": False,
                "has_affected_service": False,
                "error": str(error),
            }

    async def _route_initialize_node(self, state: WorkflowState):
        try:
            self.gateway.route_initialize()
            return {
                "route_initialized": True,
                "error": None,
            }
        except Exception as error:
            return {"error": str(error)}

    async def _route_update_node(self, state: WorkflowState):
        try:
            self.gateway.route_update(
                state["affected_services"]
            )
            return {
                "has_affected_service": False,
                "error": None,
            }
        except Exception as error:
            return {
                "has_affected_service": False,
                "error": str(error),
            }

    def _initial_state(self) -> WorkflowState:
        return {
            "ops_initialized": False,
            "route_initialized": False,
            "total_poll_interval": self.INITIALIZE_RETRY_SECONDS,
            "event_poll_start": False,
            "event_trigger": False,
            "has_affected_service": False,
            "error": None,
            "action": "",
            "link_res": None,
            "network_topo": None,
            "clusters_graph": None,
            "affected_services": None,
        }

    async def run_once(self, state: WorkflowState | None = None):
        if state is None:
            state = self._initial_state()
        elif state["ops_initialized"]:
            state["event_trigger"] = (
                self.gateway.has_pending_events()
            )

        return await self.graph.ainvoke(state)

    async def run(self):
        state = self._initial_state()

        while True:
            state = await self.run_once(state)
            if state["error"] is not None:
                return state

            await asyncio.sleep(
                state["total_poll_interval"]
            )
