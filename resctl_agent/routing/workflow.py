"""LangGraph orchestration for protected and fallback routing."""
from ..data_class import RoutingState
from .fallback_planner import FallbackPlanner
from .path_finder import PathFinder
from .route_planner import RoutePlanner
from .state import RoutingGraphState


class RoutingWorkflow:
    """Compile one graph and execute independent routing requests."""

    def __init__(self):
        self.graph = self._build_graph()

    def _compute_candidates(self, state: RoutingGraphState) -> dict:
        return PathFinder(
            state["network_topo"], state["clusters_graph"], state["link_res"]
        ).compute(state)

    def _plan_routes(self, state: RoutingGraphState) -> dict:
        return RoutePlanner(state["link_res"]).plan(state)

    def _plan_fallback_routes(self, state: RoutingGraphState) -> dict:
        return FallbackPlanner().plan(state)

    def _route_after_planning(self, state: RoutingGraphState) -> str:
        if state["planning_result"].rejected:
            return "fallback"
        return "done"

    def _build_graph(self):
        # Keep compute modules importable without loading LangGraph.
        from langgraph.graph import START, END, StateGraph

        builder = StateGraph(RoutingGraphState)
        builder.add_node("COMPUTE_CANDIDATES", self._compute_candidates)
        builder.add_node("PLAN_ROUTES", self._plan_routes)
        builder.add_node("PLAN_FALLBACK_ROUTES", self._plan_fallback_routes)
        builder.add_edge(START, "COMPUTE_CANDIDATES")
        builder.add_edge("COMPUTE_CANDIDATES", "PLAN_ROUTES")
        builder.add_conditional_edges(
            "PLAN_ROUTES",
            self._route_after_planning,
            {"fallback": "PLAN_FALLBACK_ROUTES", "done": END},
        )
        builder.add_edge("PLAN_FALLBACK_ROUTES", END)
        return builder.compile()

    def _initial_state(self, data: RoutingState) -> RoutingGraphState:
        state = RoutingGraphState(
            network_topo=data["network_topo"],
            clusters_graph=data["clusters_graph"],
            link_res=data["link_res"],
            services=data["services"],
        )
        if "fallback_options" in data:
            state["fallback_options"] = data["fallback_options"]
        return state

    def routing_plan(self, data: RoutingState) -> RoutingGraphState:
        return self.graph.invoke(self._initial_state(data))

    async def routing_plan_async(self, data: RoutingState) -> RoutingGraphState:
        return await self.graph.ainvoke(self._initial_state(data))
