"""LangGraph orchestration for protected and fallback routing."""
from ..data_class import RoutingState
from threading import Event
import time
from .fallback_planner import FallbackPlanner
from .repair import scope
from .rollout import Rollout
from .path_finder import PathFinder
from .route_planner import RoutePlanner
from .state import RoutingGraphState
from .route_submitter import JsonTransport, RouteSubmitter


class Invalidation:
    """Invalidate unsent work. The next invocation inherits outstanding installs."""
    def __init__(self):
        self.clear()

    def clear(self):
        self.changed = frozenset()

    def invalidate(self, objects):
        self.changed = self.changed.union(objects)

    def set(self):
        self.invalidate(["*"])

    def is_set(self):
        return bool(self.changed)

    def emergency(self):
        return "*" in self.changed

    def blocks(self, sid, path, old):
        changed = self.changed
        return ("*" in changed or sid in changed or not changed.isdisjoint(path.link_ids)
                or not changed.isdisjoint(path.node_ids) or not changed.isdisjoint(old))


class RoutingWorkflow:
    """Compile one graph and execute independent routing requests."""

    def __init__(self, client: JsonTransport | None = None):
        self.client = client
        self.stopping = Event()
        self.interrupt = Invalidation()
        self.rollout = Rollout()
        self.graph = self._build_graph()

    def _path_finder(self, state: RoutingGraphState) -> dict:
        return PathFinder(
            state["network_topo"], state["clusters_graph"], state["link_res"]
        ).compute(state)

    def _route_planner(self, state: RoutingGraphState) -> dict:
        return RoutePlanner(state["link_res"]).plan(state)

    def _fallback_planner(self, state: RoutingGraphState) -> dict:
        return FallbackPlanner().plan(state)

    def _route_submitter(self, state: RoutingGraphState) -> dict:
        # The OPS snapshot predates candidate generation and the solver.
        # Charge that elapsed time before deciding which window to use.
        if state.get("startup_remaining") and "planning_started" in state:
            elapsed = max(0., time.monotonic() - state["planning_started"])
            state = {**state, "startup_remaining": max(0., state["startup_remaining"] - elapsed)}
        return RouteSubmitter.run(state, self.client, self.stopping.is_set, self.interrupt.is_set,
                                  blocks=self.interrupt.blocks, emergency=self.interrupt.emergency,
                                  recovery=lambda: "@recovery" in self.interrupt.changed,
                                  rollout=self.rollout,
                                  initial=bool(state.get("initialization", False)))

    def _route_after_planning(self, state: RoutingGraphState) -> str:
        # A relaxed fallback on a partial view could overload an unrelated
        # service. Leave those conflicts to the full follow-up pass.
        if state.get("impacts"):
            return "done"
        if state["planning_result"].rejected:
            return "fallback"
        return "done"

    def _build_graph(self):
        # Keep compute modules importable without loading LangGraph.
        from langgraph.graph import START, END, StateGraph

        builder = StateGraph(RoutingGraphState)
        builder.add_node("path_finder", self._path_finder)
        builder.add_node("route_planner", self._route_planner)
        builder.add_node("fallback_planner", self._fallback_planner)
        builder.add_node("route_submitter", self._route_submitter)
        builder.add_edge(START, "path_finder")
        builder.add_edge("path_finder", "route_planner")
        builder.add_conditional_edges(
            "route_planner",
            self._route_after_planning,
            {"fallback": "fallback_planner", "done": "route_submitter"},
        )
        builder.add_edge("fallback_planner", "route_submitter")
        builder.add_edge("route_submitter", END)
        return builder.compile()

    def _initial_state(self, data: RoutingState) -> RoutingGraphState:
        started = time.monotonic()
        data = scope(self.rollout.freeze(data))
        state = RoutingGraphState(
            planning_started=started,
            impacts=data.get("impacts") or {},
            startup_remaining=data.get("startup_remaining", 0.),
            initialization=bool(data.get("initialization", False)),
            network_topo=data["network_topo"],
            clusters_graph=data["clusters_graph"],
            link_res=data["link_res"],
            services=data["services"],
            service_paths_snapshot={sid: list(service.paths)
                                    for sid, service in data["services"].items()},
        )
        if "fallback_options" in data:
            state["fallback_options"] = data["fallback_options"]
        return state

    def routing_plan(self, data: RoutingState) -> RoutingGraphState:
        return self.graph.invoke(self._initial_state(data))

    async def routing_plan_async(self, data: RoutingState) -> RoutingGraphState:
        return await self.graph.ainvoke(self._initial_state(data))
