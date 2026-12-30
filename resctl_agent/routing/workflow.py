"""LangGraph orchestration for protected and fallback routing."""
from ..data_class import RoutingState
from threading import Event, Lock
from http_utility.config import metrics
from .fallback_planner import FallbackPlanner
from .path_finder import PathFinder
from .route_planner import RoutePlanner
from .state import RoutingGraphState
from .route_submitter import InstallWindow, JsonTransport, RouteSubmitter


class RoutingWorkflow:
    """Compile one graph and execute independent routing requests."""

    def __init__(self, client: JsonTransport | None = None):
        self.client = client
        self.stopping = Event()
        self.interrupt = Event()
        self._control = Lock()
        self._window = InstallWindow()
        self._writer = self._window.writer
        self.latest_sequence = self.ready_sequence = 0
        self._holds = {}
        self._latest = None
        self._stop_code = None
        self._stopped_through = -1
        self._pending_installation = None
        self.graph = self._build_graph()

    def hold_affected(self, payload):
        seq = int(payload["sequence"])
        with self._control:
            if seq < self.ready_sequence:
                return
            held = self._holds.setdefault(seq, {k: set() for k in ("links", "nodes", "services")})
            for key in held:
                held[key].update(payload.get(key, ()))

    def register_plan(self, sequence, data):
        with self._control:
            if sequence <= self.latest_sequence:
                return False
            self.latest_sequence = sequence
            self._latest = data
            return True

    def _held(self, sequence, sid, path):
        with self._control:
            for held in self._holds.values():
                if (sid in held["services"] or not held["links"].isdisjoint(path.link_ids)
                        or not held["nodes"].isdisjoint(path.node_ids)):
                    return True
            if sequence >= self.latest_sequence:
                return False
            data = self._latest
        service = data["services"].get(sid)
        topology = data["network_topo"]
        return (not service or not service.status
                or any(n not in topology.nodes or not topology.nodes[n].online for n in path.node_ids)
                or any(l not in topology.links or not topology.links[l].up for l in path.link_ids)
                or any(data["link_res"].get(r, 0) < service.requirement.bandwidth_bps
                       for r in path.resource_ids))

    def _path_finder(self, state: RoutingGraphState) -> dict:
        return PathFinder(
            state["network_topo"], state["clusters_graph"], state["link_res"]
        ).compute(state)

    def _route_planner(self, state: RoutingGraphState) -> dict:
        return RoutePlanner(state["link_res"]).plan(state)

    def _fallback_planner(self, state: RoutingGraphState) -> dict:
        return FallbackPlanner().plan(state)

    def check_installation(self):
        with self._writer:
            if self._window.active:
                return {"status": "installation_unconfirmed", "payload": {}}
            pending = self._pending_installation
            if pending is None:
                return {"status": "resolved", "payload": {}}
            code = RouteSubmitter.recheck(pending, self.client)
            metrics.emit("recheck", sid=pending["service_id"], code=code, request=pending.get("request"))
            if code is None:
                return {"status": "installation_unconfirmed", "payload": {"service_id": pending["service_id"]}}
            if self._window.unknown:
                self._window.unknown.popleft()
            self._pending_installation = next(iter(self._window.unknown), None)
            if code in (2001, 2002):
                return {"status": "batch_stopped", "payload": {"code": code}}
            if self._pending_installation:
                return {"status": "installation_unconfirmed",
                        "payload": {"service_id": self._pending_installation["service_id"],
                                    "confirmed": [pending["service_id"]] if code == 0 else []}}
            return {"status": "resolved", "payload": {"code": code, "service_id": pending["service_id"]}}

    def _route_submitter(self, state: RoutingGraphState) -> dict:
        seq = state.get("plan_sequence", 0)
        metrics.emit("plan_ready", seq=seq)
        with self._control:
            if seq >= self.ready_sequence:
                self.ready_sequence = seq
                self._holds = {k: v for k, v in self._holds.items() if k >= seq}

        def replaced():
            return self.interrupt.is_set() or seq < self.ready_sequence

        # A retiring plan yields the writer while its installations finish.
        with self._writer:
            if self._pending_installation is not None:
                return dict(modified_service_ids=[], submission_stop_code=None,
                            installation_unconfirmed=True, pending_installation=self._pending_installation,
                            submission_receipts={}, submission_request_ids={})
            if replaced() or self.stopping.is_set() or seq <= self._stopped_through:
                return dict(modified_service_ids=[], submission_stop_code=(
                                self._stop_code if seq <= self._stopped_through else None),
                            submission_receipts={}, submission_request_ids={})
            metrics.emit("handover", seq=seq)
            result = RouteSubmitter.run(state, self.client, self.stopping.is_set, replaced,
                                        lambda sid, path: self._held(seq, sid, path), window=self._window)
            if result["submission_stop_code"] in (2001, 2002) or result.get("installation_unconfirmed"):
                self._pending_installation = result.get("pending_installation")
                self._stop_code = result["submission_stop_code"]
                self._stopped_through = self.latest_sequence
            return result

    def _route_after_planning(self, state: RoutingGraphState) -> str:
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
        state = RoutingGraphState(
            network_topo=data["network_topo"],
            clusters_graph=data["clusters_graph"],
            link_res=data["link_res"],
            services=data["services"],
            event_replan=data.get("event_replan", False),
            plan_sequence=data.get("plan_sequence", 0),
            affected_link_list=data.get("affected_link_list", []),
            affected_service_ids=data.get("affected_service_ids", []),
            qos_repair_ids=data.get("qos_repair_ids", []),
            qos_only=data.get("qos_only", False),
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
