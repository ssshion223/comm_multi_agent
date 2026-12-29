"""LangGraph orchestration for protected and fallback routing."""
import logging
from dataclasses import replace
from time import monotonic
from ..data_class import RoutingState
from threading import Event
from .fallback_planner import FallbackPlanner
from .path_finder import PathFinder
from .route_planner import RoutePlanner
from .qos_weight import log_weights
from .state import RoutingGraphState
from .route_submitter import InstallationGate, JsonTransport, RouteSubmitter


class RoutingWorkflow:
    """Run serialized planning batches sharing one installation confirmation."""

    def __init__(self, client: JsonTransport | None = None):
        self.client = client
        self._owned = client is None
        self.gate = InstallationGate()
        self._reported_weights = set()
        self.stopping = Event()
        self.interrupt = Event()
        self.graph = self._build_graph()

    def _path_finder(self, state: RoutingGraphState) -> dict:
        started = monotonic()
        result = PathFinder(
            state["network_topo"], state["clusters_graph"], state["link_res"]
        ).compute(state)
        logging.info('Candidate search: services=%d elapsed=%.3fs', len(result['candidates']),
                     monotonic() - started)
        return result

    def _route_planner(self, state: RoutingGraphState) -> dict:
        started = monotonic()
        result = RoutePlanner(state["link_res"]).plan(state)
        log_weights(state['candidates'], result['planning_result'].solver_info, self._reported_weights)
        logging.info('Global routing elapsed=%.3fs', monotonic() - started)
        return result

    def _fallback_planner(self, state: RoutingGraphState) -> dict:
        started = monotonic()
        result = FallbackPlanner().plan(state)
        logging.info('Fallback routing elapsed=%.3fs', monotonic() - started)
        return result

    def _route_submitter(self, state: RoutingGraphState) -> dict:
        stop, interrupt = self.stopping.is_set, self.interrupt.is_set
        update = {}
        carried = {}
        if self.gate.pending:
            owner, sid, _, receipt = self.gate.pending
            installed = self.gate.collect(interrupt, stop)
            if installed is False:
                return {'modified_service_ids': [], 'submission_receipts': {},
                        'submission_request_ids': {}, 'submission_stop_code': owner.submission_stop_code}
            if installed:
                carried[sid] = receipt or {'code': 0, 'data': {'result': 'confirmed_after_transport_error'}}
            elif sid in state['services'] and not stop() and not interrupt():
                # The optimistic path did not take effect. Discard the entire speculative plan.
                logging.warning('Replanning after installation mismatch: service=%s actual=%s',
                                sid, owner.actual_links)
                update = self._with_path(state, sid, owner.actual_links)
                update.update(self._path_finder({**state, **update}))
                update.update(self._route_planner({**state, **update}))
                if update['planning_result'].rejected:
                    update.update(self._fallback_planner({**state, **update}))
                state = {**state, **update}
        routes = state['all_routes']
        kept = sum(tuple(state['service_paths_snapshot'][s]) == p.link_ids for s, p in routes.items())
        logging.info('Route plan: protected=%d fallback=%d retained=%d changes=%d',
                     len(state['planning_result'].accepted), len(state['fallback_result'].routes),
                     kept, len(routes) - kept)
        if self.client is None:
            from http_utility.sim_client import SimClient
            self.client = SimClient()
        result = RouteSubmitter.run(state, self.client, stop, interrupt, self.gate)
        if carried:
            result['submission_receipts'] = {**carried, **result['submission_receipts']}
            result['submission_request_ids'].setdefault(sid, owner.request_ids[sid])
            result['modified_service_ids'] = list(result['submission_receipts'])
        logging.info('Route batch: confirmed=%d interrupted=%s pending=%s',
                     len(result['modified_service_ids']), interrupt(),
                     self.gate.pending[1] if self.gate.pending else None)
        return {**update, **result}

    def close(self):
        self.stopping.set()
        self.gate.worker.shutdown(wait=True)
        if self._owned and self.client is not None:
            self.client.close()

    @staticmethod
    def _with_path(state, sid, links):
        service = replace(state['services'][sid], paths=list(links))
        return {'services': {**state['services'], sid: service},
                'service_paths_snapshot': {**state['service_paths_snapshot'], sid: list(links)}}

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
            affected_link_list=data.get("affected_link_list", []),
            service_paths_snapshot={sid: list(service.paths)
                                    for sid, service in data["services"].items()},
        )
        if "fallback_options" in data:
            state["fallback_options"] = data["fallback_options"]
        if self.gate.pending:
            _, sid, path, _ = self.gate.pending
            if sid in state['services']:
                state.update(self._with_path(state, sid, path.link_ids))
                logging.info('Planning during installation: service=%s projected=%s', sid, path.link_ids)
        return state

    def routing_plan(self, data: RoutingState) -> RoutingGraphState:
        return self.graph.invoke(self._initial_state(data))

    async def routing_plan_async(self, data: RoutingState) -> RoutingGraphState:
        return await self.graph.ainvoke(self._initial_state(data))
