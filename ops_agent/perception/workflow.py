import asyncio
from .network_sensor import NetworkSensor
import logging
from .topology_manager import TopologyManager
from .link_budget_analyzer import LinkBudgetAnalyzer
from .state import PerceptionGraphState
from langgraph.graph import START, END, StateGraph
from ..data_class import OpsSnapshot
class PerceptionWorkflow:
    def __init__(self, report_event_queue=None, sim_client=None):
        self.network_sensor = NetworkSensor(client=sim_client)
        self.topology_manager = TopologyManager()
        self.link_budget_analyzer = LinkBudgetAnalyzer()
        self.report_event_queue = report_event_queue
        self._initial_ready = False
        self._sync_lock = asyncio.Lock()
        # A background sync can drain a link event before the planning sync.
        self._pending_links: set[str] = set()
        self._pending_affected_services: set[str] = set()
        self.graph = self._build_graph()
    def _initial_perception(self, state: PerceptionGraphState):
        try:
            acquired = self.network_sensor.initial_acquire()
            if acquired is False:
                raise RuntimeError("initial acquisition failed")
            self.topology_manager.load()
            services = self.link_budget_analyzer.load_services(self.topology_manager.topology)
            self.link_budget_analyzer.mark_missing_services(
                self.network_sensor.missing_service_ids
            )
            self.topology_manager.bind_uav_masters(services)
            self._initial_ready = True
            self.resume_background()
            return {"initial_acquired": True, "error": None}
        except Exception:
            self._initial_ready = False
            logging.exception("Initial perception failed")
            raise RuntimeError("initial perception failed")
        
    def resume_background(self):
        """Start both readers as soon as the initial service data is available."""
        if self._initial_ready and (not self.network_sensor._thread or not self.network_sensor._thread.is_alive()):
            self.link_budget_analyzer.start_qos_retry(self.network_sensor.client)
            self.network_sensor.start_event_poll()
            logging.info("OPS data loaded; QoS retry and event polling started")

    @staticmethod
    def _affected_services(events, topology, services):
        """Resolve services affected by events before applying the event batch."""
        affected: set[str] = set()
        for event in events:
            event_type = event["type"]
            payload = event.get("payload") or {}

            if event_type == "link_state_changed":
                if payload.get("event") != "link_down":
                    continue
                link_id = payload.get("linkId")
                affected.update(
                    service_id
                    for service_id, service in services.items()
                    if service.status and link_id in service.paths
                )
                continue

            if event_type == "node_state_changed":
                if payload.get("state") != "offline":
                    continue
                node_id = payload.get("nodeId")
                incident_links = {
                    link_id
                    for link_ids in topology.adjacency.get(node_id, {}).values()
                    for link_id in link_ids
                }
                affected.update(
                    service_id
                    for service_id, service in services.items()
                    if service.status and (
                        node_id in (service.src_node_id, service.dst_node_id)
                        or not incident_links.isdisjoint(service.paths)
                    )
                )
                continue

            if event_type == "service_state_changed":
                service_id = payload.get("serviceId")
                if (payload.get("status") == "running" and service_id
                        and service_id not in services):
                    affected.add(service_id)

        return affected

    def _sync_net_state(self, state: PerceptionGraphState):
        try:
            events = self.network_sensor.drain_events()
            self._pending_affected_services.update(self._affected_services(
                events,
                self.topology_manager.topology,
                self.link_budget_analyzer.services_snapshot(),
            ))
            self._pending_links.update(
                event["payload"]["linkId"] for event in events
                if event["type"] == "link_state_changed"
            )
            report_events = [
                event
                for event in events
                if not (
                    event["type"] == "service_state_changed"
                    and event["payload"]["pathChanged"] is True
                )
            ]
            if report_events:
                self.report_event_queue.put(report_events)
            self.topology_manager.topo_event_update(events)
            updated_service_ids = self.link_budget_analyzer.service_event_update(
                events,
                self.network_sensor.client,
            )
            updated_service_ids = list(dict.fromkeys(
                updated_service_ids
                + sorted(self.link_budget_analyzer.pop_changed_services())
            ))
            if updated_service_ids:
                self.topology_manager.bind_uav_masters(
                    self.link_budget_analyzer.services_snapshot(),
                    service_ids=updated_service_ids,
                )
            return {"sync_net_state": True, "error": None}
        except Exception:
            raise RuntimeError("sync net state failed")

    def _link_resource_assessment(self, state: PerceptionGraphState):
        try:
            self._test_services = self.link_budget_analyzer.link_budget_compute(self.topology_manager.topology)
            return {"link_assessment": True, "error": None}
        except Exception:
            raise RuntimeError("link assessment failed")

    def _build_snapshot(self, state: PerceptionGraphState):
        try:
            # Keep all services internally for background bandwidth accounting;
            # only test services are candidates for downstream route planning.
            snapshot = OpsSnapshot(
                link_res=dict(self.link_budget_analyzer.residual_bw),
                network_topo=self.topology_manager.topology,
                clusters_graph=self.topology_manager.cluster_graph,
                services=self._test_services,
                affected_link_list=sorted(self._pending_links),
                affected_service_ids=sorted(self._pending_affected_services),
            )
            return {
                "snapshot": snapshot,
                "build_snapshot": True,
                "error": None
                }
        except Exception:
            raise RuntimeError("build snapshot failed")

    def _build_graph(self):
        builder = StateGraph(PerceptionGraphState)
        builder.add_node("INITIAL_PERCEPTION", self._initial_perception)
        builder.add_node("SYNC_NET_STATE", self._sync_net_state)
        builder.add_node("LINK_RESOURCE_ASSESSMENT", self._link_resource_assessment)
        builder.add_node("BUILD_SNAPSHOT", self._build_snapshot)
        builder.add_conditional_edges(
            START,
            self._route_entry,
            {
                "route_initial": "INITIAL_PERCEPTION",
                "route_sync": "SYNC_NET_STATE"
            }
        )
        builder.add_edge("INITIAL_PERCEPTION", "LINK_RESOURCE_ASSESSMENT")
        builder.add_edge("SYNC_NET_STATE", "LINK_RESOURCE_ASSESSMENT")
        builder.add_edge("LINK_RESOURCE_ASSESSMENT", "BUILD_SNAPSHOT")
        builder.add_edge("BUILD_SNAPSHOT", END)
        return builder.compile()

    @staticmethod
    def _route_entry(state: PerceptionGraphState):
        if state.get("initial_acquired", False):
            return "route_sync"
        return "route_initial"

    async def perception_initialize(self):
        return await self._run_perception(initialize=True)

    async def perception_sync_net_state(self, *, background=False):
        return await self._run_perception(initialize=False, background=background)

    async def _run_perception(self, *, initialize, background=False):
        try:
            async with self._sync_lock:
                result = await self.graph.ainvoke({
                    "initial_acquired": self._initial_ready if initialize else True,
                    "error": None
                })
                if not background and result.get("snapshot") and not result.get("error"):
                    self._pending_links.clear()
                    self._pending_affected_services.clear()
                return result
        except Exception as error:
            action = "initial perception" if initialize else "sync net state"
            return {
                "snapshot": None,
                "error": f"{action} failed: {error}"
            }
