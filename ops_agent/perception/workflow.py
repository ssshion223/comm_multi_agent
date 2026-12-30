import asyncio
from .impact import Impacts, path_echo
from .network_sensor import NetworkSensor
from .recovery_index import RecoveryIndex
import logging
from .topology_manager import TopologyManager
from .link_budget_analyzer import LinkBudgetAnalyzer
from .state import PerceptionGraphState
from langgraph.graph import START, END, StateGraph
from ..data_class import OpsSnapshot
class PerceptionWorkflow:
    def __init__(self, report_event_queue=None):
        self.network_sensor = NetworkSensor()
        self.topology_manager = TopologyManager()
        self.link_budget_analyzer = LinkBudgetAnalyzer()
        self.report_event_queue = report_event_queue
        self.impacts = Impacts()
        self.recovery = RecoveryIndex()
        self._retry_events = []
        self.network_sensor.known = self.link_budget_analyzer.running_ids
        self._initial_ready = False
        self._sync_lock = asyncio.Lock()
        self.graph = self._build_graph()
    def _initial_perception(self, state: PerceptionGraphState):
        try:
            acquired = self.network_sensor.initial_acquire()
            if acquired is False:
                raise RuntimeError("initial acquisition failed")
            topo, links, details = self.network_sensor.initial_data
            self.topology_manager.load_data(topo, links)
            services = self.link_budget_analyzer.load_services(self.topology_manager.topology, details)
            if self.network_sensor.started_at is not None:
                self.link_budget_analyzer.feedback.started_at = self.network_sensor.started_at
            self.network_sensor.initial_data = None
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

    async def confirm_installed(self, changes, hints=None):
        """Use read-back results even when the pathChanged echo is delayed."""
        async with self._sync_lock:
            analyzer = self.link_budget_analyzer
            with analyzer.services_lock:
                if hints:
                    self.recovery.remember(hints, analyzer.services)
                for sid, entry in changes.items():
                    svc = analyzer.services.get(sid)
                    if (svc and svc.status and list(svc.paths) == entry["before"]
                            and entry["before"] != entry["after"]):
                        svc.paths = list(entry["after"])
                        svc.cooldown, svc.stable_path, svc.qos_meet = True, False, None
                    if (entry.get("switch") and svc and svc.status
                            and list(svc.paths) == entry["after"]):
                        analyzer.feedback.installed(svc, entry)

    def _sync_net_state(self, state: PerceptionGraphState):
        try:
            fresh = self.network_sensor.drain_events()
            known = self.link_budget_analyzer.running_ids()
            report_events = [e for e in fresh if not path_echo(e, known)]
            if report_events:
                self.impacts.capture(report_events, self.topology_manager.topology,
                                     self.link_budget_analyzer.services_snapshot())
                if self.report_event_queue is not None:
                    self.report_event_queue.put(report_events)
            events = self._retry_events + fresh
            # Keep link and node transitions ordered. Merge repeated service
            # notifications into one final-state read per service per batch.
            others, updates = [], {}
            for event in events:
                if event["type"] != "service_state_changed":
                    others.append(event)
                    continue
                payload = event["payload"]
                sid = payload["serviceId"]
                prior = updates.get(sid, {}).get("payload", {})
                changed = bool(payload.get("pathChanged") or prior.get("pathChanged")
                               or (prior and prior["status"] != payload["status"]))
                updates[sid] = {**event, "payload": {**payload, "pathChanged": changed}}
            events = others + list(updates.values())
            self._retry_events = events
            analyzer = self.link_budget_analyzer
            with analyzer.services_lock:
                self.recovery.before(events, self.topology_manager.topology, analyzer.services)
                analyzer.feedback.topology_change(events, self.topology_manager.topology)
            self.topology_manager.topo_event_update(events)
            deferred = []
            updated_service_ids = self.link_budget_analyzer.service_event_update(
                events, self.network_sensor.client, deferred
            )
            if updated_service_ids:
                self.topology_manager.bind_uav_masters(
                    self.link_budget_analyzer.services_snapshot(),
                    service_ids=updated_service_ids,
                )
            with analyzer.services_lock:
                for event, hits in self.recovery.recover(events, self.topology_manager.topology,
                                                         analyzer.services):
                    self.impacts.add_recovery(event, hits)
                    analyzer.feedback.recovered(hits)
            self._retry_events = deferred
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
            seq, impacts = self.impacts.snapshot()
            snapshot = OpsSnapshot(impact_seq=seq, impacts=impacts,
                refresh_pending=bool(self._retry_events),
                startup_remaining=self.link_budget_analyzer.feedback.remaining(),
                link_res=dict(self.link_budget_analyzer.residual_bw),
                network_topo=self.topology_manager.topology,
                clusters_graph=self.topology_manager.cluster_graph,
                services=self._test_services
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
        try:
            async with self._sync_lock:
                return await self.graph.ainvoke({
                    "initial_acquired": self._initial_ready,
                    "error": None
                })
        except Exception as error:
            return {
                "snapshot": None,
                "error": f"initial perception failed: {error}"
            }
    async def perception_sync_net_state(self):
        try:
            async with self._sync_lock:
                return await self.graph.ainvoke({
                    "initial_acquired": True,
                    "error": None
                })
        except Exception as error:
            return {
                "snapshot": None,
                "error": f"sync net state failed: {error}"
            }
