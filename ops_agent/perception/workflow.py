import asyncio
from dataclasses import replace
from .network_sensor import NetworkSensor
import logging
import time
from config.configuration import metrics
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
        self._initial_ready = False
        self._sync_lock = asyncio.Lock()
        self._path_retry_task = None
        self._retry_wake = asyncio.Event()
        # A background sync can drain a link event before the planning sync.
        self._pending_links: set[str] = set()
        self._pending_services: set[str] = set()
        self._event_services = {}
        self.graph = self._build_graph()
    def _initial_perception(self, state: PerceptionGraphState):
        try:
            acquired = self.network_sensor.initial_acquire()
            if acquired is False:
                raise RuntimeError("initial acquisition failed")
            self.topology_manager.load()
            services = self.link_budget_analyzer.load_services(self.topology_manager.topology)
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

    def _sync_net_state(self, state: PerceptionGraphState):
        try:
            events = self.network_sensor.drain_events()
            changed_links = {
                event["payload"]["linkId"] for event in events
                if event["type"] == "link_state_changed"
            }
            offline = {e["payload"]["nodeId"] for e in events
                       if e["type"] == "node_state_changed" and e["payload"]["state"] != "online"}
            if offline:
                changed_links.update(lid for lid, link in self.topology_manager.topology.links.items()
                                     if link.src_node_id in offline or link.dst_node_id in offline)
            self._pending_links.update(changed_links)
            # Capture membership before service_event_update replaces the old paths.
            before = {}
            if changed_links or offline:
                before = self.link_budget_analyzer.services_snapshot()
                for sid, service in before.items():
                    if service.category == "test" and service.status and (
                            service.src_node_id in offline or service.dst_node_id in offline
                            or not changed_links.isdisjoint(service.paths)):
                        self._pending_services.add(sid)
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
            if metrics.run_id:
                for event in report_events:
                    if not event.get("eventId"):
                        continue
                    data = event["payload"]
                    links = {data["linkId"]} if data.get("linkId") else set()
                    node = data.get("nodeId")
                    if node in offline:
                        links.update(lid for lid, link in self.topology_manager.topology.links.items()
                                     if node in (link.src_node_id, link.dst_node_id))
                    ids = [sid for sid, svc in before.items() if svc.status and svc.category == "test"
                           and (not links.isdisjoint(svc.paths) or
                                (node in offline and node in (svc.src_node_id, svc.dst_node_id)))]
                    if data.get("serviceId", "").startswith("TSV"):
                        ids.append(data["serviceId"])
                    self._event_services[event["eventId"]] = sorted(set(ids))
            self.topology_manager.topo_event_update(events)
            updated_service_ids = self.link_budget_analyzer.service_event_update(
                events,
                self.network_sensor.client,
                self.topology_manager.topology,
            )
            if updated_service_ids:
                self.topology_manager.bind_uav_masters(
                    self.link_budget_analyzer.services_snapshot(),
                    service_ids=updated_service_ids,
                )
            return {"sync_net_state": True, "error": None}
        except Exception:
            raise RuntimeError("sync net state failed")

    async def stop_path_retries(self):
        if self._path_retry_task:
            self._path_retry_task.cancel()
            await asyncio.gather(self._path_retry_task, return_exceptions=True)

    async def _retry_background_paths(self):
        analyzer = self.link_budget_analyzer
        client = self.network_sensor.client
        while not analyzer._qos_stop.is_set():
            async with self._sync_lock:
                if not analyzer.path_retries:
                    return
                sid, ticket = min(analyzer.path_retries.items(), key=lambda item: item[1][0])
                self._retry_wake.clear()
            delay = ticket[0] - time.monotonic()
            if delay > 0:
                try:
                    await asyncio.wait_for(self._retry_wake.wait(), delay)
                    continue
                except asyncio.TimeoutError:
                    pass
            # Network I/O must not block event perception or snapshot creation.
            try:
                reply = await asyncio.to_thread(metrics.get, "background_retry", client,
                                                path=f"/services/{sid}", timeout=2)
            except Exception as error:
                async with self._sync_lock:
                    if analyzer.path_retries.get(sid) is ticket:
                        analyzer.defer_background_path(sid, error)
                continue
            async with self._sync_lock:
                # A newer event, stop or scenario reset invalidates this response.
                if analyzer.path_retries.get(sid) is not ticket:
                    continue
                try:
                    analyzer.apply_background_path(sid, reply, self.topology_manager.topology, client)
                    self.topology_manager.bind_uav_masters(analyzer.services_snapshot(), service_ids=[sid])
                    self._link_resource_assessment({})
                    logging.info("Background path and bandwidth refreshed for %s", sid)
                except Exception as error:
                    analyzer.defer_background_path(sid, error)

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
                affected_service_ids=sorted(self._pending_services),
                metrics_run=metrics.run_id,
                metrics_events=dict(self._event_services),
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
                try:
                    result = await self.graph.ainvoke({
                        "initial_acquired": self._initial_ready if initialize else True,
                        "error": None
                    })
                finally:
                    self._retry_wake.set()
                    if self.link_budget_analyzer.path_retries and (
                            self._path_retry_task is None or self._path_retry_task.done()):
                        self._path_retry_task = asyncio.create_task(self._retry_background_paths())
                if not background and result.get("snapshot") and not result.get("error"):
                    if not initialize:
                        targets = self.link_budget_analyzer.qos_targets(
                            consume=True, snapshot=result["snapshot"].services)
                        result["snapshot"] = replace(result["snapshot"], qos_repair_ids=targets)
                    self._pending_links.clear()
                    self._pending_services.clear()
                    self._event_services.clear()
                return result
        except Exception as error:
            action = "initial perception" if initialize else "sync net state"
            return {
                "snapshot": None,
                "error": f"{action} failed: {error}"
            }
