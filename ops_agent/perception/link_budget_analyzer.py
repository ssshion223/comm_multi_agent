import json
import logging
import time
from config.configuration import metrics, qos_failure_samples, qos_replan_cooldown
from pathlib import Path
from threading import RLock, Event, Thread
from copy import deepcopy
from dataclasses import replace

from ..data_class import QoS, Service, NetworkTopology

SERVICE_PATH = Path(__file__).resolve().parent.parent.parent / "json" / "services.json"

# Per-type arithmetic means from yz_module/inputs/sce10_initial.json (500 services).
DEFAULT_REQUIREMENTS = {'data': {'delayMs': 428.81081081081084,
          'jitterMs': 30.956756756756757,
          'bandwidthBps': 984470,
          'ber': 0.0003171891891891892,
          'packetLossRate': 0.05848648648648649},
 'image': {'delayMs': 352.5833333333333,
           'jitterMs': 44.775,
           'bandwidthBps': 2125250,
           'ber': 5.6416666666666665e-05,
           'packetLossRate': 0.031625},
 'voice': {'delayMs': 191.08695652173913,
           'jitterMs': 19.855072463768117,
           'bandwidthBps': 34017,
           'ber': 0.00031695652173913043,
           'packetLossRate': 0.02007246376811594},
 'video': {'delayMs': 261.1904761904762,
           'jitterMs': 31.333333333333332,
           'bandwidthBps': 4571429,
           'ber': 5.1428571428571436e-05,
           'packetLossRate': 0.021230158730158728}}

class LinkBudgetAnalyzer:
    def __init__(self):
        self.services_lock = RLock()
        self._missing_qos = set()
        self._qos_stop = Event()
        self._qos_thread = None
        self._failures = {}
        self._next_repair = {}
        self.on_qos_changed = None
        self.services: dict[str, Service] = {}
        self.residual_bw: dict[str, int] = {}

        self._budget_paths: dict[str, list[str]] = {}
        # Only the perception workflow mutates these entries under its sync lock.
        self.path_retries: dict[str, tuple[float, int]] = {}

    @staticmethod
    def _parallel_defaults(topology: NetworkTopology) -> dict[str, str]:
        """Mirror netsim resolve_hop once, before events mutate link delays."""
        priority = {"fiber": 0, "5g": 1, "microwave": 2, "satcom": 3}
        groups = {}
        for link in topology.links.values():
            pair = tuple(sorted((link.src_node_id, link.dst_node_id)))
            if any(topology.nodes[n].kind != "ground" for n in pair):
                continue
            groups.setdefault(pair, []).append(link)

        replacements = {}
        for group in groups.values():
            if len(group) < 2 or not all(link.up for link in group):
                continue
            def rank(link):
                return link.link_qos.delay_ms, priority.get(link.link_type.lower(), 9)

            group.sort(key=rank)
            if rank(group[0]) != rank(group[1]):
                for link in group[1:]:
                    replacements[link.link_id] = group[0].link_id
        return replacements

    def load_services(self, topology: NetworkTopology | None = None):
        with open(SERVICE_PATH, "r", encoding="utf-8") as f:
            service_data = json.load(f)
        services: dict[str, Service] = {}
        defaults = self._parallel_defaults(topology) if topology else {}
        budget_paths = {}
        for item in service_data.values():
            if item.get("code") != 0:
                raise ValueError(f"Invalid service response: {item.get('code')} {item.get('msg')}")
            item = item["data"]
            requirement = item.get("requirement") or {}
            if not self._complete_qos(requirement):
                self._missing_qos.add(item["serviceId"])
            service_id = item["serviceId"]
            service_path = item["path"]
            paths = [
                segment["id"]
                for segment in service_path["segments"]
                if segment["type"] == "link"
            ] if service_path else []
            if service_id.startswith("BGV"):
                category = "background"
            elif service_id.startswith("TSV"):
                category = "test"
            service = Service(
                service_id=service_id,
                category=category,
                service_type=item["serviceType"],
                src_node_id=item["srcNodeId"],
                dst_node_id=item["dstNodeId"],
                priority=item["priority"],
                status=item["status"] == "running",
                requirement=self._qos_for(item["serviceType"], requirement),
                paths=paths,
                qos_meet=(item.get("actual") or {}).get("qosMeet"),
            )
            services[service.service_id] = service
            # P00000 is the simulator's initial path marker. Keep reported paths intact.
            if (category == "background" and service.status and service_path
                    and service_path.get("pathId") == "P00000"
                    and service_path.get("source", "system") == "system"
                    and any(lid in defaults for lid in paths)):
                budget_paths[service_id] = [defaults.get(lid, lid) for lid in paths]

        with self.services_lock:
            self.services = services
            self._failures.clear()
            self._next_repair.clear()
            self.path_retries.clear()
            self._budget_paths = budget_paths
        logging.info("Initial background paths adjusted for bandwidth accounting: %d", len(budget_paths))
        return self.services

    @staticmethod
    def _qos_for(service_type, requirement):
        defaults = DEFAULT_REQUIREMENTS[service_type]
        values = {key: requirement.get(key) if requirement.get(key) is not None else value
                  for key, value in defaults.items()}
        return QoS(values["delayMs"], values["jitterMs"], int(values["bandwidthBps"]),
                   values["ber"], values["packetLossRate"])

    @staticmethod
    def _complete_qos(requirement):
        return all(requirement.get(key) is not None for key in
                   ("delayMs", "jitterMs", "bandwidthBps", "ber", "packetLossRate"))

    def services_snapshot(self):
        with self.services_lock:
            return deepcopy(self.services)

    def sample_actual_qos(self, client):
        """One bounded, sequential sweep. Never hold the service lock during HTTP."""
        with self.services_lock:
            running = [(sid, tuple(s.paths)) for sid, s in self.services.items()
                       if s.category == "test" and s.status]
        for sid, before in running:
            if self._qos_stop.is_set():
                return False
            actual = None
            current = None
            observed = {}
            limited = False
            try:
                reply = metrics.get("qos_monitor", client, f"/services/{sid}", timeout=2)
                limited = reply.get("code") in (1005, 2001, 2002)
                data = reply.get("data") or {}
                if (reply.get("code") == 0 and data.get("status") == "running"
                        and data.get("serviceId", sid) == sid):
                    current = tuple(seg["id"] for seg in (data.get("path") or {}).get("segments", ())
                                    if seg["type"] == "link")
                    if current == before or (current and all(current)):
                        observed = data.get("actual") or {}
                        actual = observed.get("qosMeet")
            except Exception:
                logging.debug("QoS sample unavailable for %s", sid, exc_info=True)
            with self.services_lock:
                service = self.services.get(sid)
                if not service or not service.status or tuple(service.paths) != before:
                    self._failures.pop(sid, None)
                    continue
                if current and all(current) and current != before:
                    logging.info("QoS monitor refreshed path for %s: %s", sid, current)
                    service.paths = list(current)
                    before = current
                    service.qos_meet = None
                    self._failures.pop(sid, None)
                if isinstance(actual, bool):
                    service.qos_meet = actual
                if actual is False:
                    self._failures[sid] = self._failures.get(sid, 0) + 1
                else:
                    self._failures.pop(sid, None)
                count = self._failures.get(sid, 0)
                priority = service.priority
            metrics.emit("qos", sid=sid, meet=actual if isinstance(actual, bool) else None,
                         consecutive=count, priority=priority, links=before,
                         delay_ms=observed.get("avgDelayMs"), jitter_ms=observed.get("jitterMs"),
                         bandwidth=observed.get("effBwBps"), loss=observed.get("packetLossRate"))
            if limited:
                return False
        return bool(self.qos_targets())

    def qos_targets(self, *, consume=False, snapshot=None):
        with self.services_lock:
            now = time.monotonic()
            targets = [sid for sid, count in self._failures.items()
                       if count >= qos_failure_samples and now >= self._next_repair.get(sid, 0)
                       and self.services[sid].status and self.services[sid].qos_meet is False
                       and (snapshot is None or (sid in snapshot and snapshot[sid].status
                            and snapshot[sid].paths == self.services[sid].paths
                            and snapshot[sid].qos_meet is False))]
            if consume:
                for sid in targets:
                    self._next_repair[sid] = now + qos_replan_cooldown
                    self._failures.pop(sid)
            return sorted(targets)

    def start_qos_retry(self, client):
        with self.services_lock:
            self._start_qos_retry_locked(client)

    def _start_qos_retry_locked(self, client):
        if not self._missing_qos or self._qos_stop.is_set():
            return
        if self._qos_thread and self._qos_thread.is_alive():
            return
        def retry():
            while not self._qos_stop.is_set():
                with self.services_lock:
                    pending = sorted(self._missing_qos, key=lambda sid: not sid.startswith("TSV"))
                    if not pending:
                        self._qos_thread = None
                        return
                changed = False
                for service_id in pending:
                    if self._qos_stop.is_set():
                        return
                    try:
                        response = metrics.get("qos_requirement", client, path=f"/services/{service_id}")
                        requirement = (response.get("data") or {}).get("requirement") or {}
                        if response.get("code") != 0 or not self._complete_qos(requirement):
                            continue
                        qos = QoS(requirement["delayMs"], requirement["jitterMs"],
                                  int(requirement["bandwidthBps"]), requirement["ber"],
                                  requirement["packetLossRate"])
                        with self.services_lock:
                            service = self.services.get(service_id)
                            if service is not None:
                                if service.status and service.requirement != qos:
                                    changed = True
                                service.requirement = qos
                                self._missing_qos.discard(service_id)
                    except Exception:
                        logging.warning("QoS retry failed for %s", service_id, exc_info=True)
                if changed and self.on_qos_changed:
                    self.on_qos_changed()
                self._qos_stop.wait(1)
        self._qos_thread = Thread(target=retry, name="service_qos_retry", daemon=True)
        self._qos_thread.start()

    def defer_background_path(self, sid, error):
        _, previous = self.path_retries.get(sid, (0, 0))
        delay = min(30, max(1, previous * 2))
        self.path_retries[sid] = (time.monotonic() + delay, delay)
        metrics.emit("background_retry", sid=sid, delay_s=delay, error=type(error).__name__)
        logging.warning("Background path refresh failed for %s (%s); retry in %ds",
                        sid, type(error).__name__, delay)

    def apply_background_path(self, sid, reply, topology, client):
        """Validate the entire update before replacing the last known allocation."""
        if reply.get("code") != 0:
            raise ValueError(f"service query code {reply.get('code')}")
        data = reply["data"]
        if data.get("serviceId", sid) != sid or data.get("status", "running") != "running":
            raise ValueError("Unexpected service or status")
        links = [s["id"] for s in data["path"]["segments"] if s["type"] == "link"]
        if not links:
            raise ValueError("Background path is empty")
        requirement = data.get("requirement") or {}
        with self.services_lock:
            current = self.services.get(sid)
            is_new = current is None
            if is_new:
                current = Service(sid, "background", data["serviceType"], data["srcNodeId"],
                                  data["dstNodeId"], data["priority"], True,
                                  self._qos_for(data["serviceType"], requirement), [])
            updated = replace(current, paths=links, status=True,
                              qos_meet=(data.get("actual") or {}).get("qosMeet"))
            if topology is not None:
                self._service_directed_hops(updated, topology)
            previous = self._budget_paths.get(sid, current.paths)
            retried = sid in self.path_retries
            self.services[sid] = updated
            if is_new and not self._complete_qos(requirement):
                self._missing_qos.add(sid)
                self._start_qos_retry_locked(client)
            self._budget_paths.pop(sid, None)
            self.path_retries.pop(sid, None)
        metrics.emit("background_update", sid=sid, old=previous, new=links,
                     bandwidth=updated.requirement.bandwidth_bps, retried=retried)

    def service_event_update(self, event_list: list[dict], client, topology=None):
        updated_service_ids: list[str] = []
        for event in event_list:
            event_type = event["type"]
            if event_type != "service_state_changed":
                continue
            service_id = event["payload"]["serviceId"]
            status = event["payload"]["status"]
            is_running = status == "running"

            current = self.services.get(service_id)
            if (current.category == "background" if current else service_id.startswith("BGV")):
                if current:
                    with self.services_lock:
                        current.status = is_running
                if not is_running:
                    self.path_retries.pop(service_id, None)
                elif current is None or event["payload"]["pathChanged"]:
                    try:
                        reply = metrics.get("background_change", client, path=f"/services/{service_id}", timeout=2)
                        self.apply_background_path(service_id, reply, topology, client)
                        updated_service_ids.append(service_id)
                    except Exception as error:
                        self.defer_background_path(service_id, error)
                continue

            if service_id in self.services:
                with self.services_lock:
                    service = self.services[service_id]
                    service.status = is_running
                    if not is_running or event["payload"]["pathChanged"]:
                        self._failures.pop(service_id, None)
                if event["payload"]["pathChanged"] is True:
                    try:
                        service_res = client.get_json(path=f"/services/{service_id}", timeout=2)
                        if service_res.get("code", 0) != 0:
                            raise ValueError(service_res.get("code"))
                        service_path = service_res["data"]["path"] or {}
                        paths = [s["id"] for s in service_path.get("segments", [])
                                 if s["type"] == "link"]
                    except Exception as error:
                        logging.warning("Path refresh failed for %s, retry on QoS sweep: %s",
                                        service_id, error)
                        continue
                    with self.services_lock:
                        self.services[service_id].paths = paths
                        self._failures.pop(service_id, None)
                        self.services[service_id].qos_meet = (service_res["data"].get("actual") or {}).get("qosMeet")
                        self._budget_paths.pop(service_id, None)
                    updated_service_ids.append(service_id)
            else:
                if is_running:
                    service_res = client.get_json(
                        path=f"/services/{service_id}"
                    )
                    service_data = service_res["data"]
                    requirement = service_data.get("requirement") or {}
                    service_path = service_data["path"]
                    paths = [
                        segment["id"]
                        for segment in service_path["segments"]
                        if segment["type"] == "link"
                    ]

                    service = Service(
                        service_id=service_id,
                        category="test",
                        service_type=service_data["serviceType"],
                        src_node_id=service_data["srcNodeId"],
                        dst_node_id=service_data["dstNodeId"],
                        priority=service_data["priority"],
                        status=is_running,
                        requirement=self._qos_for(service_data["serviceType"], requirement),
                        paths=paths,
                        qos_meet=(service_data.get("actual") or {}).get("qosMeet"),
                    )
                    with self.services_lock:
                        self.services[service_id] = service
                        if not self._complete_qos(requirement):
                            self._missing_qos.add(service_id)
                    self.start_qos_retry(client)
                    updated_service_ids.append(service_id)
        return updated_service_ids

    @staticmethod
    def _service_directed_hops(
        service: Service,
        topology: NetworkTopology,
    ) -> list[str]:
        current_node_id = service.src_node_id
        directed_hops: list[str] = []

        for link_id in service.paths:
            link = topology.links.get(link_id)
            if link is None:
                raise ValueError(
                    f"Unknown link {link_id} in service {service.service_id}"
                )

            if current_node_id == link.src_node_id:
                directed_link_id = f"pos-{link_id}"
                next_node_id = link.dst_node_id
            elif current_node_id == link.dst_node_id:
                directed_link_id = f"neg-{link_id}"
                next_node_id = link.src_node_id
            else:
                raise ValueError(
                    f"Discontinuous path in service {service.service_id} "
                    f"at link {link_id}"
                )

            directed_hops.append(directed_link_id)
            current_node_id = next_node_id

        if current_node_id != service.dst_node_id:
            raise ValueError(
                f"Path endpoint mismatch for service {service.service_id}: "
                f"expected {service.dst_node_id}, got {current_node_id}"
            )

        return directed_hops

    def link_budget_compute(self, topology: NetworkTopology):
        residual_bw: dict[str, int] = {}

        for link_id, link in topology.links.items():
            capacity = link.link_qos.bandwidth_bps if link.up else 0
            residual_bw[f"pos-{link_id}"] = capacity
            residual_bw[f"neg-{link_id}"] = capacity

        with self.services_lock:
            services = self.services_snapshot()
            for sid, path in self._budget_paths.items():
                services[sid].paths = path

        for service in services.values():
            if not service.status:
                continue
            if service.category != "background":
                continue

            for edge in self._service_directed_hops(service, topology):
                residual_bw[edge] -= service.requirement.bandwidth_bps

        self.residual_bw = residual_bw
        # Use the same QoS snapshot for resource accounting and test routing.
        return {sid: svc for sid, svc in services.items() if svc.category == "test"}

    # def compute_affected_services(
    #         self,
    #         topology: NetworkTopology,
    #         ) -> dict[str, Service]:
    #     self.affected_services = {}

    #     for service in self.services_snapshot().values():
    #         if service.category != "test":
    #             continue

    #         requirement = service.requirement

    #         for link_id in service.paths:
    #             link = topology.links.get(link_id)

    #             if link is None or not link.up:
    #                 self.affected_services[service.service_id] = service
    #                 break

    #             params = link.link_qos
    #             if (
    #                     params.delay_ms > requirement.delay_ms
    #                     or params.jitter_ms > requirement.jitter_ms
    #                     or params.bandwidth_bps
    #                     < requirement.bandwidth_bps
    #                     or params.ber > requirement.ber
    #                     or params.packet_loss_rate
    #                     > requirement.packet_loss_rate
    #                     ):
    #                 self.affected_services[service.service_id] = service
    #                 break

    #     return self.affected_services
