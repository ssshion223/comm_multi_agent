import json
import logging
from pathlib import Path
from threading import RLock, Event, Thread, current_thread
from copy import deepcopy

from http_utility.sim_client import (
    SERVICE_BACKGROUND_RETRY_TIMEOUT,
    SERVICE_DETAIL_TIMEOUT,
)
from http_utility.service_cache_gate import ServiceCacheRefreshing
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
        self._missing_services = set()
        self._known_requirements = set()
        self._pending_changed_services = set()
        self._qos_stop = Event()
        self._qos_thread = None
        self.on_qos_changed = None
        self.services: dict[str, Service] = {}
        self.residual_bw: dict[str, int] = {}

        self._budget_paths: dict[str, list[str]] = {}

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
        missing_qos: set[str] = set()
        known_requirements: set[str] = set()
        defaults = self._parallel_defaults(topology) if topology else {}
        budget_paths = {}
        for item in service_data.values():
            if item.get("code") != 0:
                raise ValueError(f"Invalid service response: {item.get('code')} {item.get('msg')}")
            detail = item["data"]
            requirement = detail.get("requirement") or {}
            service_id = detail["serviceId"]
            if self._complete_qos(requirement):
                known_requirements.add(service_id)
            else:
                missing_qos.add(service_id)
            service_path = detail.get("path")
            paths = self._paths_from_detail(detail)
            service = self._service_from_detail(detail)
            services[service.service_id] = service
            # P00000 is the simulator's initial path marker. Keep reported paths intact.
            if (service.category == "background" and service.status and service_path
                    and service_path.get("pathId") == "P00000"
                    and service_path.get("source", "system") == "system"
                    and any(lid in defaults for lid in paths)):
                budget_paths[service_id] = [defaults.get(lid, lid) for lid in paths]

        with self.services_lock:
            self.services = services
            self._missing_qos = missing_qos
            self._missing_services = set()
            self._known_requirements = known_requirements
            self._pending_changed_services = set()
            self._budget_paths = budget_paths
        logging.info("Initial background paths adjusted for bandwidth accounting: %d", len(budget_paths))
        return self.services

    @staticmethod
    def _paths_from_detail(detail) -> list[str]:
        service_path = detail.get("path") or {}
        return [
            segment["id"]
            for segment in (service_path.get("segments") or [])
            if segment.get("type") == "link"
        ]

    def _service_from_detail(self, detail) -> Service:
        service_id = detail["serviceId"]
        requirement = detail.get("requirement") or {}
        if service_id.startswith("BGV"):
            category = "background"
        else:
            category = "test"
        return Service(
            service_id=service_id,
            category=category,
            service_type=detail["serviceType"],
            src_node_id=detail["srcNodeId"],
            dst_node_id=detail["dstNodeId"],
            priority=detail["priority"],
            status=detail.get("status") == "running",
            requirement=self._qos_for(detail["serviceType"], requirement),
            paths=self._paths_from_detail(detail),
            qos_meet=(detail.get("actual") or {}).get("qosMeet"),
        )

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

    def mark_missing_services(self, service_ids):
        with self.services_lock:
            self._missing_services.update(
                service_id for service_id in service_ids if service_id
            )

    def pop_changed_services(self) -> set[str]:
        with self.services_lock:
            changed = set(self._pending_changed_services)
            self._pending_changed_services.clear()
            return changed

    @staticmethod
    def _get_service_detail(
            client,
            service_id,
            *,
            warn=False,
            timeout=SERVICE_DETAIL_TIMEOUT,
    ):
        try:
            getter = getattr(client, "get_service_detail", None)
            if getter is None:
                response = client.get_json(
                    path=f"/services/{service_id}",
                    timeout=timeout,
                )
            else:
                response = getter(
                    service_id,
                    timeout=timeout,
                    wait=False,
                )
        except ServiceCacheRefreshing:
            return None
        except Exception as error:
            log = logging.warning if warn else logging.debug
            log("Service detail unavailable for %s: %s", service_id, error)
            return None
        if response.get("code") != 0:
            return None
        detail = response.get("data")
        if not isinstance(detail, dict) or detail.get("serviceId") != service_id:
            return None
        return detail

    def _apply_service_detail_locked(self, service_id, detail) -> bool:
        """Apply one complete detail response; caller holds services_lock."""
        requirement = detail.get("requirement") or {}
        complete = self._complete_qos(requirement)
        service = self.services.get(service_id)
        if service is None:
            service = self._service_from_detail(detail)
            self.services[service_id] = service
            self._missing_services.discard(service_id)
            if complete:
                self._missing_qos.discard(service_id)
                self._known_requirements.add(service_id)
            else:
                self._missing_qos.add(service_id)
            self._pending_changed_services.add(service_id)
            return True

        changed = False
        paths = self._paths_from_detail(detail)
        if detail.get("path") and service.paths != paths:
            service.paths = paths
            self._budget_paths.pop(service_id, None)
            changed = True
        actual = detail.get("actual") or {}
        if actual:
            service.qos_meet = actual.get("qosMeet")
        if complete:
            qos = self._qos_for(detail["serviceType"], requirement)
            if service.requirement != qos:
                if service.status:
                    changed = True
                service.requirement = qos
            self._missing_qos.discard(service_id)
            self._known_requirements.add(service_id)
        else:
            if service_id not in self._known_requirements:
                self._missing_qos.add(service_id)
        self._missing_services.discard(service_id)
        if changed:
            self._pending_changed_services.add(service_id)
        return changed

    def start_qos_retry(self, client):
        with self.services_lock:
            self._start_qos_retry_locked(client)

    def stop_qos_retry(self):
        self._qos_stop.set()
        thread = self._qos_thread
        if thread is not None and thread is not current_thread():
            thread.join(timeout=2.0)

    def _start_qos_retry_locked(self, client):
        if not (self._missing_qos or self._missing_services) or self._qos_stop.is_set():
            return
        if self._qos_thread and self._qos_thread.is_alive():
            return

        def retry():
            while not self._qos_stop.is_set():
                with self.services_lock:
                    pending = sorted(
                        self._missing_qos | self._missing_services,
                        key=lambda sid: not sid.startswith("TSV"),
                    )
                    if not pending:
                        self._qos_thread = None
                        return
                wait_ready = None
                if not getattr(client, "uses_operation_scheduler", False):
                    wait_ready = getattr(
                        client,
                        "wait_service_cache_ready",
                        None,
                    )
                if wait_ready is not None and not wait_ready(0.25):
                    continue
                changed = False
                for service_id in pending:
                    if self._qos_stop.is_set():
                        return
                    timeout = (
                        SERVICE_DETAIL_TIMEOUT
                        if service_id.startswith("TSV")
                        else SERVICE_BACKGROUND_RETRY_TIMEOUT
                    )
                    detail = self._get_service_detail(
                        client,
                        service_id,
                        timeout=timeout,
                    )
                    if detail is None:
                        continue
                    with self.services_lock:
                        changed = self._apply_service_detail_locked(
                            service_id,
                            detail,
                        ) or changed
                    if wait_ready is not None and not wait_ready(0):
                        break
                if changed and self.on_qos_changed:
                    self.on_qos_changed()
                with self.services_lock:
                    has_test = any(
                        sid.startswith("TSV")
                        for sid in self._missing_qos | self._missing_services
                    )
                self._qos_stop.wait(0.5 if has_test else 1.0)

        self._qos_thread = Thread(target=retry, name="service_qos_retry", daemon=True)
        self._qos_thread.start()

    def service_event_update(self, event_list: list[dict], client):
        updated_service_ids: list[str] = []
        for event in event_list:
            event_type = event["type"]
            if event_type != "service_state_changed":
                continue
            service_id = event["payload"]["serviceId"]
            status = event["payload"]["status"]
            is_running = status == "running"

            if service_id in self.services:
                with self.services_lock:
                    service = self.services[service_id]
                    service.status = is_running
                if event["payload"]["pathChanged"] is True:
                    detail = self._get_service_detail(
                        client,
                        service_id,
                        warn=True,
                    )
                    if detail is None:
                        with self.services_lock:
                            self._missing_services.add(service_id)
                        continue
                    with self.services_lock:
                        self._apply_service_detail_locked(service_id, detail)
                    updated_service_ids.append(service_id)
            else:
                if is_running:
                    detail = self._get_service_detail(
                        client,
                        service_id,
                        warn=True,
                    )
                    if detail is None:
                        with self.services_lock:
                            self._missing_services.add(service_id)
                        continue
                    with self.services_lock:
                        self._apply_service_detail_locked(service_id, detail)
                    updated_service_ids.append(service_id)
        self.start_qos_retry(client)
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
