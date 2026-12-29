import json
import logging
from pathlib import Path
from threading import RLock, Event, Thread
from copy import copy, deepcopy

from ..data_class import QoS, Service, NetworkTopology
from ..background_prediction import BackgroundForecast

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
        self.on_qos_changed = None
        self.budget_changed = False
        self.services: dict[str, Service] = {}
        self.residual_bw: dict[str, int] = {}

        self._budget_paths: dict[str, list[str]] = {}
        self.forecast = BackgroundForecast()
        self._forecast_events = []
        self._confirmed = set()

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
            self._budget_paths = budget_paths
            self.forecast = BackgroundForecast()
            self._forecast_events.clear()
            self._confirmed.clear()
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
                        response = client.get_json(path=f"/services/{service_id}")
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
                                    if self.forecast.reasons.get(service_id) in ('qos', 'keep_live', 'disconnected', 'best_effort'):
                                        self.forecast.dirty.add(service_id)
                                service.requirement = qos
                                self._missing_qos.discard(service_id)
                    except Exception:
                        logging.warning("QoS retry failed for %s", service_id, exc_info=True)
                if changed and self.on_qos_changed:
                    self.on_qos_changed()
                self._qos_stop.wait(1)
        self._qos_thread = Thread(target=retry, name="service_qos_retry", daemon=True)
        self._qos_thread.start()

    def service_event_update(self, event_list: list[dict], client, *, notify_path_only=True):
        updated_service_ids: list[str] = []
        changed_budget = False
        with self.services_lock:
            self._forecast_events.extend(event_list)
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
                    if service.category == 'background' and service.status != is_running:
                        changed_budget = True
                    service.status = is_running
                if event["payload"].get("pathChanged") is True:
                    try:
                        service_res = client.get_json(path=f"/services/{service_id}")
                        service_path = service_res["data"]["path"] or {}
                    except Exception:
                        if service.category != 'background':
                            raise
                        logging.warning("No path confirmation for %s, retaining local estimate",
                                        service_id, exc_info=True)
                        continue
                    paths = [
                        segment["id"]
                        for segment in service_path.get("segments", [])
                        if segment["type"] == "link"
                    ]
                    with self.services_lock:
                        if service.category == 'background' and is_running:
                            old = self._budget_paths.get(service_id, service.paths)
                            expected = self.forecast.paths.get(service_id, tuple(old))
                            if tuple(paths) != expected:
                                changed_budget = True
                            logging.info("BGV reconciliation %s predicted=%s reported=%s",
                                         service_id, expected, paths)
                        self.services[service_id].paths = paths
                        self._budget_paths.pop(service_id, None)
                        self._confirmed.add(service_id)
                    updated_service_ids.append(service_id)
            else:
                if is_running:
                    service_res = client.get_json(
                        path=f"/services/{service_id}"
                    )
                    service_data = service_res["data"]
                    requirement = service_data.get("requirement") or {}
                    service_path = service_data["path"] or {}
                    paths = [
                        segment["id"]
                        for segment in service_path.get("segments", [])
                        if segment["type"] == "link"
                    ]

                    if service_id.startswith("BGV"):
                        category = "background"
                        changed_budget = True
                    elif service_id.startswith("TSV"):
                        category = "test"

                    service = Service(
                        service_id=service_id,
                        category=category,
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
                        self._confirmed.add(service_id)
                        if not self._complete_qos(requirement):
                            self._missing_qos.add(service_id)
                    self.start_qos_retry(client)
                    updated_service_ids.append(service_id)
        # A path-only batch normally updates OPS silently. Notify the original
        # scheduler when an actual BGV route invalidates the budget given to TSV.
        self.budget_changed = changed_budget
        if notify_path_only and changed_budget and self.on_qos_changed and all(
                e["type"] == "service_state_changed" and e["payload"].get("pathChanged")
                for e in event_list):
            self.on_qos_changed()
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

    def link_budget_compute(self, topology: NetworkTopology, *, intermediate=False):
        residual_bw: dict[str, int] = {}

        for link_id, link in topology.links.items():
            capacity = link.link_qos.bandwidth_bps if link.up else 0
            residual_bw[f"pos-{link_id}"] = capacity
            residual_bw[f"neg-{link_id}"] = capacity

        with self.services_lock:
            # 中间时刻只在锁内读业务，避免每个微秒级事件都深拷贝全部业务。
            services = self.services.copy() if intermediate else self.services_snapshot()
            for sid, path in self._budget_paths.items():
                if intermediate:
                    services[sid] = copy(services[sid])
                services[sid].paths = path
            self.forecast.observe(self._forecast_events, topology, services,
                                  self._budget_paths, self._confirmed)
            self._forecast_events.clear()
            self._confirmed.clear()
            pending = len(self.forecast.dirty)
            limit_hits = self.forecast.reserve(services, topology, residual_bw)
        if pending or limit_hits:
            logging.info("BGV forecasts refreshed=%d tracked=%d search_limit_hits=%d",
                         pending, len(self.forecast.paths), limit_hits)

        self.residual_bw = residual_bw
        if intermediate:
            return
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
