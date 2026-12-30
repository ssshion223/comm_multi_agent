"""Standalone routing data contracts."""
from dataclasses import dataclass, field, replace
from math import fsum
from typing import Mapping, TypedDict

@dataclass
class QoS:
    delay_ms: float
    jitter_ms: float
    bandwidth_bps: float
    ber: float
    packet_loss_rate: float

@dataclass
class Node:
    node_id: str
    kind: str
    online: bool
    master_link_id: str | None = None

@dataclass
class Link:
    link_id: str
    link_type: str
    src_node_id: str
    dst_node_id: str
    up: bool
    link_qos: QoS

@dataclass
class NetworkTopology:
    nodes: dict[str, Node]
    links: dict[str, Link]
    adjacency: dict[str, dict[str, set[str]]]

    def directed_key(self, link_id: str, src: str, dst: str) -> str:
        link = self.links[link_id]
        if (src, dst) == (link.src_node_id, link.dst_node_id):
            return f"pos-{link_id}"
        if (src, dst) == (link.dst_node_id, link.src_node_id):
            return f"neg-{link_id}"
        raise ValueError(f"Link {link_id} does not connect {src} to {dst}")

    def directed_qos(self, link_id: str, src: str, dst: str,
                     link_res: Mapping[str, float]) -> QoS:
        key = self.directed_key(link_id, src, dst)
        link = self.links[link_id]
        capacity = link_res[key]
        return replace(link.link_qos, bandwidth_bps=max(0, capacity) if link.up else 0)

    def path_resources(self, path: "CandidatePath") -> tuple[str, ...]:
        return tuple(self.directed_key(lid, src, dst)
                     for src, dst, lid in zip(path.node_ids, path.node_ids[1:], path.link_ids))

@dataclass
class Cluster:
    Cluster_id: str
    gateway_node: str
    gnd_ids: set[str] | None = None
    gnd_adjacency: dict[str, dict[str, set[str]]] | None = None
    uav_adjacency: dict[str, dict[str, set[str]]] | None = None

@dataclass
class ClusterGraph:
    clusters: dict[str, Cluster]
    cluster_adjacency: dict[str, dict[str, set[str]]]
    uav2clusters: dict[str, set[str]]

@dataclass
class Service:
    service_id: str
    category: str
    service_type: str
    src_node_id: str
    dst_node_id: str
    priority: int
    status: bool
    requirement: QoS
    paths: list[str]
    qos_meet: bool | None = None

class RoutingInput(TypedDict):
    # pos-{link_id}: src -> dst; neg-{link_id}: dst -> src, in bit/s.
    link_res: Mapping[str, float]
    network_topo: NetworkTopology
    clusters_graph: ClusterGraph
    services: Mapping[str, Service]

@dataclass
class ServiceResult:
    service_id: str
    paths: list[str]



@dataclass(frozen=True)
class CandidatePath:
    node_ids: tuple[str, ...]
    link_ids: tuple[str, ...]
    qos: QoS
    score: float
    resource_cost: float  # requested bandwidth * hops, in bit/s-link
    resource_ids: tuple[str, ...]


class CongestionCost:
    """Directional cost above 80% utilization, relative to background traffic."""

    def __init__(self, topology, residual):
        self.residual = residual
        self.capacity = {rid: topology.links[rid[4:]].link_qos.bandwidth_bps
                         for rid in residual if rid[4:] in topology.links}
        self.cache = {}

    @staticmethod
    def _penalty(ratio):
        if ratio <= 0.8:
            return 0.0
        return ratio * ratio / (1.0 - ratio + 0.001) - 0.64 / 0.201

    def cost(self, rid, load):
        if not load:
            return 0.0
        key = (rid, load)
        if key not in self.cache:
            available = self.residual[rid]
            total = self.capacity.get(rid, 0)
            if total <= 0 or load > available:
                return float("inf")
            self.cache[key] = (self._penalty(1 - (available - load) / total)
                               - self._penalty(1 - available / total))
        return self.cache[key]

    def increment(self, path, demand, loads):
        return fsum(self.cost(rid, loads.get(rid, 0) + demand)
                    - self.cost(rid, loads.get(rid, 0)) for rid in path.resource_ids)


@dataclass
class CandidateResult:
    service: Service
    paths: list[CandidatePath]


@dataclass
class PlanningResult:
    accepted: dict[str, CandidatePath] = field(default_factory=dict)
    rejected: dict[str, str] = field(default_factory=dict)
    # Directional resource keys, matching RoutingInput.link_res.
    link_load_bps: dict[str, float] = field(default_factory=dict)
    solver_info: dict = field(default_factory=dict)
    def to_service_results(self, fallback: 'FallbackPlanningResult | None' = None) -> list[ServiceResult]:
        routes = dict(self.accepted)
        if fallback is not None:
            if routes.keys() & fallback.routes.keys():
                raise ValueError('Protected and fallback routes overlap')
            routes.update(fallback.routes)
        return [ServiceResult(service_id=sid, paths=list(path.link_ids))
                for sid, path in routes.items()]


@dataclass
class ResourceConflict:
    resource_id: str
    residual_bps: float
    protected_load_bps: float
    fallback_load_bps: float
    overload_bps: float
    protected_service_ids: tuple[str, ...]
    fallback_service_ids: tuple[str, ...]


@dataclass
class FallbackPlanningResult:
    routes: dict[str, CandidatePath] = field(default_factory=dict)
    link_load_bps: dict[str, float] = field(default_factory=dict)
    conflicts: list[ResourceConflict] = field(default_factory=list)
    protection_feasible: bool = True
    solver_info: dict = field(default_factory=dict)


class RoutingState(RoutingInput, total=False):
    """HTTP boundary supplies typed objects; nodes return replacement field updates."""
    candidates: list[CandidateResult]
    planning_result: PlanningResult
    fallback_result: FallbackPlanningResult
    all_routes: dict[str, CandidatePath]
    fallback_options: dict[str, int]

    service_paths_snapshot: dict[str, list[str]]
    event_replan: bool
    plan_sequence: int
    affected_link_list: list[str]
    affected_service_ids: list[str]
    qos_repair_ids: list[str]
    qos_only: bool
    modified_service_ids: list[str]
    submission_stop_code: int | None
    installation_unconfirmed: bool
    pending_installation: dict | None
    submission_receipts: dict[str, dict]
    submission_request_ids: dict[str, str]


def stable_paths(state: RoutingState) -> dict[str, tuple[str, ...]]:
    """Prefer unchanged paths only when they remain eligible in the current search."""
    if not state.get("event_replan"):
        return {}
    affected = set(state.get("affected_link_list", ()))
    affected_services = set(state.get("affected_service_ids", ()))
    repairs = set(state.get("qos_repair_ids", ()))
    snapshot = state.get("service_paths_snapshot", {})
    result = {}
    for sid, service in state["services"].items():
        links = snapshot.get(sid, service.paths)
        if (sid not in affected_services and sid not in repairs and service.status
                and (service.qos_meet is not False or state.get("qos_only"))
                and links and affected.isdisjoint(links)):
            result[sid] = tuple(links)
    return result
