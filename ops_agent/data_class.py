from dataclasses import dataclass
from typing import Literal, TypedDict

@dataclass
class Node:
    node_id: str
    kind: Literal["uav", "ground"]
    master_link_id: str | None
    online: bool

@dataclass
class QoS:
    delay_ms: float
    jitter_ms: float
    bandwidth_bps: int
    ber: float
    packet_loss_rate: float
@dataclass
class Link:
    link_id: str
    link_type: Literal["fiber", "satcom", "vhf", "uhf", "microwave", "5g"]
    src_node_id: str
    dst_node_id: str
    up: bool
    link_qos: QoS

@dataclass
class NetworkTopology:
    nodes: dict[str, Node]
    links: dict[str, Link]
    adjacency: dict[str, dict[str, set[str]]]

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
class ServiceResult:
    service_id: str
    paths: list[str]

@dataclass
class Service:
    service_id: str
    category: Literal["background", "test"]
    service_type: Literal["data", "image", "video", "voice"]
    src_node_id: str
    dst_node_id: str
    priority: int
    status: bool
    requirement: QoS
    paths: list[str]
    qos_meet: bool | None = None
    path_penalties: dict[str, float] | None = None
    path_history: dict[str, dict[str, float]] | None = None
    stable_path: bool = False
    cooldown: bool = False
    switch_info: dict | None = None

@dataclass
class Event:
    type: Literal["link_state_changed", "node_state_changed", "service_state_changed"]
    node_id: str | None
    node_online: bool | None
    link_id: str | None
    link_up: bool | None
    params: QoS | None
    service_id: str | None

@dataclass(frozen=True)
class OpsSnapshot:
    link_res: dict[str, int]
    network_topo: NetworkTopology
    clusters_graph: ClusterGraph
    services: dict[str, Service]
    impact_seq: int = 0
    impacts: dict[str, list[str]] | None = None
    startup_remaining: float = 0.0
    refresh_pending: bool = False

@dataclass(frozen=True)
class OpsGraphState(TypedDict, total=False):
    mode: Literal["initialize", "update"]
    events: list[dict]
    ops_initialized: bool
    budget_updatged: bool
    snapshot: OpsSnapshot
    error: str | None = None

# @dataclass(frozen=True)
# class RouteChangeSet:
#     changes: list[str] # list[业务名]：给xx业务分配了新的路径
#     error: str | None = None
@dataclass(frozen=True)
class OpsReportJob:
    events: list[dict]
    assigned_services: list[str]