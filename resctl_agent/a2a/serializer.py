"""Convert complete OPS JSON snapshots and routing results."""
from dataclasses import fields, is_dataclass
from collections.abc import Mapping
import math
from ..data_class import (Cluster, ClusterGraph, Link, NetworkTopology, Node,
                          QoS, RoutingState, Service)

def _integer(value):
    # A2A DataPart uses protobuf Value, whose numbers are all doubles.
    return int(value) if isinstance(value, float) and value.is_integer() else value


def _adjacency(value):
    if value is None:
        return None
    return {src: {dst: set(ids) for dst, ids in row.items()}
            for src, row in value.items()}


def decode_input(data: dict) -> RoutingState:
    """Decode the agreed wire representation without filling missing input fields."""
    raw = data['network_topo']
    topology = NetworkTopology(
        {nid: Node(**node) for nid, node in raw['nodes'].items()},
        {lid: Link(**{**link, 'link_qos': QoS(**link['link_qos'])})
         for lid, link in raw['links'].items()},
        _adjacency(raw['adjacency']))
    raw = data['clusters_graph']
    clusters = ClusterGraph(
        {cid: Cluster(c['Cluster_id'], c['gateway_node'],
                      None if c['gnd_ids'] is None else set(c['gnd_ids']),
                      _adjacency(c['gnd_adjacency']),
                      _adjacency(c['uav_adjacency']))
         for cid, c in raw['clusters'].items()},
        _adjacency(raw['cluster_adjacency']),
        {nid: set(ids) for nid, ids in raw['uav2clusters'].items()})
    services = {sid: Service(**{**service,
                    'priority': _integer(service['priority']),
                    'requirement': QoS(**service['requirement'])})
                for sid, service in data['services'].items()}
    state = RoutingState(network_topo=topology, clusters_graph=clusters,
                         affected_link_list=list(data.get('affected_link_list', [])),
                         affected_service_ids=list(data.get('affected_service_ids', [])),
                         qos_repair_ids=list(data.get('qos_repair_ids', [])),
                         qos_only=data.get('qos_only', False),
                         link_res=dict(data['link_res']), services=services)
    if 'fallback_options' in data:
        state['fallback_options'] = {k: _integer(v)
                                     for k, v in data['fallback_options'].items()}
    return state


def to_jsonable(value):
    """Encode dataclasses and graph collections; unbounded metrics become null."""
    if is_dataclass(value) and not isinstance(value, type):
        return {f.name: to_jsonable(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, Mapping):
        return {k: to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (set, frozenset)):
        return [to_jsonable(v) for v in sorted(value)]
    if isinstance(value, (tuple, list)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


