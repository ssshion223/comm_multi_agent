"""Adapt the four-field input mapping, without importing an agent or its types."""
from collections.abc import Mapping
from copy import deepcopy
import math

from .data_class import (Cluster, ClusterGraph, Link, NetworkTopology, Node, QoS,
                         RoutingInput, ServiceRequest, validate_qos)


class RoutingInputAdapter:
    @staticmethod
    def normalize_link_qos(qos: QoS) -> QoS:
        if not math.isfinite(qos.bandwidth_bps):
            raise ValueError("Link residual bandwidth must be finite")
        normalized = QoS(qos.delay_ms, qos.jitter_ms, max(0, qos.bandwidth_bps),
                         qos.ber, qos.packet_loss_rate)
        validate_qos(normalized)
        return normalized

    @staticmethod
    def prepare(data: RoutingInput):
        """Return a private local topology, graph and selected requests.

        link_res must already exclude all fixed traffic outside affected_services.
        Nested records expose the fields documented in data_class.py; no exact
        producer class is required. Caller must keep input stable during copying.
        An empty affected_services means an empty planning batch.
        """
        keys = {'link_res', 'network_topo', 'clusters_graph', 'affected_services'}
        if not isinstance(data, Mapping) or keys - data.keys():
            raise ValueError('Routing input requires: ' + ', '.join(sorted(keys)))
        data = deepcopy(data)
        raw, graph = data['network_topo'], data['clusters_graph']
        if raw is None or graph is None:
            raise ValueError('network_topo and clusters_graph must be initialized')
        residual, selected = data['link_res'], data['affected_services']
        if not isinstance(residual, Mapping) or not isinstance(selected, Mapping):
            raise ValueError('link_res and affected_services must be mappings')
        required = {f"{direction}-{lid}" for lid in raw.links for direction in ("pos", "neg")}
        missing = required - set(residual)
        if missing:
            raise ValueError(f'Missing residual bandwidth for links: {sorted(missing)[:10]}')
        directional_residual = {}
        for key in required:
            value = residual[key]
            if not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"Directional residual bandwidth must be finite: {key}")
            directional_residual[key] = max(0, value)
        nodes = {nid: Node(n.node_id, n.kind, n.online) for nid, n in raw.nodes.items()}
        if any(nid != n.node_id for nid, n in nodes.items()):
            raise ValueError('Node mapping keys must match node_id')
        links = {}
        for lid, link in raw.links.items():
            q = link.link_qos
            q = RoutingInputAdapter.normalize_link_qos(QoS(
                q.delay_ms, q.jitter_ms, q.bandwidth_bps, q.ber, q.packet_loss_rate))
            if lid != link.link_id or {link.src_node_id, link.dst_node_id} - nodes.keys():
                raise ValueError(f'Invalid link reference: {lid}')
            links[lid] = Link(lid, link.link_type, link.src_node_id, link.dst_node_id, link.up, q)
        def adjacency(raw_adj):
            return {a: {b: set(ids) for b, ids in row.items()} for a, row in (raw_adj or {}).items()}
        adj = {nid: {} for nid in nodes}
        for lid, link in links.items():
            for a, b in ((link.src_node_id, link.dst_node_id), (link.dst_node_id, link.src_node_id)):
                adj[a].setdefault(b, set()).add(lid)
        topology = NetworkTopology(nodes, links, adj, directional_residual)
        clusters = ClusterGraph({cid: Cluster(c.Cluster_id, c.gateway_node, set(c.gnd_ids or ()),
                    adjacency(c.gnd_adjacency), adjacency(c.uav_adjacency))
                    for cid, c in graph.clusters.items()}, adjacency(graph.cluster_adjacency),
                    {nid: set(ids) for nid, ids in graph.uav2clusters.items()})
        for cid, c in clusters.clusters.items():
            if cid != c.Cluster_id or c.gateway_node not in nodes or c.gnd_ids - nodes.keys():
                raise ValueError(f'Invalid cluster: {cid}')
            for local in (c.gnd_adjacency, c.uav_adjacency):
                for a, row in local.items():
                    for b, ids in row.items():
                        for lid in ids:
                            if lid not in links or {a, b} != {links[lid].src_node_id, links[lid].dst_node_id}:
                                raise ValueError(f'Invalid cluster edge: {lid}')
        for cid, row in clusters.cluster_adjacency.items():
            for other, ids in row.items():
                if cid not in clusters.clusters or other not in clusters.clusters:
                    raise ValueError('Unknown cluster in backbone adjacency')
                ends = {clusters.clusters[cid].gateway_node, clusters.clusters[other].gateway_node}
                if any(lid not in links or ends != {links[lid].src_node_id, links[lid].dst_node_id} for lid in ids):
                    raise ValueError('Invalid backbone edge')
        for nid, ids in clusters.uav2clusters.items():
            if nid not in nodes or ids - clusters.clusters.keys():
                raise ValueError(f'Invalid node cluster membership: {nid}')
        services = []
        for sid, s in selected.items():
            if sid != s.service_id:
                raise ValueError('Service mapping keys must match service_id')
            if s.category != 'test':
                raise ValueError(f'affected_services must contain test services only: {sid}')
            q = s.requirement
            request = ServiceRequest(sid, s.src_node_id, s.dst_node_id,
                       QoS(q.delay_ms, q.jitter_ms, q.bandwidth_bps, q.ber, q.packet_loss_rate), s.priority)
            if request.src_node_id not in nodes or request.dst_node_id not in nodes:
                raise ValueError(f'Unknown service endpoint: {sid}')
            services.append(request)
        return topology, clusters, services


# Compatibility for imports only; prepare() no longer accepts an agent object.
OpsInputAdapter = RoutingInputAdapter
