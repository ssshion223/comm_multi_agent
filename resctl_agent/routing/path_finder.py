"""Hierarchical simple-path label traversal with monotone QoS pruning."""
import math
import logging
from .access import endpoint_access, allowed_link
from ..data_class import ClusterGraph, NetworkTopology, QoS
from ..data_class import CandidatePath, CandidateResult, Service, RoutingState


class PathFinder:
    """Generate QoS-feasible paths using the supplied cluster topology."""

    def __init__(self, topology: NetworkTopology, clusters: ClusterGraph,
                 link_res, weights: dict[str, float] | None = None,
                 backbone_types=frozenset({"fiber", "satcom"})):
        self.topology, self.clusters = topology, clusters
        self.link_res = dict(link_res)
        self.backbone_types = frozenset(backbone_types)
        names = ("delay_ms", "jitter_ms", "bandwidth_bps", "ber", "packet_loss_rate")
        self.weights = dict.fromkeys(names, 1.0)
        if weights is not None:
            self.weights.update(weights)
        # These graphs are immutable for this private routing snapshot.
        self._local_cache = {}
        self._backbone_cache = None

    def _memberships(self, node):
        return {cid for cid, c in self.clusters.clusters.items()
                if node == c.gateway_node or node in (c.gnd_ids or set())
                or cid in self.clusters.uav2clusters.get(node, set())}

    def _local_edges(self, cid):
        if cid in self._local_cache:
            return self._local_cache[cid]
        c = self.clusters.clusters[cid]
        edges = {}
        # Cluster UAV adjacency is stored in only one direction by TopologyManager.
        for adjacency in (c.gnd_adjacency or {}, c.uav_adjacency or {}):
            for src, neighbors in adjacency.items():
                for dst, ids in neighbors.items():
                    for lid in ids:
                        if self.topology.links[lid].link_type not in self.backbone_types:
                            edges.setdefault(src, {}).setdefault(dst, set()).add(lid)
                            edges.setdefault(dst, {}).setdefault(src, set()).add(lid)
        self._local_cache[cid] = edges
        return edges

    def _backbone_edges(self):
        if self._backbone_cache is not None:
            return self._backbone_cache
        edges = {}
        for cid, neighbors in self.clusters.cluster_adjacency.items():
            src = self.clusters.clusters[cid].gateway_node
            for other, ids in neighbors.items():
                dst = self.clusters.clusters[other].gateway_node
                for lid in ids:
                    if self.topology.links[lid].link_type in self.backbone_types:
                        edges.setdefault(src, {}).setdefault(dst, set()).add(lid)
                        edges.setdefault(dst, {}).setdefault(src, set()).add(lid)
        self._backbone_cache = edges
        return edges

    def _extend(self, q, edge):
        # Estimate from public link parameters, matching static API admission.
        # This is not the receiver's packet-based jitter measurement.
        return QoS(q.delay_ms + edge.delay_ms, math.hypot(q.jitter_ms, edge.jitter_ms),
                   min(q.bandwidth_bps, max(0, edge.bandwidth_bps)),
                   q.ber + edge.ber,
                   q.packet_loss_rate + (1 - q.packet_loss_rate) * edge.packet_loss_rate)

    def _feasible(self, q, target):
        return (q.delay_ms <= target.delay_ms + 1.0 and q.jitter_ms <= target.jitter_ms + 1e-9
                and q.bandwidth_bps >= target.bandwidth_bps and q.ber <= target.ber + 1e-12
                and q.packet_loss_rate <= target.packet_loss_rate + 1e-9)

    def _score(self, q, target):
        # Normalized headroom; higher is better. Zero bounds contribute zero.
        result = 0.0
        for name, weight in self.weights.items():
            value, bound = getattr(q, name), getattr(target, name)
            if name == "bandwidth_bps":
                headroom = 0 if value == 0 else 1 - bound / value
            else:
                headroom = 0 if bound == 0 else 1 - value / bound
            result += weight * headroom
        return result

    def compute(self, state: RoutingState) -> dict:
        """LangGraph node: generate candidates only for running test services."""
        return {'candidates': [self._compute_service(state['services'][sid])
                               for sid in sorted(state['services'])
                               if state['services'][sid].status]}

    def _compute_service(self, service: Service) -> CandidateResult:
        t = self.topology
        for node in (service.src_node_id, service.dst_node_id):
            if not t.nodes[node].online:
                return CandidateResult(service, [])
        try:
            (src_gnd, src_link), (dst_gnd, dst_link) = endpoint_access(t, service)
        except ValueError as error:
            logging.warning("Skipping routing for %s: %s", service.service_id, error)
            return CandidateResult(service, [])
        found = {}
        backbone = self._backbone_edges()
        for src_cluster in sorted(self._memberships(src_gnd)):
            for dst_cluster in sorted(self._memberships(dst_gnd)):
                if src_cluster == dst_cluster:
                    stages = [(dst_gnd, self._local_edges(src_cluster))]
                else:
                    stages = [
                        (self.clusters.clusters[src_cluster].gateway_node, self._local_edges(src_cluster)),
                        (self.clusters.clusters[dst_cluster].gateway_node, backbone),
                        (dst_gnd, self._local_edges(dst_cluster)),
                    ]
                if src_link:
                    stages.insert(0, (src_gnd, {service.src_node_id: {src_gnd: {src_link}}}))
                if dst_link:
                    stages.append((service.dst_node_id, {dst_gnd: {service.dst_node_id: {dst_link}}}))
                # Label includes visited nodes: prevents cycles across stage boundaries too.
                stack = [(0, (service.src_node_id,), (), QoS(0, 0, math.inf, 0, 0))]
                while stack:
                    phase, nodes, links, q = stack.pop()
                    current = nodes[-1]
                    if phase == len(stages):
                        found[links] = CandidatePath(nodes, links, q, self._score(q, service.requirement),
                                                     service.requirement.bandwidth_bps * len(links),
                                                     tuple(t.directed_key(lid, a, b) for a, b, lid
                                                           in zip(nodes, nodes[1:], links)))
                        continue
                    target, edges = stages[phase]
                    if current == target:
                        stack.append((phase + 1, nodes, links, q))
                        continue
                    for neighbor, ids in sorted(edges.get(current, {}).items()):
                        if neighbor in nodes or not t.nodes[neighbor].online:
                            continue
                        for lid in sorted(ids):
                            edge = t.links[lid]
                            if (not allowed_link(t, service, lid) or not edge.up
                                    or {edge.src_node_id, edge.dst_node_id} != {current, neighbor}):
                                continue
                            extended = self._extend(q, t.directed_qos(lid, current, neighbor, self.link_res))
                            if self._feasible(extended, service.requirement):
                                stack.append((phase, nodes + (neighbor,), links + (lid,), extended))
        current = found.get(tuple(service.paths)) or self._current_path(service)
        paths = sorted(found.values(), key=lambda p: (-p.score, p.resource_cost, p.link_ids))
        return CandidateResult(service, paths, current)

    def _current_path(self, service):
        """Validate an installed path even when cluster search did not enumerate it."""
        t = self.topology
        nodes, resources = [service.src_node_id], []
        q = QoS(0, 0, math.inf, 0, 0)
        for lid in service.paths:
            edge = t.links.get(lid)
            if not edge or not edge.up or not allowed_link(t, service, lid):
                return None
            src = nodes[-1]
            if src not in (edge.src_node_id, edge.dst_node_id):
                return None
            dst = edge.dst_node_id if src == edge.src_node_id else edge.src_node_id
            if dst in nodes or not t.nodes[dst].online:
                return None
            resources.append(t.directed_key(lid, src, dst))
            nodes.append(dst)
            q = self._extend(q, edge.link_qos)
        req = service.requirement
        if not resources or nodes[-1] != service.dst_node_id or not self._feasible(q, req):
            return None
        return CandidatePath(tuple(nodes), tuple(service.paths), q, self._score(q, req),
                             req.bandwidth_bps * len(resources), tuple(resources))
