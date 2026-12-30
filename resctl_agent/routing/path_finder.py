"""Hierarchical simple-path label traversal with monotone QoS pruning."""
from dataclasses import replace
from .quality import Quality
from .fallback_finder import FallbackFinder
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
        # Static feasibility remains the simulator admission gate. Dynamic
        # measurements rank feasible paths but never bypass that gate.
        pressure = Quality(state)
        candidates = []
        for sid, service in sorted(state['services'].items()):
            if not service.status:
                continue
            result = self._compute_service(service)
            info = service.switch_info or {}
            hints = list(info.get('recovery_paths', ()))
            if info.get('rollback'):
                hints.append(info['rollback'])
            for key in hints:
                back = self._validate_return(service, key)
                if back and not any(p.link_ids == back.link_ids for p in result.paths):
                    result.paths.append(back)
            if (not state.get('impacts') and info.get('prior_bad') and not info.get('watching')
                    and not info.get('rollback') and service.paths and service.qos_meet is False):
                self._explore(result, pressure.guard)
            result.paths = sorted(
                (replace(p, score=p.score - pressure.dynamic_score(sid, p) - pressure.guard.bias(sid, p))
                 for p in result.paths),
                key=lambda p: (-p.score, p.resource_cost, p.link_ids))
            candidates.append(result)
        return {'candidates': candidates}

    def _validate_return(self, service, key):
        """Rebuild even a prior full-graph route against current OPS bindings."""
        t = self.topology
        nodes = [service.src_node_id]
        links = tuple(key.split('/'))
        q = QoS(0, 0, math.inf, 0, 0)
        if not t.nodes[nodes[0]].online:
            return None
        resources = []
        for lid in links:
            e = t.links.get(lid)
            a = nodes[-1]
            if (not e or not e.up or a not in (e.src_node_id, e.dst_node_id)
                    or not allowed_link(t, service, lid)):
                return None
            b = e.dst_node_id if a == e.src_node_id else e.src_node_id
            if b in nodes or not t.nodes[b].online:
                return None
            nodes.append(b)
            resources.append(t.directed_key(lid, a, b))
            q = self._extend(q, t.directed_qos(lid, a, b, self.link_res))
        if nodes[-1] == service.dst_node_id and self._feasible(q, service.requirement):
            return CandidatePath(tuple(nodes), links, q, self._score(q, service.requirement),
                                 service.requirement.bandwidth_bps*len(links), tuple(resources))
        return None

    def _explore(self, result, guard):
        """Bounded search off the current corridor. Keep mandatory access hops."""
        s = result.service
        sid = s.service_id
        old = guard.old[sid]
        avoid = {rid for rid in old if all(self.topology.nodes[n].kind == 'ground'
                 for n in (self.topology.links[rid[4:]].src_node_id,
                           self.topology.links[rid[4:]].dst_node_id))}
        if not avoid:
            return
        exposed = avoid & guard.hot[sid]
        if exposed:
            avoid = exposed
        pivot = max(avoid, key=lambda rid: (self.topology.links[rid[4:]].link_qos.delay_ms, rid))
        blocked = s.switch_info.get('blocked', {})
        if any(pivot not in p.resource_ids and '/'.join(p.link_ids) not in blocked
               and guard.bias(sid, p) < 0 for p in result.paths):
            return
        try:
            search = FallbackFinder(self.topology, s, residual=self.link_res, avoid={pivot})
        except ValueError:
            return
        known = {p.link_ids for p in result.paths}
        extra = 0
        while search.stack and search.expanded < 500 and extra < 4:
            count = len(search.found)
            search.advance(500, stop_after_first=True)
            if len(search.found) == count:
                break
            links = next(reversed(search.found))
            if links in known or '/'.join(links) in blocked:
                continue
            p = self._validate_return(s, '/'.join(links))
            if p:
                result.paths.append(p)
                extra += 1
        if extra:
            logging.info("SWITCH_EXPLORE service=%s avoid=%s extra=%s", sid, pivot, extra)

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
        paths = sorted(found.values(), key=lambda p: (-p.score, p.resource_cost, p.link_ids))
        return CandidateResult(service, paths)
