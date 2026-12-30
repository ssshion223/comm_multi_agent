"""Cluster-guided static path search with admissible QoS bounds.

This is a search helper, not a graph node. No dependency on PathFinder.
Visited sets stay in labels; labels at the same vertex are not blindly merged.
"""
from heapq import heappop, heappush
from .access import endpoint_access, allowed_link
from itertools import count
from math import hypot, inf, log1p

from ..data_class import CandidatePath, QoS


def _loss_cost(loss):
    return -log1p(-loss) if loss < 1 else inf


class FallbackFinder:
    def __init__(self, topology, service, seeds=(), *, clusters=None,
                 residual=None, protected_load=None, extra_load=None, avoid=()):
        self.topology, self.service = topology, service
        self.found = {p.link_ids: p for p in seeds}
        self.expanded = self.expansions = self.pruned_bounds = 0
        self.cluster_expanded = self.full_expanded = 0
        self.first_path_labels = None
        self._heap, self._plans, self._counter = [], [], count()
        self._full_started = False
        self._adj = {n: {} for n in topology.nodes}
        self._weights = {}
        residual = residual if residual is not None else {
            f'{d}-{lid}': link.link_qos.bandwidth_bps
            for lid, link in topology.links.items() for d in ('pos', 'neg')}
        protected_load, extra_load = protected_load or {}, extra_load or {}
        demand = service.requirement.bandwidth_bps
        self.access = endpoint_access(topology, service)
        for lid, link in topology.links.items():
            if (not allowed_link(topology, service, lid) or not link.up or link.link_qos.bandwidth_bps < demand
                    or not topology.nodes[link.src_node_id].online
                    or not topology.nodes[link.dst_node_id].online):
                continue
            q = link.link_qos
            for a, b in ((link.src_node_id, link.dst_node_id), (link.dst_node_id, link.src_node_id)):
                rid = topology.directed_key(lid, a, b)
                if rid in avoid:
                    continue
                pl = protected_load.get(rid, 0)
                overload = max(0, pl + extra_load.get(rid, 0) + demand - residual[rid])
                # Metric 1 bounds static API admission, not receiver EWMA.
                self._weights[a, b, lid] = (q.delay_ms, q.jitter_ms**2, q.ber,
                    _loss_cost(q.packet_loss_rate), overload if pl else 0., overload, 1.)
                self._adj[a].setdefault(b, set()).add(lid)
        self._bounds_cache = {}
        if clusters is not None:
            self._init_cluster_plans(clusters)

    @property
    def stack(self):
        """Remaining work includes the full-graph safety search, initialized lazily."""
        return bool(self._heap) or not self._full_started

    def _filtered(self, raw, backbone=False):
        edges = {}
        for a, row in raw.items():
            for b, lids in row.items():
                for lid in lids:
                    if lid not in self.topology.links:
                        continue
                    if (self.topology.links[lid].link_type in {'fiber', 'satcom'}) != backbone:
                        continue
                    for src, dst in ((a, b), (b, a)):
                        if lid in self._adj.get(src, {}).get(dst, ()):
                            edges.setdefault(src, {}).setdefault(dst, set()).add(lid)
        return edges

    def _init_cluster_plans(self, graph):
        def memberships(node):
            return sorted(cid for cid, cluster in graph.clusters.items()
                          if node == cluster.gateway_node or node in (cluster.gnd_ids or ())
                          or cid in graph.uav2clusters.get(node, ()))
        local = {}
        for cid, cluster in graph.clusters.items():
            merged = {}
            for raw in (cluster.gnd_adjacency or {}, cluster.uav_adjacency or {}):
                for a, row in raw.items():
                    for b, lids in row.items():
                        merged.setdefault(a, {}).setdefault(b, set()).update(lids)
            local[cid] = self._filtered(merged)
        raw_backbone = {}
        for cid, row in graph.cluster_adjacency.items():
            a = graph.clusters[cid].gateway_node
            for other, lids in row.items():
                b = graph.clusters[other].gateway_node
                raw_backbone.setdefault(a, {}).setdefault(b, set()).update(lids)
        backbone = self._filtered(raw_backbone, backbone=True)
        (src_gnd, src_link), (dst_gnd, dst_link) = self.access
        for src in memberships(src_gnd):
            for dst in memberships(dst_gnd):
                if src == dst:
                    stages = [(dst_gnd, local[src])]
                else:
                    stages = [(graph.clusters[src].gateway_node, local[src]),
                              (graph.clusters[dst].gateway_node, backbone),
                              (dst_gnd, local[dst])]
                if src_link:
                    stages.insert(0, (src_gnd, {self.service.src_node_id: {src_gnd: {src_link}}}))
                if dst_link:
                    stages.append((self.service.dst_node_id, {dst_gnd: {self.service.dst_node_id: {dst_link}}}))
                self._add_plan(stages, 'cluster')

    def _distances(self, edges, target):
        """Independent shortest lower bounds; ignoring visited nodes is optimistic."""
        key = (target, frozenset((a, b, lid) for a, row in edges.items()
                                 for b, lids in row.items() for lid in lids))
        if key in self._bounds_cache:
            return self._bounds_cache[key]
        reverse = {}
        for a, row in edges.items():
            for b, lids in row.items():
                for lid in lids:
                    reverse.setdefault(b, []).append((a, self._weights[a, b, lid]))
        result = []
        for metric in range(7):
            distances, heap = {target: 0.}, [(0., target)]
            while heap:
                cost, node = heappop(heap)
                if cost != distances[node]:
                    continue
                for previous, weights in reverse.get(node, ()):
                    updated = cost + weights[metric]
                    if updated < distances.get(previous, inf):
                        distances[previous] = updated
                        heappush(heap, (updated, previous))
            result.append(distances)
        self._bounds_cache[key] = result
        return result

    def _add_plan(self, stages, mode):
        bounds = [self._distances(edges, target) for target, edges in stages]
        suffix = [(0.,)*7 for _ in stages]
        for phase in range(len(stages)-2, -1, -1):
            previous_target = stages[phase][0]
            suffix[phase] = tuple(bounds[phase+1][k].get(previous_target, inf) + suffix[phase+1][k]
                                  for k in range(7))
        index = len(self._plans)
        self._plans.append((stages, bounds, suffix, mode))
        self._push(index, 0, (self.service.src_node_id,), (), (), QoS(0, 0, inf, 0, 0), 0., 0.)

    def _push(self, index, phase, nodes, links, resources, q, protected_cost, overload_cost):
        stages, bounds, suffix, mode = self._plans[index]
        if (not self.topology.nodes[nodes[-1]].online
                or not self.topology.nodes[self.service.dst_node_id].online):
            return
        # Phase transitions consume no link but keep the same visited set.
        while phase < len(stages)-1 and nodes[-1] == stages[phase][0]:
            phase += 1
        lower = tuple(bounds[phase][k].get(nodes[-1], inf) + suffix[phase][k] for k in range(7))
        req = self.service.requirement
        loss_bound = _loss_cost(min(1., req.packet_loss_rate + 1e-9))
        # Bounds use public link parameters, matching static API admission.
        if (lower[6] == inf or q.delay_ms + lower[0] > req.delay_ms + 1.0
                or q.jitter_ms**2 + lower[1] > (req.jitter_ms + 1e-9)**2
                or q.ber + lower[2] > req.ber + 1e-12
                or _loss_cost(q.packet_loss_rate) + lower[3] > loss_bound + 1e-12):
            self.pruned_bounds += 1
            return
        priority = (protected_cost + lower[4], overload_cost + lower[5],
                    len(links) + lower[6], q.delay_ms + lower[0], next(self._counter))
        heappush(self._heap, (priority, index, phase, nodes, links, resources, q,
                              protected_cost, overload_cost))

    def advance(self, target, deadline=None, stop_after_first=False):
        from time import perf_counter
        self.expansions += 1
        while self.stack and self.expanded < target:
            if deadline is not None and perf_counter() >= deadline:
                break
            if not self._heap:
                self._full_started = True
                (src_gnd, src_link), (dst_gnd, dst_link) = self.access
                stages = [(dst_gnd, self._adj)]
                if src_link:
                    stages.insert(0, (src_gnd, {self.service.src_node_id: {src_gnd: {src_link}}}))
                if dst_link:
                    stages.append((self.service.dst_node_id, {dst_gnd: {self.service.dst_node_id: {dst_link}}}))
                self._add_plan(stages, 'full_graph')
                if not self._heap:
                    break
            _, index, phase, nodes, links, resources, q, pcost, ocost = heappop(self._heap)
            stages, _, _, mode = self._plans[index]
            self.expanded += 1
            if mode == 'cluster':
                self.cluster_expanded += 1
            else:
                self.full_expanded += 1
            current = nodes[-1]
            if current == self.service.dst_node_id and phase == len(stages)-1:
                new = links not in self.found
                self.found[links] = CandidatePath(nodes, links, q, 0.,
                    self.service.requirement.bandwidth_bps * len(links), resources)
                if new and self.first_path_labels is None:
                    self.first_path_labels = self.expanded
                if new and stop_after_first:
                    return
                continue
            _, edges = stages[phase]
            for neighbor, lids in sorted(edges.get(current, {}).items()):
                if neighbor in nodes:
                    continue
                for lid in sorted(lids):
                    link = self.topology.links[lid]
                    edge = link.link_qos
                    extended = QoS(q.delay_ms + edge.delay_ms, hypot(q.jitter_ms, edge.jitter_ms),
                                   min(q.bandwidth_bps, edge.bandwidth_bps), q.ber + edge.ber,
                                   q.packet_loss_rate + (1-q.packet_loss_rate)*edge.packet_loss_rate)
                    weights = self._weights[current, neighbor, lid]
                    self._push(index, phase, nodes+(neighbor,), links+(lid,),
                               resources+(self.topology.directed_key(lid, current, neighbor),),
                               extended, pcost+weights[4], ocost+weights[5])
