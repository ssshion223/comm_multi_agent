"""Local BGV forecasts for bandwidth accounting. Never submit or bind these routes."""
from heapq import heappop, heappush
from math import hypot


def affected_links(topology, event):
    payload = event['payload']
    if event['type'] == 'link_state_changed':
        lid = payload['linkId']
        return {lid} if lid in topology.links else set()
    if event['type'] == 'node_state_changed':
        row = topology.adjacency.get(payload['nodeId'], {})
        return {lid for ids in row.values() for lid in ids}
    return set()


def walk(topology, service, path):
    """Return directed resources only for a connected, live end-to-end path."""
    node = service.src_node_id
    if node not in topology.nodes or not topology.nodes[node].online:
        return None
    keys = []
    for lid in path:
        edge = topology.links.get(lid)
        if not edge or not edge.up or edge.link_qos.bandwidth_bps <= 0:
            return None
        if edge.src_node_id == node:
            node = edge.dst_node_id
            keys.append('pos-' + lid)
        elif edge.dst_node_id == node:
            node = edge.src_node_id
            keys.append('neg-' + lid)
        else:
            return None
        if not topology.nodes[node].online:
            return None
    return keys if node == service.dst_node_id else None


class BackgroundRouter:
    """Minimum-delay search with nondominated QoS labels and bounded work per flow."""
    def __init__(self, topology):
        self.topology = topology
        self.adj = {n: [] for n, v in topology.nodes.items() if v.online}
        for lid, edge in sorted(topology.links.items()):
            a, b = edge.src_node_id, edge.dst_node_id
            if edge.up and a in self.adj and b in self.adj and edge.link_qos.bandwidth_bps > 0:
                self.adj[a].append((b, lid, edge.link_qos))
                self.adj[b].append((a, lid, edge.link_qos))
        self.limit_hits = 0

    def find(self, service, *, strict=True):
        src, dst, req = service.src_node_id, service.dst_node_id, service.requirement
        if src not in self.adj or dst not in self.adj:
            return None
        # Each edge's physical capacity is a QoS bound. Background flows may
        # contend in reality, so do not discard routes based on other flows' rates.
        queue = [(0., 0, (), src, 0., 0., 0.)]
        labels = {}
        budget = max(512, 12 * len(self.adj))
        while queue:
            delay, hops, path, node, jitter, ber, loss = heappop(queue)
            if node == dst:
                return path
            frontier = labels.setdefault(node, [])
            if not strict and frontier:
                continue
            # Earlier popped labels have no larger delay. All costs are monotone.
            if any(j <= jitter and b <= ber and l <= loss for j, b, l in frontier):
                continue
            if budget <= 0:
                self.limit_hits += 1
                return None
            budget -= 1
            frontier.append((jitter, ber, loss))
            for nxt, lid, q in self.adj[node]:
                if lid in path:
                    continue
                d = delay + q.delay_ms
                j = hypot(jitter, q.jitter_ms)
                b = ber + q.ber
                l = loss + (1 - loss) * q.packet_loss_rate
                if strict and (q.bandwidth_bps < req.bandwidth_bps or d > req.delay_ms + 1e-9
                               or j > req.jitter_ms + 1e-9 or b > req.ber + 1e-12
                               or l > req.packet_loss_rate + 1e-9):
                    continue
                heappush(queue, (d, hops + 1, path + (lid,), nxt, j, b, l))
        return None


class BackgroundForecast:
    """Per-scenario shadow routes. One entry per flow, superseded by actual path updates."""
    def __init__(self):
        self.paths = {}
        self.reasons = {}
        self.dirty = set()

    def observe(self, events, topology, services, initial, confirmed):
        # Network and path updates can be interleaved in the same polling batch.
        # A later confirmation supersedes a forecast, a later fault invalidates it.
        touched = {}
        reported = {}
        for index, event in enumerate(events):
            for lid in affected_links(topology, event):
                touched[lid] = index
            if event['type'] == 'service_state_changed':
                payload = event['payload']
                sid = payload['serviceId']
                if sid in confirmed and (payload.get('pathChanged') or sid not in reported):
                    reported[sid] = index
        for sid, service in services.items():
            if service.category != 'background':
                continue
            if sid in confirmed or not service.status:
                self.paths.pop(sid, None)
                self.reasons.pop(sid, None)
                self.dirty.discard(sid)
            if not service.status:
                continue
            original = initial.get(sid, service.paths)
            previous = self.paths.get(sid, ())
            last = reported.get(sid, -1)
            if sid in confirmed and not original:
                # A confirmed pathless service consumes no capacity until a
                # subsequent topology change or a new path notification.
                self.paths[sid] = ()
                self.reasons[sid] = 'reported_empty'
                if any(index > last for index in touched.values()):
                    self.dirty.add(sid)
                continue
            if any(touched.get(lid, -1) > last for lid in (*original, *previous)):
                self.dirty.add(sid)
            elif touched and sid in self.paths and self.reasons[sid] != 'qos':
                # A disconnected or degraded route may become feasible again.
                self.dirty.add(sid)
            elif not original and sid not in confirmed and touched:
                self.dirty.add(sid)

    def reserve(self, services, topology, residual):
        router = None
        for sid, service in services.items():
            if not service.status or service.category != 'background':
                continue
            actual = tuple(service.paths)
            path = self.paths.get(sid, actual)
            resources = walk(topology, service, path)
            if sid in self.dirty or (resources is None and (path or sid not in self.paths)):
                if router is None:
                    router = BackgroundRouter(topology)
                path = router.find(service)
                reason = 'qos'
                if path is None:
                    if walk(topology, service, actual) is not None:
                        path, reason = actual, 'keep_live'
                    else:
                        # A broken old path cannot carry traffic. Reserve a live
                        # detour conservatively even when its QoS is insufficient.
                        path = router.find(service, strict=False)
                        reason = 'best_effort' if path else 'disconnected'
                path = path or ()
                resources = walk(topology, service, path)
                self.paths[sid] = path
                self.reasons[sid] = reason
                self.dirty.discard(sid)
            for key in resources or ():
                residual[key] -= service.requirement.bandwidth_bps
        return router.limit_hits if router else 0
