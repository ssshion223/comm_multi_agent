"""Keep one feasible hint per (link, service), not an ever-growing path log."""
from collections import defaultdict
import logging


class RecoveryIndex:
    def __init__(self):
        self.by_link = defaultdict(dict)
        self.by_service = defaultdict(set)

    def remember(self, hints, services):
        for sid, paths in hints.items():
            s = services.get(sid)
            if not s or not s.status or s.category != 'test':
                continue
            # First path per link wins within this ranked batch. Missing links
            # retain their last hint even across many replans during the outage.
            covered = set()
            for path in paths:
                for lid in set(path) - covered:
                    self.by_link[lid][sid] = tuple(path)
                    self.by_service[sid].add(lid)
                covered.update(path)

    def forget(self, sid):
        for lid in self.by_service.pop(sid, ()):
            self.by_link[lid].pop(sid, None)
            if not self.by_link[lid]:
                del self.by_link[lid]

    def before(self, events, topo, services):
        for event in events:
            p = event['payload']
            if event['type'] == 'service_state_changed' and p.get('status') != 'running':
                self.forget(p['serviceId'])
            if p.get('event') == 'link_down' or p.get('state') == 'offline':
                lids = self.links(p, topo)
                # Preserve a previously installed route even when it came
                # from fallback and was not in the protected candidate list.
                self.remember({sid: [s.paths] for sid, s in services.items()
                               if s.status and s.category == 'test'
                               and not lids.isdisjoint(s.paths)}, services)

    @staticmethod
    def links(p, topo):
        if p.get('linkId'):
            return {p['linkId']}
        return {lid for lid, e in topo.links.items()
                if p.get('nodeId') in (e.src_node_id, e.dst_node_id)}

    def recover(self, events, topo, services):
        """Resolve against the final batch state. Hints are never POST bodies."""
        def up(lid):
            e = topo.links.get(lid)
            return (e and e.up and topo.nodes[e.src_node_id].online
                    and topo.nodes[e.dst_node_id].online)

        for event in events:
            p = event['payload']
            if p.get('event') != 'link_up' and p.get('state') != 'online':
                continue
            lids = {k for k in self.links(p, topo) if up(k)}
            if not lids:
                continue
            found = defaultdict(set)
            for k in sorted(lids):
                for sid, path in self.by_link.get(k, {}).items():
                    if all(map(up, path)):
                        found[sid].add(path)
            for sid, svc in services.items():
                if svc.category == 'test' and not lids.isdisjoint(svc.paths):
                    found[sid].add(tuple(svc.paths))
            hits = {}
            for sid, paths in found.items():
                s = services.get(sid)
                if not s or not s.status or s.category != 'test':
                    continue
                current = not lids.isdisjoint(s.paths)
                if s.qos_meet is True and not current:
                    continue
                available = [path for path in paths if all(map(up, path))]
                if not available:
                    continue
                hits[sid] = dict(links=sorted(lids.intersection(set().union(*available))),
                                 paths=sorted('/'.join(x) for x in available),
                                 original='/'.join(s.paths), current=current,
                                 event=event.get('eventId', ''), unhealthy=s.qos_meet is False)
            if hits:
                logging.info("RECOVERY_LOOKUP event=%s links=%s services=%s",
                             event.get('eventId'), sorted(lids), sorted(hits))
                yield event, hits
