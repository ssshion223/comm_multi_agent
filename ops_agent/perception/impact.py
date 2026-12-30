"""Accumulate impacts until the orchestrator acknowledges the exact snapshot."""
from threading import Lock


def path_echo(event, known):
    p = event.get("payload") or {}
    return (event["type"] == "service_state_changed" and p.get("pathChanged") is True
            and p.get("status") == "running" and p.get("serviceId") in known)


class Impacts:
    def __init__(self):
        self._lock = Lock()
        self._pending = {}
        self._seq = 0

    def capture(self, events, topology, services):
        # This is called before applying any path changes from the same poll.
        running = {k for k, s in services.items() if s.status}
        with self._lock:
            for event in events:
                if path_echo(event, running):
                    continue
                p = event.get("payload") or {}
                lid, nid, sid = p.get("linkId"), p.get("nodeId"), p.get("serviceId")
                targets = set()
                if sid and sid.startswith("TSV"):
                    targets.add(sid)
                for s in services.values():
                    if s.category != "test" or not s.status:
                        continue
                    touches_node = nid and (
                        nid in (s.src_node_id, s.dst_node_id)
                        or any(nid in (edge.src_node_id, edge.dst_node_id)
                               for k in s.paths if (edge := topology.links.get(k)))
                    )
                    if (lid and lid in s.paths) or touches_node:
                        targets.add(s.service_id)
                if not targets:
                    continue
                self._seq += 1
                self._pending[self._seq] = (event.get("eventId") or str(event.get("tsUs", self._seq)), targets)

    def add_recovery(self, event, hits):
        with self._lock:
            self._seq += 1
            eid = event.get("eventId") or str(event.get("tsUs", self._seq))
            self._pending[self._seq] = (eid, set(hits))

    def snapshot(self):
        with self._lock:
            by_service = {}
            for eid, targets in self._pending.values():
                for sid in sorted(targets):
                    ids = by_service.setdefault(sid, [])
                    if eid not in ids:
                        ids.append(eid)
            return self._seq, by_service

    def acknowledge(self, seq):
        with self._lock:
            self._pending = {i: item for i, item in self._pending.items() if i > seq}
