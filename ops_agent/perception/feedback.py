"""Receiver feedback is taken from public service details, never evaluator logs."""
from dataclasses import dataclass, field
import logging
import time

from math import isfinite
from config.rollout import STARTUP_SECONDS, STARTUP, STEADY
from .switch_feedback import SwitchFeedback


@dataclass
class History:
    path: tuple = ()
    since: float = 0
    stamp: int = -1
    failures: int = 0
    samples: int = 0
    attempts: int = 0
    retry_after: float = 0.
    successes: int = 0
    next_probe: float = 0.
    severity: float = 0
    # Keep recent failures across switches to avoid A -> B -> A oscillation.
    metrics: dict = field(default_factory=dict)
    failed: dict = field(default_factory=dict)
    switch: SwitchFeedback = field(default_factory=SwitchFeedback)


def severity(actual, req):
    """Worst violation; a missing observation is not a QoS failure."""
    checks = (('avgDelayMs', req.delay_ms + 1), ('jitterMs', req.jitter_ms),
              ('packetLossRate', req.packet_loss_rate), ('errPct', req.ber * 100))
    if any(not isfinite(float(actual[k])) or float(actual[k]) < 0
           for k in ("avgDelayMs", "jitterMs", "packetLossRate", "errPct", "effBwBps")
           if actual.get(k) is not None):
        return None
    ratios = [float(actual[k]) / max(float(limit), 1e-12)
              for k, limit in checks if actual.get(k) is not None]
    if actual.get('effBwBps') is not None:
        ratios.append(req.bandwidth_bps / max(1, float(actual['effBwBps'])))
    if actual.get('qosMeet') is True:
        return 0.
    if actual.get('qosMeet') is None and len(ratios) != 5:
        return None
    worst = max(ratios, default=0)
    if worst <= 1 and actual.get('qosMeet') is not False:
        return 0.
    return min(1., .4 + .3 * max(0., worst - 1))


class ReceiverFeedback:
    def __init__(self):
        self.records = {}
        self.mismatches = {}
        self.last_trigger = -1e9
        self.started_at = time.monotonic()
        self.last_sample = {}
        self.changed_at = {}
        self.improved_at = {}
        self.recoveries = {}

    def recovered(self, hits, now=None):
        now = time.monotonic() if now is None else now
        for sid, hit in hits.items():
            self.records.setdefault(sid, History())
            self.last_sample.pop(sid, None)
            self.recoveries[sid] = dict(hit, start=now, good=0, request=None, observed=None,
                                        moved=False, reviewed=False)

    def _track_recovery(self, sid, path, ok, now):
        rec = self.recoveries.get(sid)
        if not rec:
            return
        if now-rec['start'] >= 120:
            self.recoveries.pop(sid)
            return
        rec['moved'] |= rec['original'] != path
        if rec['observed'] != path:
            rec['observed'], rec['good'] = path, 0
        rec['good'] = rec['good'] + 1 if ok else 0
        if rec['good'] < 3:
            if (rec['current'] and not rec['moved'] and not rec['reviewed']
                    and now-rec['start'] >= 15 and not ok):
                rec['reviewed'] = True
                return True
            return False
        if rec['request'] and rec['target'] == path:
            outcome = 'after_confirmed_switch'
        elif not rec['moved'] and not rec['request'] and rec['current']:
            outcome = 'same_path_after_recovery'
        else:
            outcome = 'other_or_unconfirmed'
        logging.info("RECOVERY_RESULT service=%s event=%s outcome=%s prior_unhealthy=%s "
                     "elapsed_s=%.2f request=%s", sid, rec['event'], outcome, rec['unhealthy'],
                     now-rec['start'], rec['request'] or '-')
        self.recoveries.pop(sid)


    def installed(self, svc, change, now=None):
        now = time.monotonic() if now is None else now
        info = change['switch']
        links = change['before'] + change['after']
        if any(self.changed_at.get(k, -1e12) >= now-info['age']-info['elapsed'] for k in links):
            logging.info("SWITCH_RESULT service=%s topology_changed", svc.service_id)
            return
        h = self.records.setdefault(svc.service_id, History())
        rec = self.recoveries.get(svc.service_id)
        if rec and now-info['age']-info['elapsed'] >= rec['start']:
            rec.update(request=info['request'], target='/'.join(change['after']))
        h.switch.installed(svc.service_id, change, now)
        self.last_sample.pop(svc.service_id, None)

    def decorate(self, services, now=None):
        """Called on a snapshot under the same lock as observe()."""
        now = time.monotonic() if now is None else now
        reopened = sorted(k for k, t in self.improved_at.items() if now-t < 120)
        for sid, h in self.records.items():
            svc = services.get(sid)
            if svc and svc.status:
                svc.switch_info = h.switch.snapshot(sid, '/'.join(svc.paths), now)
                svc.switch_info['severe'] = (h.failures >= 2 and h.severity >= .60
                                             and svc.switch_info['n'] >= 2)
                if svc.switch_info['prior_bad']:
                    svc.switch_info['reopened'] = reopened
                rec = self.recoveries.get(sid)
                if rec and now-rec['start'] < 120 and '/'.join(svc.paths) == rec['original']:
                    svc.switch_info['recovery_paths'] = rec['paths']
                    svc.switch_info['recovery_event'] = rec['event']
                    svc.switch_info['passive_wait'] = rec['current'] and now-rec['start'] < 15
                    if not rec['current']:
                        svc.switch_info['reopened'] = rec['links']
                # Do not send stale measurements when a reader has stopped.
                svc.path_history = {k: dict(x, confidence=min(1., x['samples']/3) *
                                    (1-(now-x['seen'])/240)) for k,x in h.metrics.items()
                                    if now-x['seen'] < 240}
                svc.path_penalties = {k:v * (1 - (now-t)/240) for k,(t,v) in h.failed.items()
                                      if now-t < 240}

    def topology_change(self, events, topology, now=None):
        """Invalidate evidence only for affected paths, ignoring tiny parameter pulses."""
        changed, improved = set(), set()
        for event in events:
            p = event.get('payload', {})
            if event['type'] == 'node_state_changed' and p.get('state') in ('online','offline'):
                ids = {k for k, e in topology.links.items()
                       if p['nodeId'] in (e.src_node_id, e.dst_node_id)}
                changed.update(ids)
                if p['state'] == 'online':
                    improved.update(ids)
            elif event['type'] == 'link_state_changed':
                lid = p['linkId']
                if p.get('event') == 'param_change':
                    if lid not in topology.links:
                        continue
                    q, params = topology.links[lid].link_qos, p['params']
                    for name, old in (('bandwidthBps', q.bandwidth_bps), ('delayMs', q.delay_ms),
                                      ('jitterMs', q.jitter_ms), ('packetLossRate', q.packet_loss_rate),
                                      ('ber', q.ber)):
                        new = params.get(name, old)
                        if abs(new-old) >= .20 * max(old, 1e-9):
                            changed.add(lid)
                            if (new > old) == (name == 'bandwidthBps'):
                                improved.add(lid)
                else:
                    changed.add(lid)
                    if p.get('event') == 'link_up':
                        improved.add(lid)
            elif event['type'] == 'service_state_changed' and p.get('status') != 'running':
                self.recoveries.pop(p['serviceId'], None)
                self.records.pop(p['serviceId'], None)
                self.last_sample.pop(p['serviceId'], None)
        if not changed:
            return
        now = time.monotonic() if now is None else now
        self.changed_at.update(dict.fromkeys(changed, now))
        for k in changed:
            self.improved_at.pop(k, None)
        self.improved_at.update(dict.fromkeys(improved, now))
        for sid, rec in list(self.recoveries.items()):
            if not changed.isdisjoint(rec['links']):
                self.recoveries.pop(sid)
        for h in self.records.values():
            h.switch.reset_links(changed, improved)
            for key in list(h.metrics):
                if not changed.isdisjoint(key.split('/')):
                    h.metrics.pop(key)
                    h.failed.pop(key, None)
            if not changed.isdisjoint(h.path):
                h.failures = h.successes = h.samples = h.attempts = 0
                h.severity = h.next_probe = h.retry_after = 0.


    def remaining(self, now=None):
        now = time.monotonic() if now is None else now
        return max(0., min(STARTUP_SECONDS, STARTUP_SECONDS - (now - self.started_at)))

    def policy(self, now):
        return STARTUP if self.remaining(now) else STEADY

    def observe(self, svc, data, now):
        if not svc.status or data.get('status') != 'running':
            return False
        links = tuple(x['id'] for x in (data.get('path') or {}).get('segments', [])
                      if x.get('type') == 'link')
        if not links or links != tuple(svc.paths):
            return False  # let the event reader confirm path changes first
        level = severity(data.get('actual') or {}, svc.requirement)
        if level is None:
            return False
        policy = self.policy(now)
        h = self.records.setdefault(svc.service_id, History())
        stamp = int(data.get('tsUs') or now * 1e6)
        if stamp <= h.stamp:
            return False
        h.stamp = stamp
        if links != h.path:
            if h.path and h.failures >= 2:
                h.attempts += 1
                h.retry_after = now + policy.switch_backoff
            h.path, h.since = links, now
            h.successes = 0
            h.next_probe = 0.
            h.failures = h.samples = 0
            h.severity = 0
        h.samples += 1
        h.severity = .6 * h.severity + .4 * level
        h.failures = h.failures + 1 if level else 0
        h.successes = 0 if level else h.successes+1
        if h.successes >= 3 or now >= h.retry_after:
            h.attempts = 0
        svc.qos_meet = not level
        key = '/'.join(links)
        # End-to-end observations belong to this exact ordered route.
        actual = data.get('actual') or {}
        entry = h.metrics.setdefault(key, {})
        for name in ('avgDelayMs', 'packetLossRate', 'effBwBps', 'jitterMs', 'errPct'):
            if actual.get(name) is not None:
                value = max(0., float(actual[name]))
                entry[name] = .65 * entry.get(name, value) + .35 * value
        entry['seen'] = now
        entry['samples'] = entry.get('samples', 0) + 1
        h.metrics = {k:x for k,x in h.metrics.items() if now-x['seen'] < 240}
        entry['severity'] = h.severity
        svc.path_history = {k:dict(x, confidence=min(1., x['samples']/3) *
                                 (1-(now-x['seen'])/240)) for k,x in h.metrics.items()}
        if h.failures >= 3 or (h.failures >= 2 and h.severity >= .60):
            h.failed[key] = (now, h.severity)
        elif not level:
            h.failed.pop(key, None)
        h.failed = {k:v for k,v in h.failed.items() if now - v[0] < 240}
        svc.path_penalties = {k:v * (1 - (now-t)/240) for k,(t,v) in h.failed.items()}
        svc.stable_path = h.samples >= 2 and not h.failures and h.severity < .2
        svc.cooldown = now - h.since < policy.cooldown or h.attempts >= 2
        # Severe measured outage on a new route can bypass the normal cooldown.
        # Require two distinct samples and keep the per-path retry ceiling.
        urgent = h.failures >= 2 and h.severity >= .60 and h.attempts < 2
        if urgent:
            svc.cooldown = False
        outage = (bool(level) and (actual.get('packetsExpected') or 0) > 0
                  and actual.get('packetsRecv') == 0)
        retry = self._track_recovery(svc.service_id, key, not level, now)
        if h.switch.record(svc.service_id, key, not level, outage, now) or retry:
            return True
        if h.switch.trial is not None:
            return False
        if svc.cooldown or (not urgent and h.failures < 3) or now < h.next_probe:
            return False
        return True

    def sample(self, analyzer, client, now=None):
        with analyzer.services_lock:
            clock = time.monotonic() if now is None else now
            policy = self.policy(clock)
            ids = []
            for s in analyzer.services.values():
                if s.category != "test" or not s.status:
                    continue
                h = self.records.get(s.service_id)
                rec = self.recoveries.get(s.service_id)
                watching = (h and h.switch.trial is not None) or (rec and clock-rec['start'] < 30)
                interval = policy.unhealthy if watching or s.qos_meet is False or not s.paths else policy.healthy
                if clock - self.last_sample.get(s.service_id, -1e9) >= interval:
                    ids.append(s.service_id)
            ids.sort(key=lambda sid: (analyzer.services[sid].qos_meet is not False, sid))
        dirty = []
        review = False
        for sid in ids:
            if analyzer._qos_stop.is_set():
                return False
            try:
                self.last_sample[sid] = time.monotonic() if now is None else now
                res = client.get_json(path='/services/' + sid)
                if res.get('code') in (2001, 2002):
                    return False
                data = res.get('data') or {}
                if res.get('code') or data.get('serviceId') != sid:
                    continue
                if not data.get("tsUs") and res.get("tsUs"):
                    data = {**data, "tsUs": res["tsUs"]}
                with analyzer.services_lock:
                    svc = analyzer.services.get(sid)
                    if svc:
                        # Recover a lost pathChanged notification after two matching
                        # live reads. Re-read in the OPS graph before committing it.
                        remote = tuple(x["id"] for x in (data.get("path") or {}).get("segments", [])
                                       if x.get("type") == "link")
                        if data.get("status") == "running" and remote and remote != tuple(svc.paths):
                            if self.mismatches.get(sid) == remote and getattr(analyzer, "on_path_drift", None):
                                self.mismatches.pop(sid, None)
                                analyzer.on_path_drift(sid)
                            else:
                                self.mismatches[sid] = remote
                            continue
                        self.mismatches.pop(sid, None)
                        if self.observe(svc, data, time.monotonic() if now is None else now):
                            dirty.append(sid)
                            review |= bool(self.records[sid].switch.rollback or sid in self.recoveries)
            except Exception:
                logging.warning('QoS sample unavailable for %s', sid, exc_info=True)
        clock = time.monotonic() if now is None else now
        policy = self.policy(clock)
        # A simultaneous stop event may have removed a record during I/O.
        with analyzer.services_lock:
            dirty = [s for s in dirty if s in self.records]
            gap = 2 * policy.unhealthy if any(self.records[s].severity >= .60 for s in dirty) else policy.review
            if dirty and (review or clock - self.last_trigger >= gap):
                for sid in dirty:
                    h = self.records[sid]
                    h.next_probe = clock + (2 * policy.unhealthy if h.severity >= .60 else policy.retry_limit)
                self.last_trigger = clock
                return True
            return False

    def run(self, analyzer, client):
        while not analyzer._qos_stop.wait(1):
            if self.sample(analyzer, client) and analyzer.on_qos_changed:
                analyzer.on_qos_changed()

