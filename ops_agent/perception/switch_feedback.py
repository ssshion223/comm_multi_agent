"""Per-service receiver evidence. Only the OPS process owns the observation clock."""
from collections import deque
from dataclasses import dataclass, field
import logging

from config.rollout import (FAILED_HOLDS, MIN_SAMPLES, OBSERVE_MAX, OBSERVE_MIN,
                            RATE_DROP, ROLLBACK_TTL, SWITCH_SETTLE)


@dataclass
class SwitchFeedback:
    path: str = ""
    samples: deque = field(default_factory=lambda: deque(maxlen=64))
    # Count unsuccessful visits, never the individual samples of one visit.
    failed: dict = field(default_factory=dict)
    rolled: set = field(default_factory=set)
    trial: dict | None = None
    rollback: str = ""
    rollback_until: float = 0.
    last_request: str = ""
    counted: bool = False

    def _visit(self, path):
        if self.path != path:
            self.samples.clear()
            self.path = path
            self.counted = False
            self.trial = None
            self.rollback = ""

    def _fail(self, key, now):
        count = self.failed.get(key, (0, 0))[0] + 1
        self.failed[key] = count, now + FAILED_HOLDS[min(count, len(FAILED_HOLDS)) - 1]

    def installed(self, sid, change, now):
        info = change['switch']
        if self.last_request == info['request']:
            return
        self.last_request = info['request']
        old, new = '/'.join(change['before']), '/'.join(change['after'])
        if info['reason'] == 'rollback':
            self.rolled.add(tuple(sorted((old, new))))
        # A path echo may have arrived before the accepted batch finished.
        self._visit(new)
        self.rollback = ""
        if info['prior_bad'] and old and not info['counted']:
            self._fail(old, now)
        self.trial = dict(info, old=old, start=now-info['age'])
        self._evaluate(sid, now)

    def record(self, sid, key, ok, outage, now):
        self._visit(key)
        self.samples.append((now, ok, outage))
        if ok:
            self.rollback = ""
        if len(self.samples) >= MIN_SAMPLES and all(x[1] for x in list(self.samples)[-MIN_SAMPLES:]):
            self.failed.pop(key, None)
            self.counted = False
        return self._evaluate(sid, now)

    def _evaluate(self, sid, now):
        trial = self.trial
        if trial is None:
            return False
        begin = trial['start'] + SWITCH_SETTLE
        post = [ok for t, ok, _ in self.samples if begin <= t <= begin + OBSERVE_MAX]
        if now < begin + OBSERVE_MIN:
            return False
        if len(post) < MIN_SAMPLES:
            if now >= begin + OBSERVE_MAX:
                logging.info("SWITCH_RESULT service=%s request=%s insufficient samples=%d",
                             sid, trial['request'], len(post))
                self.trial = None
            return False
        rate = sum(post)/len(post)
        failing = not any(post[-MIN_SAMPLES:])
        drop = trial['n'] >= MIN_SAMPLES and trial['rate'] - rate >= RATE_DROP - 1e-9
        pair = tuple(sorted((trial['old'], self.path)))
        if failing:
            self._fail(self.path, now)
            self.counted = True
            if (drop and trial['rate'] >= .5 and trial['can_return'] and trial['old']
                    and pair not in self.rolled and trial['reason'] != 'rollback'):
                self.rollback = trial['old']
                self.rollback_until = now + ROLLBACK_TTL
        logging.info("SWITCH_RESULT service=%s request=%s pre=%.3f/%d post=%.3f/%d "
                     "failed=%s rollback_candidate=%s", sid, trial['request'], trial['rate'],
                     trial['n'], rate, len(post), failing, self.rollback or '-')
        self.trial = None
        return failing

    def snapshot(self, sid, path, now):
        self._visit(path)
        self._evaluate(sid, now)
        recent = [(ok, outage) for t, ok, outage in self.samples if 0 <= now-t <= OBSERVE_MAX]
        n = len(recent)
        misses = n >= MIN_SAMPLES and not any(ok for ok, _ in recent[-MIN_SAMPLES:])
        return dict(n=n, rate=sum(ok for ok, _ in recent)/max(1, n), prior_bad=misses,
                    outage=len(recent) >= 2 and all(x[1] for x in recent[-2:]),
                    watching=self.trial is not None, counted=self.counted, tried=sorted(self.failed),
                    blocked={k: round(end-now, 2) for k, (_, end) in self.failed.items() if end > now},
                    rollback=self.rollback if now < self.rollback_until and misses else "")

    def reset_links(self, changed, improved):
        def touches(path, keys):
            return not keys.isdisjoint(path.split('/'))
        for path in list(self.failed):
            if touches(path, improved):
                self.failed.pop(path)
        if touches(self.path, changed):
            self.samples.clear()
            self.counted = False
            self.trial = None
            self.rollback = ""
        if self.trial and touches(self.trial['old'], changed):
            self.trial['can_return'] = False
        if self.rollback and touches(self.rollback, changed):
            self.rollback = ""
