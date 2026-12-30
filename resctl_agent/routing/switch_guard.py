"""Choose a useful change first, then guard the actual migration, including fallback."""
from collections import Counter
from dataclasses import dataclass, replace
import logging
from math import hypot, prod

from config.rollout import MIN_GAIN
from .rollout import directed
from .access import allowed_link


@dataclass(frozen=True)
class Decision:
    send: bool
    tier: int
    reason: str
    gain: float = 0.
    minimum: float = 0.


def threshold(seconds):
    if seconds <= 5:
        return MIN_GAIN
    if seconds <= 10:
        return MIN_GAIN + .05
    return MIN_GAIN + (.10 if seconds <= 15 else .15)


def ratios(svc, actual):
    """A ratio above one means the measured constraint is violated."""
    r = svc.requirement
    limits = dict(avgDelayMs=r.delay_ms + 1., jitterMs=r.jitter_ms,
                  packetLossRate=r.packet_loss_rate, errPct=100*r.ber)
    result = {k: actual[k]/max(limit, 1e-12) for k, limit in limits.items()
              if actual.get(k) is not None}
    if actual.get('effBwBps') is not None:
        result['effBwBps'] = r.bandwidth_bps/max(actual['effBwBps'], 1.)
    return result


class SwitchGuard:
    """Snapshot-local. No simulator calls, future events or evaluator inputs."""
    def __init__(self, state):
        self.topo = state['network_topo']
        self.services = state['services']
        self.cap = state['link_res']
        self.old, self.metric, self.measured = {}, {}, {}
        self.used, users, failures = Counter(), Counter(), Counter()
        self.hot, self.cache = {}, {}
        self.impacts = state.get('impacts') or {}
        for sid, s in self.services.items():
            if not s.status:
                continue
            keys = self.old[sid] = directed(self.topo, s)
            hist = (s.path_history or {}).get('/'.join(s.paths), {})
            values = ratios(s, hist)
            metric = max(values, key=values.get, default=None)
            if s.qos_meet is not False or not metric or values[metric] <= 1:
                metric = None
            self.metric[sid] = metric
            self.measured[sid] = values.get(metric, 1.)
            for key in keys:
                users[key] += 1
                self.used[key] += s.requirement.bandwidth_bps
                if metric and (s.switch_info or {}).get('prior_bad'):
                    failures[key, metric] += 1
        for sid, keys in self.old.items():
            # Shared symptoms are evidence, not proof. Never mix opposite directions.
            self.hot[sid] = {k for k in keys if self.used[k] > .90*self.cap[k] or
                             failures[k, self.metric[sid]] >= max(2, .6*users[k])}

            # A common transit hop in multiple failed visits is a suspect.
            # Mandatory endpoint access cannot be diversified by this planner.
            s = self.services[sid]
            bad = (s.switch_info or {}).get('tried', [])
            alternate = [set(p.split('/')) for p in bad if p != '/'.join(s.paths)]
            if s.paths and alternate and (s.switch_info or {}).get('prior_bad'):
                common = set.intersection(*alternate)
                self.hot[sid].update(k for k in keys if k[4:] in common and
                                     k[4:] not in (s.paths[0], s.paths[-1]))

    def violates_static(self, s):
        # Physical admission ignores other users. A transient capacity shortage
        # on a shared hop is handled by the directional load scheduler instead.
        q = [self.topo.links[lid].link_qos for lid in s.paths]
        req = s.requirement
        return (any(not allowed_link(self.topo, s, lid) for lid in s.paths)
                or sum(x.delay_ms for x in q) > req.delay_ms + 1.
                or hypot(*(x.jitter_ms for x in q)) > req.jitter_ms + 1e-9
                or min(x.bandwidth_bps for x in q) < req.bandwidth_bps
                or sum(x.ber for x in q) > req.ber + 1e-12
                or 1 - prod(1 - x.packet_loss_rate for x in q) > req.packet_loss_rate + 1e-9)

    @staticmethod
    def restored(s, path):
        info = s.switch_info or {}
        return (info.get('prior_bad') and '/'.join(path.link_ids) not in info.get('tried', [])
                and bool((set(path.link_ids) - set(s.paths)).intersection(info.get('reopened', []))))

    def _nominal(self, sid, keys):
        """Use the same link and load model for both sides of the comparison."""
        demand = self.services[sid].requirement.bandwidth_bps
        links = [self.topo.links[k[4:]].link_qos for k in keys]
        metric = self.metric[sid]
        if metric == 'errPct':
            return 100 * sum(q.ber for q in links)
        if metric == 'packetLossRate':
            return 1 - prod(1-q.packet_loss_rate for q in links)
        if metric == 'jitterMs':
            return hypot(*(q.jitter_ms for q in links))
        delay, free = 0., float('inf')
        for k in keys:
            q = self.topo.links[k[4:]].link_qos
            capacity = max(1, q.bandwidth_bps)
            available = self.cap[k] - self.used[k] + (demand if k in self.old[sid] else 0)
            free = min(free, available)
            load = max(0., 1 + (demand-available)/capacity)
            delay += q.delay_ms + min(250., 9_600_000 / capacity * load / (2*max(.01, 1-load)))
        return max(1., free) if metric == 'effBwBps' else delay

    def compare(self, sid, path):
        """Estimate improvement of the dominant violation, not a competition score."""
        key = sid, path.link_ids
        if key not in self.cache:
            s = self.services[sid]
            metric = self.metric[sid]
            before = self.measured[sid]
            previous = (s.path_history or {}).get('/'.join(path.link_ids), {})
            new = set(path.resource_ids)
            avoided = self.hot[sid] - new
            known = previous.get('confidence', 0) >= .35 and metric in previous
            gain = 0.
            if known:
                gain = 1 - ratios(s, previous)[metric]/before
            elif metric and self.old[sid]:
                old = self._nominal(sid, self.old[sid])
                trial = self._nominal(sid, new)
                if metric == 'effBwBps':
                    gain = 1 - old/max(trial, 1.)
                else:
                    # Preserve unexplained receiver delay common to the two paths.
                    old_ratio = ratios(s, {metric: old})[metric]
                    trial_ratio = ratios(s, {metric: trial})[metric]
                    gain = (old_ratio-trial_ratio)/max(before, old_ratio, 1.)
            gain = max(-1., min(1., gain))
            cleared = bool(metric and gain > 0 and before*(1-gain) <= 1. + 1e-9)
            self.cache[key] = gain, cleared, bool(avoided)
        return self.cache[key]

    def bias(self, sid, path):
        """Soft preference inside the existing capacity-constrained solver."""
        s = self.services[sid]
        info = s.switch_info or {}
        name = '/'.join(path.link_ids)
        if not s.paths or tuple(s.paths) == path.link_ids:
            return 0.
        if name in info.get('blocked', {}):
            return 12.
        if name == info.get('rollback') and s.qos_meet is False:
            return -10.
        if info.get('watching') or s.qos_meet is True:
            return 3.
        if s.qos_meet is not False:
            return 0.
        gain, cleared, avoids = self.compare(sid, path)
        repeated = info.get('prior_bad')
        penalty = 1.2 if self.hot[sid] and not avoids and not cleared else 0.
        if self.restored(s, path) and (avoids or not self.hot[sid]) and gain >= -.05:
            penalty -= 2.5
        elif repeated and name not in (s.path_history or {}) and (avoids or not self.hot[sid]):
            penalty -= .55
        return penalty - 3.*gain - 1.5*cleared - 1.2*avoids

    def decide(self, sid, path, seconds, broken):
        s = self.services[sid]
        info = s.switch_info or {}
        name = '/'.join(path.link_ids)
        if not s.paths:
            return Decision(True, 1, 'new_service')
        if broken:
            return Decision(True, 0, 'broken_path')
        if name in info.get('blocked', {}):
            return Decision(False, 2, 'failed_path')
        if name == info.get('rollback') and s.qos_meet is False:
            return Decision(True, 2, 'rollback')
        if self.violates_static(s):
            return Decision(True, 2, 'static_violation')
        if info.get('passive_wait'):
            return Decision(False, 2, 'check_self_recovery')
        if info.get('watching'):
            return Decision(False, 2, 'observing')
        if info.get('outage'):
            if name in info.get('tried', ()) and not self.compare(sid, path)[1]:
                return Decision(False, 1, 'wait_for_change')
            return Decision(True, 1, 'no_reception')
        if s.qos_meet is True or s.stable_path:
            return Decision(False, 4, 'healthy')
        if s.qos_meet is None and name in info.get('recovery_paths', ()) and not self.hot[sid]:
            return Decision(False, 4, 'await_feedback')
        if s.qos_meet is None:
            # Keep the original first assignment when no receiver data exists.
            return Decision(not s.cooldown, 4, 'initial_plan' if not s.cooldown else 'settling')
        if not info and not s.path_history and not s.cooldown:
            return Decision(True, 2, 'initial_unhealthy')
        if info and not (info.get('prior_bad') or info.get('severe')) and sid not in self.impacts:
            return Decision(False, 2, 'need_samples')
        gain, cleared, avoids = self.compare(sid, path)
        minimum = threshold(seconds)
        if cleared or gain >= minimum:
            return Decision(True, 2, 'constraint_met' if cleared else 'target_gain', gain, minimum)
        if self.restored(s, path) and (avoids or not self.hot[sid]) and gain >= -.05:
            return Decision(True, 2, 'restored_corridor', gain, minimum)
        if self.hot[sid] and not avoids:
            return Decision(False, 2, 'shared_bottleneck', gain, minimum)
        # A different transit corridor can reveal an unmodelled problem.
        # Require persistent failure and a genuinely different untried route.
        new = set(path.resource_ids)
        old = self.old[sid]
        diverse = len(old-new) >= max(2, len(old)*.35)
        novel = name not in (s.path_history or {}) and name not in info.get('tried', [])
        if (info.get('prior_bad') and novel and not s.cooldown and gain >= -.02
                and (avoids or (diverse and seconds <= 15))):
            return Decision(True, 2, 'explore', gain, minimum)
        return Decision(False, 2, 'low_gain', gain, minimum)

    def admit(self, pending, routes, moves):
        """Keep dependencies feasible if the guard holds an incumbent in place."""
        decisions = {sid: self.decide(sid, routes[sid], moves.seconds(sid), sid in moves.broken)
                     for sid in pending}
        projected = moves.used.copy()
        consumers = set()

        def apply(sid):
            for k in moves.old[sid] - moves.new[sid]:
                projected[k] -= moves.demand[sid]
            for k in moves.new[sid] - moves.old[sid]:
                projected[k] += moves.demand[sid]
                consumers.add(k)

        for sid, decision in decisions.items():
            if decision.send:
                apply(sid)
        # Reopen only moves needed to release a resource. Propagate through chains.
        # The live-load scheduler still waits for actual installation of each donor.
        while True:
            donors = []
            for sid, decision in decisions.items():
                # An ended measurement window with missing telemetry must
                # not pin an incumbent on an overloaded link indefinitely.
                if decision.send or decision.reason not in (
                        'healthy', 'low_gain', 'need_samples', 'settling'):
                    continue
                freed = moves.old[sid] - moves.new[sid]
                benefit = sum(min(moves.demand[sid], max(0, projected[k]-moves.cap[k]))
                              for k in freed if k in consumers or moves.used[k] > moves.cap[k])
                if benefit > 0:
                    donors.append((-benefit/moves.seconds(sid), sid))
            if not donors:
                break
            _, sid = min(donors)
            decisions[sid] = replace(decisions[sid], send=True, tier=3, reason='release_capacity')
            apply(sid)
        # A veto must not increase the fallback planner's overload allowance.
        moves.final &= projected
        moves.decisions = decisions
        for sid in sorted(pending):
            d = decisions[sid]
            logging.info("SWITCH_DECISION service=%s action=%s tier=P%d reason=%s metric=%s "
                         "gain=%.3f minimum=%.3f install_est_s=%.2f hot=%s before=%s after=%s",
                         sid, 'queue' if d.send else 'hold', d.tier, d.reason, self.metric[sid],
                         d.gain, d.minimum, moves.seconds(sid), sorted(self.hot[sid]),
                         self.services[sid].paths, routes[sid].link_ids)
        return {sid for sid, d in decisions.items() if d.send}
