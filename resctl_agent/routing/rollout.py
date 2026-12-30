"""Single-writer admission control shared by consecutive plans in one simulation."""
from collections import Counter
from concurrent.futures import Future
from dataclasses import dataclass
import logging

from config.rollout import (INITIAL_WINDOW, MIN_WINDOW, MAX_WINDOW,
                            STARTUP_INITIAL_WINDOW, STARTUP_MIN_WINDOW, STARTUP_MAX_WINDOW)
from ..data_class import CandidatePath


def directed(topo, service):
    node = service.src_node_id
    keys = set()
    for lid in service.paths:
        edge = topo.links[lid]
        nxt = edge.dst_node_id if node == edge.src_node_id else edge.src_node_id
        keys.add(topo.directed_key(lid, node, nxt))
        node = nxt
    return keys


@dataclass
class Ticket:
    path: CandidatePath
    before: tuple
    reserved: set
    demand: int
    request: str
    receipt: dict
    started: float
    work: int
    next_poll: float
    polls: int = 0
    slow: bool = False
    switch: dict | None = None
    probe: Future | None = None


class Rollout:
    def __init__(self):
        self.active: dict[str, Ticket] = {}
        self.waiting_since = {}
        self.startup = False
        self.window = INITIAL_WINDOW
        self.fast = 0
        self.seconds_per_op = None
        self.service_seconds = {}
        self.last_cut = float("-inf")
        self.retry_after = {}

    def set_phase(self, startup):
        # Do not reset the adaptive window at every replan. Outstanding tickets,
        # reservations and their reads survive both preemption and the boundary.
        if self.startup != startup:
            self.startup = startup
            self.window = STARTUP_INITIAL_WINDOW if startup else INITIAL_WINDOW
            self.fast = 0
            self.last_cut = float("-inf")

    def freeze(self, data):
        """Keep accepted but unconfirmed moves out of the next solver.

        Charge both old and requested resources once, even across a scoped
        interrupt. Only a new snapshot can spend the released bandwidth.
        """
        if not self.active:
            return data
        services = dict(data["services"])
        residual = dict(data["link_res"])
        for sid, item in self.active.items():
            svc = services.pop(sid, None)
            keys = item.reserved
            if svc is not None:
                keys = keys | directed(data["network_topo"], svc)
            demand = max(item.demand, svc.requirement.bandwidth_bps) if svc else item.demand
            for key in keys:
                residual[key] -= demand
        return {**data, "services": services, "link_res": residual}

    def congested(self, now, reason):
        self.fast = 0
        if now - self.last_cut >= 2:
            floor = STARTUP_MIN_WINDOW if self.startup else MIN_WINDOW
            self.window = max(floor, (self.window + 1) // 2)
            self.last_cut = now
            logging.info("WINDOW slots=%d cause=%s", self.window, reason)

    def completed(self, item, now, sid=None):
        elapsed = max(.01, now - item.started)
        if sid is not None:
            typical_s = self.service_seconds.get(sid, elapsed)
            self.service_seconds[sid] = .6 * typical_s + .4 * elapsed
        per_op = elapsed / max(1, item.work)
        typical = self.seconds_per_op or per_op
        self.seconds_per_op = .8 * typical + .2 * per_op
        if item.slow or elapsed >= 15 or (elapsed >= 5 and per_op > 1.8 * typical):
            if not item.slow:
                self.congested(now, "latency")
            return
        if elapsed < 8 and now - self.last_cut > 5:
            self.fast += 1
            ceiling = STARTUP_MAX_WINDOW if self.startup else MAX_WINDOW
            if self.fast >= self.window and self.window < ceiling:
                self.window += 1
                self.fast = 0
                logging.info("WINDOW slots=%d cause=fast_confirmations", self.window)
        else:
            self.fast = 0


class Moves:
    """Keep the live load separate from the final plan, in directed bit/s."""

    def __init__(self, state, routes, work, rollout, now):
        self.topo = state["network_topo"]
        self.cap = state["link_res"]  # already excludes background and frozen services
        self.services = state["services"]
        self.impacts = state.get("impacts") or {}
        self.old, self.new, self.demand = {}, {}, {}
        self.work, self.rollout = work, rollout
        self.used, self.final = Counter(), Counter()
        self.broken = set()
        self.decisions = {}
        self.blocked_by = None
        for sid, svc in self.services.items():
            if not svc.status:
                continue
            old = self.old[sid] = directed(self.topo, svc)
            need = self.demand[sid] = svc.requirement.bandwidth_bps
            new = self.new[sid] = set(routes[sid].resource_ids) if sid in routes else old
            for k in old:
                self.used[k] += need
            for k in new:
                self.final[k] += need
            if not svc.paths or any(self.down(lid) for lid in svc.paths):
                self.broken.add(sid)
            if sid in routes and tuple(svc.paths) != routes[sid].link_ids:
                rollout.waiting_since.setdefault(sid, now)
            else:
                rollout.waiting_since.pop(sid, None)

    def down(self, lid):
        e = self.topo.links[lid]
        return not e.up or not all(self.topo.nodes[n].online for n in (e.src_node_id, e.dst_node_id))

    def reserve(self, sid):
        for k in self.new[sid] - self.old[sid]:
            self.used[k] += self.demand[sid]

    def release(self, sid):
        for k in self.old[sid] - self.new[sid]:
            self.used[k] -= self.demand[sid]

    def seconds(self, sid):
        estimate = self.work[sid] * (self.rollout.seconds_per_op or .1)
        measured = self.rollout.service_seconds.get(sid, estimate)
        return max(.25, .5*estimate + .5*measured)

    def urgency(self, sid):
        if sid in self.decisions:
            return self.decisions[sid].tier
        if sid in self.broken:
            return 0 if self.services[sid].paths else 1
        return 2 if sid in self.impacts or self.services[sid].qos_meet is False else 4

    def choose(self, pending, now, fallback):
        # A blocked consumer delegates urgency to a feasible release move,
        # including a chain of releases. Cycles without spare capacity wait.
        missing, producers = {}, {}
        for sid in pending:
            need = self.demand[sid]
            missing[sid] = set()
            for k in self.new[sid] - self.old[sid]:
                limit = self.cap[k]
                # Preserve the existing best-effort fallback for a disconnected
                # flow, but never exceed its planner-approved final load.
                if sid in fallback and sid in self.broken and not self.impacts:
                    limit = max(limit, self.final[k])
                if self.used[k] + need > limit:
                    missing[sid].add(k)
            for k in self.old[sid] - self.new[sid]:
                producers.setdefault(k, set()).add(sid)
        urgency = {sid: self.urgency(sid) for sid in pending}
        inherited = set()
        stack = list(pending)
        while stack:
            consumer = stack.pop()
            for key in missing[consumer]:
                for donor in producers.get(key, ()):
                    inherited.add(donor)
                    if urgency[donor] > urgency[consumer]:
                        urgency[donor] = urgency[consumer]
                        stack.append(donor)

        def rank(sid):
            svc = self.services[sid]
            hist = (svc.path_history or {}).get("/".join(svc.paths), {})
            deficit = 1. if sid in self.broken else max(.1, hist.get("severity", 0.))
            if svc.qos_meet is False:
                deficit = max(.4, deficit)
            age = max(0., now - self.rollout.waiting_since[sid])
            # Estimate installation time from switch operations, then calibrate
            # with completions. Waiting increases priority within the same tier.
            seconds = self.seconds(sid)
            efficiency = svc.priority * deficit * (1 + age / 30.) / seconds
            relief = sum(min(self.demand[sid], max(0, self.used[k] - self.cap[k]))
                         for k in self.old[sid] - self.new[sid])
            return urgency[sid], sid not in inherited, -efficiency, -relief, sid

        ready = [sid for sid in pending if not missing[sid] and
                 now >= self.rollout.retry_after.get(sid, 0)]
        if not ready:
            self.blocked_by = 'capacity' if all(missing.values()) else 'backoff'
            return None
        sid = min(ready, key=rank)
        # Keep one slot for P0/P1 emergencies or their release dependencies.
        limit = self.rollout.window - int(urgency[sid] > 1)
        if len(self.rollout.active) >= limit:
            self.blocked_by = 'window'
            return None
        self.blocked_by = None
        return sid
