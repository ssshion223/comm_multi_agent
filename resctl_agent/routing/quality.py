"""Capacity-aware route refinement. All resources are directional, in bits/s."""
from collections import defaultdict
from math import fsum
from .switch_guard import SwitchGuard


class Quality:
    def __init__(self, state):
        self.guard = SwitchGuard(state)
        self.services = state['services']
        self.residual = state['link_res']
        self.capacity = {lid: max(1, e.link_qos.bandwidth_bps)
                         for lid, e in state['network_topo'].links.items()}
        self.topology = state['network_topo']
        self._tight = {}
        self.risk = defaultdict(float)
        self.installed = defaultdict(float)
        for s in self.services.values():
            if not s.status:
                continue
            for key in self._keys(s.src_node_id, s.paths):
                self.installed[key] += s.requirement.bandwidth_bps
            for path, penalty in (s.path_penalties or {}).items():
                for key in self._keys(s.src_node_id, path.split('/')):
                    self.risk[key] = max(self.risk[key], penalty)

    def _keys(self, node, links):
        for lid in links:
            edge = self.topology.links.get(lid)
            if edge is None or node not in (edge.src_node_id, edge.dst_node_id):
                return
            nxt = edge.dst_node_id if node == edge.src_node_id else edge.src_node_id
            yield self.topology.directed_key(lid, node, nxt)
            node = nxt

    def _pressured(self, s):
        if s.service_id not in self._tight:
            self._tight[s.service_id] = {
                key for key in self._keys(s.src_node_id, s.paths)
                if self.residual[key] < 1.10 * self.installed[key]
            }
        return self._tight[s.service_id]

    def estimate(self, sid, path, loads=None):
        """loads includes this trial's demand. None means replace installed path."""
        service = self.services[sid]
        need = service.requirement.bandwidth_bps
        installed = set(self._keys(service.src_node_id, service.paths)) if loads is None else ()
        queue_ms, available, peak = 0., float('inf'), 0.
        for rid in path.resource_ids:
            cap = self.capacity[rid[4:]]
            used = (self.installed[rid] - (need if rid in installed else 0)
                    if loads is None else max(0., loads.get(rid,0) - need))
            free = self.residual[rid] - used
            available = min(available, max(0.,free))
            util = max(0., 1 + (need-free)/cap)
            peak = max(peak, util)
            # M/D/1 approximation with 1200-byte packets, capped near saturation.
            queue_ms += min(250., 9_600_000 / cap * util / (2*max(.01,1-util)))
        hist = (service.path_history or {}).get('/'.join(path.link_ids), {})
        weight = .55 * hist.get('confidence',0.)
        base = path.qos
        delay = base.delay_ms + queue_ms
        delay += weight * (max(base.delay_ms, hist.get('avgDelayMs',delay))-delay)
        loss = base.packet_loss_rate
        loss += weight * (hist.get('packetLossRate',loss)-loss)
        return delay, available, loss, peak

    def dynamic_score(self, sid, path, loads=None):
        target = self.services[sid].requirement
        delay, free, loss, peak = self.estimate(sid, path, loads)
        return (min(2., delay / max(target.delay_ms, 1.))
                + .4 * min(2., loss / max(target.packet_loss_rate,1e-9))
                + .25 * min(2., target.bandwidth_bps / max(free,1.))
                + max(0., peak-.8)**2)

    def cost(self, sid, path, loads):
        s = self.services[sid]
        r = s.requirement
        q = path.qos
        stress = []
        for key in path.resource_ids:
            lid = key[4:]
            cap = self.capacity[lid]
            u = max(0., 1 + (loads.get(key, 0) - self.residual[key]) / cap)
            # Rising marginal cost before saturation; don't let an unavoidable
            # access bottleneck erase the cost of every downstream hop.
            stress.append(.18*u**2 + 3*max(0., u-.70)**2 + .12*self.risk[key])
        risk = .55*max(stress, default=0.) + .45*sum(stress)
        # Measured queueing consumes the available delay budget first.
        # Optimize end-to-end delay headroom, not just hop count.
        static = (2*q.delay_ms/max(r.delay_ms, 1) + .2*q.jitter_ms/max(r.jitter_ms, .01)
                  + .3*q.packet_loss_rate/max(r.packet_loss_rate, 1e-10)
                  + .2*q.ber/max(r.ber, 1e-12))
        failed = (s.path_penalties or {}).get('/'.join(path.link_ids), 0.)
        switch = 0.
        if s.paths and tuple(s.paths) != path.link_ids:
            switch = .18 + .55*s.stable_path + 1.5*s.cooldown
            switch += self.guard.bias(sid, path)
            # A shared last-mile failure cannot be solved by changing only
            # healthy transit hops. Penalize moving away from the incumbent
            # if it keeps every stressed hop with no estimated relief.
            if s.path_penalties and '/'.join(s.paths) in s.path_penalties:
                old = self._pressured(s)
                if old and old.issubset(path.resource_ids):
                    # The exact-route sample includes queueing on common hops.
                    # Do not reward an unobserved parallel path for that alone.
                    switch += 1.6
        # Use measured deficits only for this exact, ordered path. Avoid
        # confusing application goodput with the physical link rate.
        hist = (s.path_history or {}).get("/".join(path.link_ids), {})
        confidence = hist.get("confidence", 0.)
        measured = 0.
        for metric, limit in [("avgDelayMs", r.delay_ms + 1), ("jitterMs", r.jitter_ms),
                              ("packetLossRate", r.packet_loss_rate)]:
            if metric in hist:
                measured += min(1., max(0., hist[metric] / max(limit, 1e-9) - 1))
        if "effBwBps" in hist and s.qos_meet is False:
            measured += max(0., 1 - hist["effBwBps"] / max(1., r.bandwidth_bps))
        # Retain the incumbent for noisy isolated samples. Prefer headroom on
        # video loss and voice jitter when alternative routes are comparable.
        if failed:
            risk += .55 * confidence * min(2., measured)
        if s.service_type == "video":
            risk += .25 * q.packet_loss_rate / max(r.packet_loss_rate, 1e-9)
        elif s.service_type == "voice":
            risk += .22 * q.jitter_ms / max(r.jitter_ms, .01)
        return s.priority * (risk + .5*static + .012*len(stress) + .48*failed + switch
                             + .35*self.dynamic_score(sid, path, loads))

    def refine(self, accepted, candidates):
        """Keep all admitted services. Evaluate impact on co-users of each hop."""
        chosen = dict(accepted)
        demand = {k:self.services[k].requirement.bandwidth_bps for k in chosen}
        loads = defaultdict(float)
        for sid,p in chosen.items():
            for key in p.resource_ids:
                loads[key] += demand[sid]
        # Only co-users of edges whose directional load changes can change
        # their cost. Keep the exact same whole-network objective.
        users = defaultdict(set)
        for sid, path in chosen.items():
            for key in path.resource_ids:
                users[key].add(sid)
        costs = {sid: self.cost(sid, p, loads) for sid, p in chosen.items()}
        def feasible(sid,p,base):
            return all(base.get(k,0) + demand[sid] <= self.residual[k] for k in p.resource_ids)
        def rank(sid,p,base):
            trial = dict(base)
            for k in p.resource_ids:
                trial[k] = trial.get(k,0) + demand[sid]
            return self.cost(sid,p,trial), p.link_ids
        options = {c.service.service_id:c.paths for c in candidates}
        before = best = fsum(costs.values())
        order = sorted(chosen, key=lambda k:(-self.services[k].priority, -demand[k], k))
        moves = 0
        for _ in range(4):
            changed = False
            for sid in order:
                old = chosen[sid]
                base = dict(loads)
                for k in old.resource_ids:
                    base[k] -= demand[sid]
                eligible = (p for p in options[sid] if feasible(sid,p,base))
                ranked = sorted(eligible, key=lambda p:rank(sid,p,base))
                shortlist = ranked[:12]
                current = tuple(self.services[sid].paths)
                target = (self.services[sid].switch_info or {}).get('rollback')
                shortlist.extend(p for p in ranked[12:] if p.link_ids == current
                                 or (target and '/'.join(p.link_ids) == target))
                if self.guard.hot[sid] and self.services[sid].qos_meet is False:
                    bypass = next((p for p in ranked if self.guard.hot[sid].isdisjoint(p.resource_ids)), None)
                    if bypass and bypass not in shortlist:
                        shortlist.append(bypass)
                for p in shortlist:
                    if p.link_ids == old.link_ids:
                        continue
                    trial = dict(base)
                    for k in p.resource_ids:
                        trial[k] = trial.get(k,0) + demand[sid]
                    prev_keys = set(chosen[sid].resource_ids)
                    new_keys = set(p.resource_ids)
                    changed_users = {sid}
                    for k in prev_keys ^ new_keys:
                        changed_users.update(users[k])
                    revised = {s: self.cost(s, p if s == sid else chosen[s], trial)
                               for s in changed_users}
                    value = fsum(revised.get(s, costs[s]) for s in chosen)
                    if value + 1e-7 < best:
                        for k in prev_keys - new_keys:
                            users[k].remove(sid)
                        for k in new_keys - prev_keys:
                            users[k].add(sid)
                        costs.update(revised)
                        best, chosen[sid], loads = value, p, trial
                        changed = True
                moves += chosen[sid] != old
            if not changed:
                break
        return chosen, {k:v for k,v in loads.items() if v}, {
            'quality_cost_before': before, 'quality_cost_after': best,
            'quality_moves': moves, 'secondary_objectives_optimal': False,
            'status':'quality_refined'}

