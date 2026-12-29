"""Maximize estimated QoS contribution, then improve estimated media quality.

Link bandwidth is the residual capacity available before this planning batch.
"""
import logging
from itertools import combinations
from math import fsum, prod

from ..data_class import CandidateResult, PlanningResult, RoutingState, FallbackPlanningResult
from .qos_weight import SCALE, qos_units
from .media_quality import media_quality, SWITCH_LOSS


class RoutePlanner:
    """Select protected routes using directional resources, without topology or I/O."""

    def __init__(self, link_res):
        self.capacity = {rid: max(0, value) for rid, value in link_res.items()}

    def plan(self, state: RoutingState) -> dict:
        """LangGraph node: no candidate generation or fallback calls."""
        candidates = state['candidates']
        result = self._plan(candidates)
        return {'planning_result': result, 'all_routes': dict(result.accepted),
                'fallback_result': FallbackPlanningResult(solver_info={'method': 'not_required'})}

    def _plan(self, candidates: list[CandidateResult]) -> PlanningResult:
        weights = {c.service.service_id: qos_units(c.service) for c in candidates}
        best, info = self._select_routes(candidates, weights)
        # Keep the previous solution as a floor if extra paths change greedy orders.
        updated = []
        expanded = False
        for c in candidates:
            p = c.current
            if (p and p not in c.paths and
                    all(self.capacity[r] >= c.service.requirement.bandwidth_bps for r in p.resource_ids)):
                c = CandidateResult(c.service, [*c.paths, p], p)
                expanded = True
            updated.append(c)
        if expanded:
            candidates = updated
            trial, details = self._select_routes(candidates, weights)
            if details['qos_units_sum'] >= info['qos_units_sum']:
                best, info = trial, details
            else:
                info['qos_units_upper_bound'] = details['qos_units_upper_bound']
        if best:
            best, info = self._media_pass(candidates, best, info, weights)
        else:
            logging.info("Route initial combination=none")
        info['priority_sum'] = sum(c.service.priority for c in candidates if c.service.service_id in best)
        info['weighted_qos'] = info.pop('qos_units_sum') / SCALE
        info['weighted_qos_upper_bound'] = info.pop('qos_units_upper_bound') / SCALE
        result = PlanningResult(accepted=best, solver_info=info)
        for c in candidates:
            sid = c.service.service_id
            if sid not in best:
                result.rejected[sid] = "no_qos_feasible_path" if not c.paths else "resource_conflict"
            else:
                for lid in best[sid].resource_ids:
                    result.link_load_bps[lid] = result.link_load_bps.get(lid, 0) + c.service.requirement.bandwidth_bps
        return result

    def _select_routes(self, candidates, weights):
        active = {c.service.service_id: c for c in candidates if c.paths}
        capacity = self.capacity
        users = {}
        for sid, c in active.items():
            for lid in set().union(*(set(p.resource_ids) for p in c.paths)):
                users.setdefault(lid, set()).add(sid)
        pressure = {lid: sum(active[s].service.requirement.bandwidth_bps for s in ids) / capacity[lid]
                    if capacity[lid] else float('inf') for lid, ids in users.items()}
        contested = {lid for lid, p in pressure.items() if p > 1}
        def objective(chosen):
            return (sum(weights[s] for s in chosen),
                    -fsum(p.resource_cost for p in chosen.values()),
                    fsum(p.score for p in chosen.values()))

        def loads_of(chosen):
            loads = {}
            for sid, path in chosen.items():
                for lid in path.resource_ids:
                    loads[lid] = loads.get(lid, 0) + active[sid].service.requirement.bandwidth_bps
            return loads

        path_orders = {}
        for sid, c in active.items():
            path_orders[sid] = (
                sorted(c.paths, key=lambda p: (p.resource_cost, -p.score, p.link_ids)),
                sorted(c.paths, key=lambda p: (
                    sum(pressure[lid] for lid in p.resource_ids if lid in contested),
                    p.resource_cost, -p.score, p.link_ids)),
            )

        def add(chosen, sid, mode=0):
            loads = loads_of(chosen)
            c = active[sid]
            for path in path_orders[sid][mode]:
                if all(loads.get(lid, 0) + c.service.requirement.bandwidth_bps <= capacity[lid]
                       for lid in path.resource_ids):
                    trial = {**chosen, sid: path}
                    if objective(trial) > objective(chosen):
                        return trial
            return chosen

        def demand(sid):
            return active[sid].service.requirement.bandwidth_bps

        def density(sid):
            d = demand(sid)
            return weights[sid] / d if d else float('inf')

        if not contested:
            logging.info("QoS baseline initial combination=independent-cost")
            # No link can overload even if every possible user selects it. The
            # lexicographic optimum separates into independent per-service choices.
            best = {}
            for sid in sorted(active):
                best = add(best, sid)
            return best, {'method': 'independent_capacity_safe_optimum',
                          'status': 'optimal_within_candidate_set',
                          'candidate_count': sum(len(c.paths) for c in candidates),
                          'contested_link_count': 0, 'qos_units_sum': objective(best)[0],
                          'qos_units_upper_bound': objective(best)[0], 'qos_optimal': True,
                          'secondary_objectives_optimal': True}

        orders = [
            sorted(active, key=lambda s: (-weights[s], len(active[s].paths), demand(s), s)),
            sorted(active, key=lambda s: (-density(s), len(active[s].paths), s)),
            sorted(active, key=lambda s: (len(active[s].paths), -weights[s], s)),
            sorted(active, key=lambda s: (demand(s), -weights[s], s)),
        ]
        best = {}
        seed = None
        for label, order in zip(('priority', 'density', 'count', 'bandwidth'), orders):
            for mode in range(len(next(iter(path_orders.values()), ()))):
                chosen = {}
                for sid in order:
                    chosen = add(chosen, sid, mode)
                if objective(chosen) > objective(best):
                    best = chosen
                    seed = label + ('/legacy-cost' if mode == 0 else '/legacy-pressure')
        logging.info("QoS baseline initial combination=%s", seed)

        # Compare work estimates derived entirely from this input. Small search spaces
        # are cheaper to solve exactly than to inspect all local-exchange neighbours.
        candidate_count = sum(len(c.paths) for c in active.values())
        combinations_count = prod(len(c.paths) + 1 for c in active.values())
        local_work = candidate_count * len(active) * (len(active) + candidate_count)
        if combinations_count <= local_work or not active:
            order = orders[0]
            chosen, loads = {}, {}
            suffix = [0] * (len(order) + 1)
            for i in range(len(order)-1, -1, -1):
                suffix[i] = suffix[i+1] + weights[order[i]]

            def search(i, units):
                nonlocal best
                if units + suffix[i] < objective(best)[0]:
                    return
                if i == len(order):
                    if objective(chosen) > objective(best):
                        best = dict(chosen)
                    return
                sid = order[i]
                for path in path_orders[sid][0]:
                    if any(loads.get(lid, 0) + demand(sid) > capacity[lid] for lid in path.resource_ids):
                        continue
                    chosen[sid] = path
                    for lid in path.resource_ids:
                        loads[lid] = loads.get(lid, 0) + demand(sid)
                    search(i+1, units + weights[sid])
                    chosen.pop(sid)
                    for lid in path.resource_ids:
                        loads[lid] -= demand(sid)
                search(i+1, units)
            search(0, 0)
            return best, {'method': 'input_cost_selected_exact_search',
                          'status': 'optimal_within_candidate_set',
                          'candidate_count': candidate_count, 'estimated_combinations': combinations_count,
                          'estimated_local_work': local_work, 'qos_units_sum': objective(best)[0],
                          'qos_units_upper_bound': objective(best)[0], 'qos_optimal': True,
                          'secondary_objectives_optimal': True}

        # Strict objective improvement guarantees termination on the finite candidate set.
        moves = 0
        while True:
            improved = best
            # Re-route existing services and refill freed capacity; also try a single eviction.
            for removed in [None] + sorted(best):
                base = {s: p for s, p in best.items() if s != removed}
                pending = [s for s in active if s not in base]
                for order in orders:
                    for mode in range(len(next(iter(path_orders.values()), ()))):
                        trial = base
                        for sid in order:
                            if sid in pending:
                                  trial = add(trial, sid, mode)
                        if objective(trial) > objective(improved):
                            improved = trial
                # Explicit two-for-one exchanges avoid greedy density/priority traps.
                rejected = [s for s in pending if s != removed]
                for first, second in combinations(rejected, 2):
                    if removed is not None and (weights[first] + weights[second]
                                                < weights[removed]):
                        continue
                    for p1 in path_orders[first][0]:
                        trial = {**base, first: p1}
                        if any(v > capacity[lid] for lid, v in loads_of(trial).items()):
                            continue
                        trial = add(trial, second)
                        if second not in trial:
                            continue
                        if removed is not None:
                            trial = add(trial, removed)
                        if objective(trial) > objective(improved):
                            improved = trial
            if objective(improved) <= objective(best):
                break
            best = improved
            moves += 1

        # Compulsory link overload forces a loss of at least the smallest QoS weight.
        upper = sum(weights[s] for s in active)
        mandatory = {}
        for sid, c in active.items():
            for lid in set.intersection(*(set(p.resource_ids) for p in c.paths)):
                mandatory.setdefault(lid, []).append(sid)
        for lid, ids in mandatory.items():
            if sum(demand(s) for s in ids) > capacity[lid]:
                upper = min(upper, sum(weights[s] for s in active)
                            - min(weights[s] for s in ids))
        return best, {
            'method': 'capacity_aware_multistart_with_local_exchanges',
            'status': 'heuristic_feasible',
            'candidate_count': sum(len(c.paths) for c in candidates),
            'estimated_combinations': combinations_count, 'estimated_local_work': local_work,
            'contested_link_count': len(contested), 'improvement_rounds': moves,
            'qos_units_sum': objective(best)[0], 'qos_units_upper_bound': upper,
            'qos_optimal': objective(best)[0] == upper,
            'secondary_objectives_optimal': False,
        }

    def _media_pass(self, candidates, baseline, info, weights):
        # Keep the original solver (including all refill orders) as a hard QoS guard.
        active = {c.service.service_id: c for c in candidates if c.paths}
        def demand(sid):
            return active[sid].service.requirement.bandwidth_bps

        pressure = {}
        for sid, c in active.items():
            for lid in set().union(*(set(p.resource_ids) for p in c.paths)):
                pressure[lid] = pressure.get(lid, 0) + demand(sid)
        pressure = {l: b / self.capacity[l] for l, b in pressure.items()
                    if b > self.capacity[l] > 0}
        contested = pressure.keys()
        current = {sid: tuple(c.service.paths) for sid, c in active.items()
                   if c.current or any(p.link_ids == tuple(c.service.paths) for p in c.paths)}
        quality = {id(p): media_quality(c.service, p) for c in active.values() for p in c.paths}
        adjusted = {id(p): quality[id(p)] - (SWITCH_LOSS.get(c.service.service_type, 0)
                    if sid in current and current[sid] != p.link_ids else 0)
                    for sid, c in active.items() for p in c.paths}

        def value(sid, path):
            s = active[sid].service
            return 0 if s.service_type == 'data' else 0.3 * s.priority * adjusted[id(path)]

        def objective(chosen):
            return (sum(weights[s] for s in chosen),
                    fsum(value(s, p) for s, p in chosen.items()),
                    -sum(current.get(s) != p.link_ids for s, p in chosen.items()),
                    -fsum(p.resource_cost for p in chosen.values()))

        path_orders = {}
        flexibility, regret, peak = {}, {}, {}
        for sid, c in active.items():
            groups = {}
            for p in c.paths:
                key = frozenset(contested & set(p.resource_ids))
                groups[key] = max(groups.get(key, -float('inf')), value(sid, p))
            scores = sorted(groups.values(), reverse=True)
            flexibility[sid] = float('inf') if frozenset() in groups else len(groups)
            peak[sid] = scores[0]
            regret[sid] = scores[0] - scores[1] if len(scores) > 1 else 0
            old = tuple(c.service.paths)
            path_orders[sid] = (
                sorted(c.paths, key=lambda p: (p.resource_cost, -p.score, p.link_ids)),
                sorted(c.paths, key=lambda p: (-quality[id(p)], p.resource_cost, p.link_ids != old, p.link_ids)),
                sorted(c.paths, key=lambda p: (
                    sum(pressure[lid] for lid in p.resource_ids if lid in contested),
                    -quality[id(p)], p.resource_cost, p.link_ids != old, p.link_ids)),
                sorted(c.paths, key=lambda p: (p.resource_cost, -quality[id(p)], p.link_ids != old, p.link_ids)),
                sorted(c.paths, key=lambda p: (p.link_ids != old, -adjusted[id(p)], p.resource_cost, p.link_ids)),
            )

        priority = sorted(active, key=lambda s: (-weights[s], len(active[s].paths), demand(s), s))
        density_order = sorted(active, key=lambda s: (-weights[s]/max(1, demand(s)), -peak[s], len(active[s].paths), s))
        scarce = sorted(active, key=lambda s: (flexibility[s], -weights[s], -peak[s], s))
        gains = sorted(active, key=lambda s: (-regret[s], -peak[s], s))
        starts = [
            ('priority/legacy-cost', priority, 0), ('priority/pressure', priority, 2),
            ('priority/media', priority, 1), ('value-density/cost', density_order, 3),
            ('value-density/pressure', density_order, 2), ('scarcity/pressure', scarce, 2),
            ('scarcity/media', scarce, 1), ('regret/media', gains, 1),
            ('current-path-first', sorted(priority, key=lambda s: s not in current), 4)]
        budget = sum(p.resource_cost for p in baseline.values()) * 1.03

        def allowed(sid, path):
            old = baseline.get(sid)
            if old is None or path == old or path.link_ids == current.get(sid):
                return True
            gain = quality[id(path)] - quality[id(old)]
            extra = len(path.link_ids) - len(old.link_ids)
            if extra > 2 or (extra > 0 and gain < 0.03):
                return False
            return True

        def fits(path, sid, loads):
            return all(loads.get(l, 0) + demand(sid) <= self.capacity[l] for l in path.resource_ids)

        def reserve(path, amount, loads):
            for lid in path.resource_ids:
                loads[lid] = loads.get(lid, 0) + amount

        seeds = {}
        for name, order, mode in starts:
            chosen, loads = {}, {}
            for sid in order:
                for path in path_orders[sid][mode]:
                    if allowed(sid, path) and fits(path, sid, loads):
                        chosen[sid] = path
                        reserve(path, demand(sid), loads)
                        break
            if baseline.keys() <= chosen.keys() and -objective(chosen)[-1] <= budget:
                seeds[name] = chosen
        seeds['baseline'] = baseline
        # Avoid changing routes on a tie with the protected baseline.
        winner = max(seeds, key=lambda n: (objective(seeds[n]), n == 'baseline'))
        best = dict(seeds[winner])
        ties = [n for n in seeds if objective(seeds[n]) == objective(best)]
        logging.info('Route initial combination=%s ties=%s eligible=%d/%d plus baseline',
                     winner, ties, len(seeds) - 1, len(starts))

        # One pass, without evicting any protected service.
        loads = {}
        for sid, path in best.items():
            reserve(path, demand(sid), loads)
        cost = sum(p.resource_cost for p in best.values())
        for sid in gains:
            if sid not in best:
                continue
            old = best[sid]
            reserve(old, -demand(sid), loads)
            def rank(p):
                return (adjusted[id(p)], p.link_ids == current.get(sid), -p.resource_cost)
            for path in sorted(active[sid].paths, key=rank, reverse=True):
                delta = cost + path.resource_cost - old.resource_cost
                if rank(path) <= rank(old):
                    break
                if delta <= budget and allowed(sid, path) and fits(path, sid, loads):
                    best[sid] = path
                    cost = delta
                    break
            reserve(best[sid], demand(sid), loads)
        total = objective(best)[0]
        return best, {**info, 'initial_combination': winner, 'initial_ties': ties,
                      'qos_units_sum': total, 'qos_optimal': total == info['qos_units_upper_bound'],
                      'secondary_objectives_optimal': False}
