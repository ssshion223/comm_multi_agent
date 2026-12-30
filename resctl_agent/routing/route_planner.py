"""Prefer stable routes within a bounded loss of admitted priority.

Link bandwidth is the residual capacity available before this planning batch.
"""
from itertools import combinations, product
from math import fsum, prod
from http_utility.config import route_priority_slack

from ..data_class import (CandidateResult, CongestionCost, PlanningResult,
                          RoutingState, FallbackPlanningResult, stable_paths)


class RoutePlanner:
    """Select protected routes, then reduce congestion without losing admissions."""

    def __init__(self, link_res):
        self.capacity = {rid: max(0, value) for rid, value in link_res.items()}

    def plan(self, state: RoutingState) -> dict:
        """LangGraph node: no candidate generation or fallback calls."""
        candidates = state['candidates']
        result = self._plan(candidates, stable_paths(state), state.get("network_topo"))
        return {'planning_result': result, 'all_routes': dict(result.accepted),
                'fallback_result': FallbackPlanningResult(solver_info={'method': 'not_required'})}

    def _plan(self, candidates: list[CandidateResult], preferred=None, topology=None) -> PlanningResult:
        best, info = self._select_routes(candidates, preferred)
        if topology is not None and best:
            best = self._balance(candidates, best, preferred or {}, topology, info)
        result = PlanningResult(accepted=best, solver_info=info)
        for c in candidates:
            sid = c.service.service_id
            if sid not in best:
                result.rejected[sid] = "no_qos_feasible_path" if not c.paths else "resource_conflict"
            else:
                for lid in best[sid].resource_ids:
                    result.link_load_bps[lid] = result.link_load_bps.get(lid, 0) + c.service.requirement.bandwidth_bps
        return result

    def _balance(self, candidates, baseline, preferred, topology, info):
        # Keep the original admission and stability decisions. Only redirect
        # newly selected paths, never a retained unrelated service.
        model = CongestionCost(topology, self.capacity)
        options = {c.service.service_id: c for c in candidates}
        demand = {s: options[s].service.requirement.bandwidth_bps for s in baseline}
        movable = sorted((s for s, p in baseline.items()
                          if preferred.get(s) != p.link_ids and len(options[s].paths) > 1),
                         key=lambda s: (-demand[s], s))

        def adjust(loads, sid, path, sign):
            for rid in path.resource_ids:
                loads[rid] = loads.get(rid, 0) + sign * demand[sid]

        def rank(routes):
            loads = {}
            for sid, path in routes.items():
                adjust(loads, sid, path, 1)
            return (fsum(model.cost(k, v) for k, v in loads.items()),
                    fsum(p.resource_cost for p in routes.values()),
                    -fsum(p.score for p in routes.values()))

        best = baseline.copy()
        initial = key = rank(best)
        method = "unchanged"
        if movable and initial[0] > 0:
            choices = [options[s].paths for s in movable]
            if prod(map(len, choices)) * len(best) <= 8192:
                method = "exact_fixed_admission"
                for paths in product(*choices):
                    trial = {**baseline, **dict(zip(movable, paths))}
                    candidate = rank(trial)
                    if candidate < key:
                        best, key = trial, candidate
            else:
                method = "bounded_local_search"
                loads = {}
                for sid, path in best.items():
                    adjust(loads, sid, path, 1)
                for _ in range(4):
                    changed = False
                    for sid in movable:
                        old = best[sid]
                        adjust(loads, sid, old, -1)
                        def marginal(path):
                            return (model.increment(path, demand[sid], loads),
                                    path.resource_cost, -path.score, path != old)
                        best[sid] = min(options[sid].paths, key=marginal)
                        adjust(loads, sid, best[sid], 1)
                        changed |= best[sid] != old
                    if not changed:
                        break
                key = rank(best)
            if key[0] >= initial[0]:
                best, key = baseline, initial
        info.update(congestion_method=method, congestion_before=initial[0],
                    congestion_after=key[0],
                    congestion_changes=sum(best[s] != baseline[s] for s in best))
        if method != "unchanged":
            info["secondary_objectives_optimal"] = False
            if info.get("status") == "optimal_within_candidate_set":
                info["status"] = "heuristic_feasible"
        return best

    def _select_routes(self, candidates, preferred=None):
        preferred = preferred or {}
        active = {c.service.service_id: c for c in candidates if c.paths}
        capacity = self.capacity
        users = {}
        for sid, c in active.items():
            for lid in set().union(*(set(p.resource_ids) for p in c.paths)):
                users.setdefault(lid, set()).add(sid)
        pressure = {lid: sum(active[s].service.requirement.bandwidth_bps for s in ids) / capacity[lid]
                    if capacity[lid] else float('inf') for lid, ids in users.items()}
        contested = {lid for lid, p in pressure.items() if p > 1}
        slack = route_priority_slack if preferred else 0

        def objective(chosen):
            return (sum(active[s].service.priority for s in chosen),
                    sum(preferred.get(s) == p.link_ids for s, p in chosen.items()) if preferred else 0,
                    -fsum(p.resource_cost for p in chosen.values()),
                    fsum(p.score for p in chosen.values()))

        # Keep the strict search intact. Rank complete feasible alternatives against
        # its peak priority, never against a previously discounted solution.
        alternatives = {}

        def consider(chosen):
            key = objective(chosen)
            if slack and (key[0] not in alternatives or key > alternatives[key[0]][0]):
                alternatives[key[0]] = (key, dict(chosen))
            return key

        def finish(best, info):
            peak = info['priority_sum']
            if alternatives:
                key, best = max((entry for priority, entry in alternatives.items()
                                 if priority >= peak - slack),
                                key=lambda entry: (entry[0][1], entry[0][0], *entry[0][2:]))
                info.update(priority_sum=key[0], priority_peak_found=peak,
                            priority_tradeoff=peak - key[0],
                            priority_optimal=key[0] == info['priority_upper_bound'])
            return best, info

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
            # Keep both original greedy starts for contested networks.
            if preferred:
                stable_first = sorted(path_orders[sid][0], key=lambda p: p.link_ids != preferred.get(sid))
                path_orders[sid] = (stable_first, *path_orders[sid])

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
            return active[sid].service.priority / d if d else float('inf')

        if not contested:
            # No link can overload even if every possible user selects it. The
            # lexicographic optimum separates into independent per-service choices.
            best = {}
            for sid in sorted(active):
                best = add(best, sid)
            return best, {'method': 'independent_capacity_safe_optimum',
                          'status': 'optimal_within_candidate_set',
                          'candidate_count': sum(len(c.paths) for c in candidates),
                          'contested_link_count': 0, 'priority_sum': objective(best)[0],
                          'priority_upper_bound': objective(best)[0], 'priority_optimal': True,
                          'secondary_objectives_optimal': True}

        orders = [
            sorted(active, key=lambda s: (-active[s].service.priority, len(active[s].paths), demand(s), s)),
            sorted(active, key=lambda s: (-density(s), len(active[s].paths), s)),
            sorted(active, key=lambda s: (len(active[s].paths), -active[s].service.priority, s)),
            sorted(active, key=lambda s: (demand(s), -active[s].service.priority, s)),
        ]
        best = {}
        for order in orders:
            for mode in range(len(next(iter(path_orders.values()), ()))):
                chosen = {}
                for sid in order:
                    chosen = add(chosen, sid, mode)
                if consider(chosen) > objective(best):
                    best = chosen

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
                suffix[i] = suffix[i+1] + active[order[i]].service.priority

            def search(i, priority):
                nonlocal best
                if priority + suffix[i] < objective(best)[0] - slack:
                    return
                if i == len(order):
                    if consider(chosen) > objective(best):
                        best = dict(chosen)
                    return
                sid = order[i]
                for path in path_orders[sid][0]:
                    if any(loads.get(lid, 0) + demand(sid) > capacity[lid] for lid in path.resource_ids):
                        continue
                    chosen[sid] = path
                    for lid in path.resource_ids:
                        loads[lid] = loads.get(lid, 0) + demand(sid)
                    search(i+1, priority + active[sid].service.priority)
                    chosen.pop(sid)
                    for lid in path.resource_ids:
                        loads[lid] -= demand(sid)
                search(i+1, priority)
            search(0, 0)
            return finish(best, {'method': 'input_cost_selected_exact_search',
                          'status': 'optimal_within_candidate_set',
                          'candidate_count': candidate_count, 'estimated_combinations': combinations_count,
                          'estimated_local_work': local_work, 'priority_sum': objective(best)[0],
                          'priority_upper_bound': objective(best)[0], 'priority_optimal': True,
                          'secondary_objectives_optimal': True})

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
                        if consider(trial) > objective(improved):
                            improved = trial
                # Explicit two-for-one exchanges avoid greedy density/priority traps.
                rejected = [s for s in pending if s != removed]
                for first, second in combinations(rejected, 2):
                    if removed is not None and (active[first].service.priority + active[second].service.priority
                                                < active[removed].service.priority):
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
                        if consider(trial) > objective(improved):
                            improved = trial
            if objective(improved) <= objective(best):
                break
            best = improved
            moves += 1

        # A valid input-derived upper bound: compulsory link overload forces priority loss.
        upper = sum(c.service.priority for c in active.values())
        mandatory = {}
        for sid, c in active.items():
            for lid in set.intersection(*(set(p.resource_ids) for p in c.paths)):
                mandatory.setdefault(lid, []).append(sid)
        for lid, ids in mandatory.items():
            if sum(demand(s) for s in ids) > capacity[lid]:
                upper = min(upper, sum(c.service.priority for c in active.values())
                            - min(active[s].service.priority for s in ids))
        return finish(best, {
            'method': 'capacity_aware_multistart_with_local_exchanges',
            'status': 'heuristic_feasible',
            'candidate_count': sum(len(c.paths) for c in candidates),
            'estimated_combinations': combinations_count, 'estimated_local_work': local_work,
            'contested_link_count': len(contested), 'improvement_rounds': moves,
            'priority_sum': objective(best)[0], 'priority_upper_bound': upper,
            'priority_optimal': objective(best)[0] == upper,
            'secondary_objectives_optimal': False,
        })
