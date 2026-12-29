"""Maximize priority-weighted availability and break equal scores using continuity.

Link bandwidth is the residual capacity available before this planning batch.
"""
from itertools import combinations
from math import fsum, prod

from ..data_class import CandidateResult, PlanningResult, RoutingState, FallbackPlanningResult
from .dynamic_reliability import DynamicReliability


# Step 4 only. Scenario assumptions, not observed uptime or official scoring rules.
_STRESS_FRACTION = 0.25
_MAX_STRESS = 0.20


def _static_margin(qos, target):
    # Bandwidth is evaluated separately after all users have been assigned.
    margins = [1.0]
    for field in ('delay_ms', 'jitter_ms', 'ber', 'packet_loss_rate'):
        value, limit = getattr(qos, field), getattr(target, field)
        if limit > 0:
            margins.append(1.0 - value / limit)
        elif value > 0:
            margins.append(0.0)
    return max(0.0, min(margins))


class RoutePlanner:
    """Select protected routes using the supplied snapshot, without I/O."""

    def __init__(self, link_res):
        self.capacity = {rid: max(0, value) for rid, value in link_res.items()}

    def plan(self, state: RoutingState) -> dict:
        """LangGraph node: no candidate generation or fallback calls."""
        candidates = state['candidates']
        result = self._plan(candidates, state.get('network_topo'), state.get('reliability_history'))
        return {'planning_result': result, 'all_routes': dict(result.accepted),
                'fallback_result': FallbackPlanningResult(solver_info={'method': 'not_required'})}

    def _plan(self, candidates: list[CandidateResult], topology=None, history=None) -> PlanningResult:
        best, info = self._select_routes(candidates, topology, history)
        result = PlanningResult(accepted=best, solver_info=info)
        for c in candidates:
            sid = c.service.service_id
            if sid not in best:
                result.rejected[sid] = "no_qos_feasible_path" if not c.paths else "resource_conflict"
            else:
                for lid in best[sid].resource_ids:
                    result.link_load_bps[lid] = result.link_load_bps.get(lid, 0) + c.service.requirement.bandwidth_bps
        return result

    def _select_routes(self, candidates, topology=None, history=None):
        active = {c.service.service_id: c for c in candidates if c.paths}
        capacity = self.capacity
        users = {}
        for sid, c in active.items():
            for lid in set().union(*(set(p.resource_ids) for p in c.paths)):
                users.setdefault(lid, set()).add(sid)
        max_load = {lid: sum(active[s].service.requirement.bandwidth_bps for s in ids)
                    for lid, ids in users.items()}
        pressure = {lid: load / capacity[lid] if capacity[lid] else float('inf')
                    for lid, load in max_load.items()}
        contested = {lid for lid, p in pressure.items() if p > 1}

        dynamic = DynamicReliability(history, topology, capacity, max_load)
        if not dynamic.duration:
            margins = {(sid, path.link_ids): _static_margin(path.qos, c.service.requirement)
                       for sid, c in active.items() for path in c.paths}

        duration = dynamic.duration

        def objective(chosen, scores=None, details=None, *, loads=None, peak_usage=None):
            if loads is None:
                loads = loads_of(chosen)
            if peak_usage is None:
                usage = {lid: load / capacity[lid] if capacity[lid] else 0.0
                         for lid, load in loads.items()}
                peak_usage = max(usage.values(), default=0.0)
            weighted = []
            weighted_us = continuity = 0
            changes = 0
            recovered_priority = 0
            for sid, path in chosen.items():
                service = active[sid].service
                if duration:
                    stats = dynamic.statistics(service, path, loads)
                    # 所有候选方案共享 T。直接比较整数分子，避免微秒差异被舍入。
                    weighted_us += service.priority * stats.good_us
                    continuity += service.priority * stats.sum_good_squared
                    # 刚恢复的路径历史可能全为零。主分相同时优先保留这些可行业务。
                    if stats.good_us == 0:
                        recovered_priority += service.priority
                    if scores is not None:
                        scores[sid] = stats.good_us / duration
                        details[sid] = stats.report(duration)
                else:
                    peak = max((usage[lid] for lid in path.resource_ids), default=0.0)
                    margin = min(margins[sid, path.link_ids], max(0.0, 1 - peak))
                    survival = min(1.0, margin / _MAX_STRESS)
                    reliability = 1 - _STRESS_FRACTION * (1 - survival)
                    if scores is not None:
                        scores[sid] = reliability
                    weighted.append(service.priority * reliability)
                changes += int(bool(service.paths) and tuple(service.paths) != path.link_ids)
            main = weighted_us if duration else round(fsum(weighted), 12)
            return (main, recovered_priority, continuity, -peak_usage,
                    -changes, -fsum(p.resource_cost for p in chosen.values()))

        def metrics(chosen, upper):
            # Keep the original priority fields in raw priority units.
            total = sum(active[s].service.priority for s in chosen)
            scores, details = {}, {}
            main, _, continuous, neg_peak, neg_changes, _ = objective(chosen, scores, details)
            weighted = round(main / duration, 12) if duration else main
            return {'priority_sum': total, 'priority_upper_bound': upper,
                    'history_by_service': details,
                    'weighted_continuity': continuous / (duration * duration) if duration else None,
                    'reliability_model': 'dynamic' if dynamic.duration else 'fixed',
                    'history_duration_us': dynamic.duration, 'history_fallback': dynamic.reason,
                    'reliability_by_service': scores,
                    'priority_optimal': total == upper, 'weighted_reliability': weighted,
                    'peak_utilization': -neg_peak, 'route_changes': -neg_changes}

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
            return active[sid].service.priority / d if d else float('inf')

        # The old independent shortcut is valid only for disjoint users.
        # Even below capacity, shared links couple the reliability scores.
        if not contested and all(len(ids) == 1 for ids in users.values()):
            # Find the smallest achievable network peak among reliability maxima.
            choices = {}
            for sid in sorted(active):
                ranked = [(objective({sid: path}), path) for path in path_orders[sid][0]]
                top = max(key[:3] for key, path in ranked)
                if top[0] > 0 or (duration and active[sid].service.priority > 0):
                    choices[sid] = [(key, path) for key, path in ranked if key[:3] == top]
            peak = max((min(-key[3] for key, _ in paths)
                        for paths in choices.values()), default=0.0)
            best = {sid: max(((key, p) for key, p in paths if -key[3] <= peak),
                             key=lambda item: item[0][4:])[1]
                    for sid, paths in choices.items()}
            return best, {'method': 'independent_capacity_safe_optimum',
                          'status': 'optimal_within_candidate_set',
                          'candidate_count': sum(len(c.paths) for c in candidates),
                          'contested_link_count': 0,
                          **metrics(best, sum(c.service.priority for c in active.values())),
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
                if objective(chosen) > objective(best):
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
                # 动态模式比较的是优先级乘以合格微秒数，上界需按相同单位计算。
                if (priority + suffix[i]) * (duration or 1) < objective(best)[0]:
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
                    search(i+1, priority + active[sid].service.priority)
                    chosen.pop(sid)
                    for lid in path.resource_ids:
                        loads[lid] -= demand(sid)
                search(i+1, priority)
            search(0, 0)
            return best, {'method': 'input_cost_selected_exact_search',
                          'status': 'optimal_within_candidate_set',
                          'candidate_count': candidate_count, 'estimated_combinations': combinations_count,
                          'estimated_local_work': local_work,
                          **metrics(best, suffix[0]),
                          'secondary_objectives_optimal': True}

        # Strict objective improvement guarantees termination on the finite candidate set.
        moves = 0
        while True:
            improved = best
            improved_key = objective(best)
            # Re-route existing services and refill freed capacity; also try a single eviction.
            for removed in [None] + sorted(best):
                base = {s: p for s, p in best.items() if s != removed}
                pending = [s for s in active if s not in base]
                # When only this service needs reinsertion, compare its feasible
                # paths using the same objective as the eight complete plans.
                if removed is not None and len(pending) == 1:
                    loads = loads_of(base)
                    if duration:
                        base_peak = max((load / capacity[lid] for lid, load in loads.items()
                                         if capacity[lid]), default=0.0)
                        rate = demand(removed)
                    for path in path_orders[removed][0]:
                        if path is best[removed]:
                            continue
                        if all(loads.get(lid, 0) + demand(removed) <= capacity[lid]
                               for lid in path.resource_ids):
                            trial = {**base, removed: path}
                            if duration:
                                # 仅加回一个业务，其他链路的负载与峰值可复用。
                                # 共享链路上的所有业务仍按新的联合负载重新评分。
                                trial_loads = loads.copy()
                                peak = base_peak
                                for lid in path.resource_ids:
                                    load = trial_loads[lid] = loads.get(lid, 0) + rate
                                    if capacity[lid]:
                                        peak = max(peak, load / capacity[lid])
                                key = objective(trial, loads=trial_loads, peak_usage=peak)
                            else:
                                key = objective(trial)
                            if key > improved_key:
                                improved, improved_key = trial, key
                    continue
                for order in orders:
                    for mode in range(len(next(iter(path_orders.values()), ()))):
                        trial = base
                        for sid in order:
                            if sid in pending:
                                  trial = add(trial, sid, mode)
                        if (key := objective(trial)) > improved_key:
                            improved, improved_key = trial, key
                # Explicit two-for-one exchanges avoid greedy density/priority traps.
                rejected = [s for s in pending if s != removed]
                for first, second in combinations(rejected, 2):
                    # A lower raw priority can still win after reliability weighting.
                    for p1 in path_orders[first][0]:
                        trial = {**base, first: p1}
                        if any(v > capacity[lid] for lid, v in loads_of(trial).items()):
                            continue
                        trial = add(trial, second)
                        if second not in trial:
                            continue
                        if removed is not None:
                            trial = add(trial, removed)
                        if (key := objective(trial)) > improved_key:
                            improved, improved_key = trial, key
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
        return best, {
            'method': 'capacity_aware_multistart_with_local_exchanges',
            'status': 'heuristic_feasible',
            'candidate_count': sum(len(c.paths) for c in candidates),
            'estimated_combinations': combinations_count, 'estimated_local_work': local_work,
            'contested_link_count': len(contested), 'improvement_rounds': moves,
            **metrics(best, upper),
            'secondary_objectives_optimal': False,
        }
