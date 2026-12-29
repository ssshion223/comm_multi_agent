"""Compare capacity-feasible plans using the configured fourth-step objectives.

Link bandwidth is the residual capacity available before this planning batch.
"""
from itertools import combinations
from math import fsum, prod
from statistics import median

from ..data_class import CandidateResult, PlanningResult, RoutingState, FallbackPlanningResult
from .dynamic_reliability import DynamicReliability
from .routing_policy import RoutingPolicy
from .plan_comparison import PlanComparison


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

    def __init__(self, link_res, *, policy=None, install_samples=()):
        self.policy = policy or RoutingPolicy.from_env()
        # 仅读取本轮开始前的样本。服务器确认间隔是成本代理，无法观测实际中断。
        samples = tuple(install_samples)
        self.sample_count = len(samples)
        self.switch_s = median(samples) if self.sample_count >= 3 else self.policy.switch_fallback_s
        self.switch_fraction = min(1.0, self.switch_s / self.policy.horizon_s)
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

        dynamic = DynamicReliability(history, topology, capacity, max_load, policy=self.policy)
        if not dynamic.duration:
            margins = {(sid, path.link_ids): _static_margin(path.qos, c.service.requirement)
                       for sid, c in active.items() for path in c.paths}

        duration = dynamic.duration
        comparison = PlanComparison(self.policy, duration)
        min_good_us = self.policy.continuity_min_good_s * 1_000_000
        # 原路通过本轮候选检查才可能主动换路。原路失效或首次分配时直接恢复。
        previous = {sid: tuple(c.service.paths) for sid, c in active.items() if c.service.paths}
        keep = {sid: path for sid, old in previous.items() for path in active[sid].paths
                if path.link_ids == old and all(active[sid].service.requirement.bandwidth_bps
                                                <= capacity[rid] for rid in path.resource_ids)}

        def objective(chosen, scores=None, details=None, *, loads=None, peak_usage=None):
            if loads is None:
                loads = loads_of(chosen)
            if peak_usage is None:
                usage = {lid: load / capacity[lid] if capacity[lid] else 0.0
                         for lid, load in loads.items()}
                peak_usage = max(usage.values(), default=0.0)
            weighted = []
            weighted_us = 0
            continuity = []
            changes = switched_priority = 0
            recovered_priority = 0
            for sid, path in chosen.items():
                service = active[sid].service
                if duration:
                    stats = dynamic.statistics(service, path, loads)
                    # 同一轮统一采用 T × R。关闭衰减时保留原来的整数比较。
                    if dynamic.decay:
                        weighted.append(service.priority * stats.effective_us)
                    else:
                        weighted_us += service.priority * stats.good_us
                    continuity.append(service.priority * stats.supported_continuity(min_good_us))
                    # 刚恢复的路径历史可能全为零。综合分与可靠性相同时优先保留这些可行业务。
                    if stats.effective_us == 0:
                        recovered_priority += service.priority
                    if scores is not None:
                        scores[sid] = stats.effective_us / duration
                        details[sid] = stats.report(duration)
                else:
                    peak = max((usage[lid] for lid in path.resource_ids), default=0.0)
                    margin = min(margins[sid, path.link_ids], max(0.0, 1 - peak))
                    survival = min(1.0, margin / _MAX_STRESS)
                    reliability = 1 - _STRESS_FRACTION * (1 - survival)
                    if scores is not None:
                        scores[sid] = reliability
                    weighted.append(service.priority * reliability)
                if sid in previous and previous[sid] != path.link_ids:
                    changes += 1
                    if sid in keep:
                        switched_priority += service.priority
            if duration:
                main = fsum(weighted) if dynamic.decay else weighted_us
            else:
                main = round(fsum(weighted), 12)
            return (main, recovered_priority, fsum(continuity), -peak_usage,
                    -changes, -fsum(p.resource_cost for p in chosen.values()),
                    switched_priority * self.switch_fraction)

        def consider(chosen, key=None):
            priority = sum(active[s].service.priority for s in chosen)
            if priority < comparison.priority:
                return
            comparison.offer(chosen, objective(chosen) if key is None else key, priority)

        def metrics(chosen, upper):
            # Keep the original priority fields in raw priority units.
            total = sum(active[s].service.priority for s in chosen)
            scores, details = {}, {}
            loads = loads_of(chosen)
            main, _, continuous, neg_peak, neg_changes, _, penalty = objective(chosen, scores, details, loads=loads)
            weighted = round(main / duration, 12) if duration else main
            raw = {sid: data['good_us'] / duration for sid, data in details.items()}
            charged = sorted(sid for sid, path in chosen.items()
                             if sid in keep and path.link_ids != previous[sid])
            return {**comparison.report(),
                    'switch_estimate_s': self.switch_s,
                    'switch_estimate_source': 'server_median' if self.sample_count >= 3 else 'fallback',
                    'switch_sample_count': self.sample_count,
                    'switch_horizon_s': self.policy.horizon_s,
                    'switch_penalty': penalty, 'switch_charged_services': charged,
                    'net_reliability': main / (duration or 1) - penalty,
                    'continuity_min_good_s': self.policy.continuity_min_good_s,
                    'scored_continuity_by_service': {
                        sid: dynamic.statistics(active[sid].service, chosen[sid], loads).supported_continuity(min_good_us)
                        for sid in details},
                    'half_life_s': self.policy.half_life_s,
                    'decay_active': dynamic.decay is not None,
                    'raw_reliability_by_service': raw,
                    'priority_sum': total, 'priority_upper_bound': upper,
                    'history_by_service': details,
                    'weighted_continuity': continuous if duration else None,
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
            c = active[sid]
            if c.service.priority <= 0:
                return chosen
            loads = loads_of(chosen)
            for path in path_orders[sid][mode]:
                if all(loads.get(lid, 0) + c.service.requirement.bandwidth_bps <= capacity[lid]
                       for lid in path.resource_ids):
                    return {**chosen, sid: path}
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
            # 独立最优组合只提供起点，容差由所有业务共用。
            consider(best)

        orders = [
            sorted(active, key=lambda s: (-active[s].service.priority, len(active[s].paths), demand(s), s)),
            sorted(active, key=lambda s: (-density(s), len(active[s].paths), s)),
            sorted(active, key=lambda s: (len(active[s].paths), -active[s].service.priority, s)),
            sorted(active, key=lambda s: (demand(s), -active[s].service.priority, s)),
        ]
        consider({})
        # 增加原路方案作为对照，防止启发式的八个起点都漏掉“保持不动”。
        # 联合超载时按优先级保留可行子集，再用原排序补齐。
        if keep:
            incumbent, occupied = {}, {}
            for sid in orders[0]:
                if sid not in keep or active[sid].service.priority <= 0:
                    continue
                resources = keep[sid].resource_ids
                if all(occupied.get(lid, 0) + demand(sid) <= capacity[lid] for lid in resources):
                    incumbent[sid] = keep[sid]
                    for lid in resources:
                        occupied[lid] = occupied.get(lid, 0) + demand(sid)
            for sid in orders[0]:
                if sid not in incumbent:
                    incumbent = add(incumbent, sid)
            consider(incumbent)
        for order in orders:
            for mode in range(len(next(iter(path_orders.values()), ()))):
                chosen = {}
                for sid in order:
                    chosen = add(chosen, sid, mode)
                consider(chosen)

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
                if comparison.can_prune(priority + suffix[i]):
                    return
                if i == len(order):
                    consider(chosen)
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
            best = comparison.best
            return best, {'method': 'input_cost_selected_exact_search',
                          'status': 'optimal_within_candidate_set',
                          'candidate_count': candidate_count, 'estimated_combinations': combinations_count,
                          'estimated_local_work': local_work,
                          **metrics(best, suffix[0]),
                          'secondary_objectives_optimal': True}

        # 仅当优先级、同级 F 基准或门槛内排序严格提升时，才可能切换局部起点。
        moves = 0
        while True:
            best = comparison.best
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
                            consider(trial, key)
                    continue
                # 有其他被拒业务时，也单独评估能否回到原路。
                if removed in keep and keep[removed] is not best[removed]:
                    trial = {**base, removed: keep[removed]}
                    if all(load <= capacity[lid] for lid, load in loads_of(trial).items()):
                        consider(trial)
                for order in orders:
                    for mode in range(len(next(iter(path_orders.values()), ()))):
                        trial = base
                        for sid in order:
                            if sid in pending:
                                trial = add(trial, sid, mode)
                        consider(trial)
                # Explicit two-for-one exchanges avoid greedy density/priority traps.
                rejected = [s for s in pending if s != removed]
                for first, second in combinations(rejected, 2):
                    for p1 in path_orders[first][0]:
                        trial = {**base, first: p1}
                        if any(v > capacity[lid] for lid, v in loads_of(trial).items()):
                            continue
                        trial = add(trial, second)
                        if second not in trial:
                            continue
                        if removed is not None:
                            trial = add(trial, removed)
                        consider(trial)
            if comparison.best is best:
                break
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
