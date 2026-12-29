"""Independent static-QoS fallback node. No imports from other compute nodes."""
import logging
from .access import endpoint_access
from itertools import product
from math import prod
from time import perf_counter

from ..data_class import (FallbackPlanningResult,
                         ResourceConflict, RoutingState)
from .fallback_finder import FallbackFinder
from .media_quality import media_quality, SWITCH_LOSS
from .qos_weight import qos_units


class FallbackPlanner:
    """Select fallback routes while preserving protected routing decisions."""

    def _next_budget(self, current):
        for threshold in (20000, 50000, 100000, 200000):
            if threshold > current:
                return threshold
        return current * 2

    def plan(self, state: RoutingState) -> dict:
        """LangGraph node: preserve protected routes, allocate every remaining test.

        Negative residuals are retained. Conflicts are normal results, not exceptions.
        Runtime flow coupling and background changes are deliberately outside scope.
        """
        topology, residual, services = state['network_topo'], state['link_res'], state['services']
        protected = state['planning_result'].accepted
        weights = {sid: qos_units(services[sid]) for sid in protected}
        protected_load, protected_users = {}, {}
        for sid, path in protected.items():
            service = services[sid]
            for rid in path.resource_ids:
                protected_load[rid] = protected_load.get(rid, 0) + service.requirement.bandwidth_bps
                protected_users.setdefault(rid, set()).add(sid)

        pending = sorted(
            sid for sid, service in services.items()
            if service.status and sid not in protected
        )
        result = FallbackPlanningResult()
        if not pending:
            result.solver_info = {'method': 'skipped_all_protected', 'status': 'complete',
                                  'search_complete': True, 'optimal_within_candidate_set': True}
            return {'fallback_result': result, 'all_routes': dict(protected)}

        defaults = {'max_search_labels': 20000, 'max_candidates': 16,
                    'max_combinations': 100000, 'max_improvement_rounds': 50,
                    'max_improved_candidates': 64, 'improvement_budget_ms': 100}
        options = state.get('fallback_options', {})
        if options.keys() - defaults.keys():
            raise ValueError('Unknown fallback option')
        options = {**defaults, **options}
        if any(type(v) is not int or v < (0 if k == 'improvement_budget_ms' else 1)
               for k, v in options.items()):
            raise ValueError('Fallback limits must be positive integers (time budget may be zero)')
        if options['max_improved_candidates'] < options['max_candidates']:
            raise ValueError('max_improved_candidates must be at least max_candidates')
        def loads_of(chosen):
            loads = {}
            for sid, path in chosen.items():
                for rid in path.resource_ids:
                    loads[rid] = loads.get(rid, 0) + services[sid].requirement.bandwidth_bps
            return loads

        current = {c.service.service_id: c.current for c in state.get('candidates', ()) if c.current}
        def objective(chosen):
            loads = loads_of(chosen)
            overload = {rid: max(0, protected_load.get(rid, 0) + loads.get(rid, 0) - residual[rid])
                        for rid in protected_load.keys() | loads.keys()}
            affected = set().union(*(protected_users.get(rid, set())
                                     for rid, value in overload.items() if value > 0))
            return (sum(weights[sid] for sid in affected), len(affected),
                    sum(value for rid, value in overload.items() if rid in protected_users),
                    sum(overload.values()),
                    sum(s in current and current[s].link_ids != p.link_ids for s, p in chosen.items()),
                    sum(p.resource_cost for p in chosen.values()),
                    tuple((sid, p.link_ids) for sid, p in sorted(chosen.items())))

        timings = {'static_search': 0., 'candidate_ranking': 0., 'joint_selection': 0.}
        sources, searches, budgets = {}, {}, {}
        normal = {}
        if 'candidates' in state:
            for candidate in state['candidates']:
                sid = candidate.service.service_id
                normal[sid] = candidate.paths
        provisional = {}
        skipped = {}
        for sid in pending:
            try:
                endpoint_access(topology, services[sid])
            except ValueError as error:
                skipped[sid] = str(error)
                logging.warning('Skipping routing for %s: %s', sid, error)
                continue
            seeds = normal.get(sid, ())
            started = perf_counter()
            search = searches[sid] = FallbackFinder(topology, services[sid], seeds,
                clusters=state['clusters_graph'], residual=residual,
                protected_load=protected_load, extra_load=loads_of(provisional))
            timings['static_search'] += (perf_counter() - started) * 1000
            sources[sid] = 'normal_candidates' if seeds else 'static_search'
            budgets[sid] = options['max_search_labels']
            if not seeds:
                started = perf_counter()
                search.advance(budgets[sid], stop_after_first=True)
                # Required path discovery is not cut off by the optional improvement budget.
                while not search.found and search.stack:
                    budgets[sid] = self._next_budget(budgets[sid])
                    search.advance(budgets[sid], stop_after_first=True)
                timings['static_search'] += (perf_counter() - started) * 1000
                if not search.found:
                    skipped[sid] = 'no_static_qos_path with OPS fixed access'
                    logging.warning('Skipping routing for %s: %s', sid, skipped[sid])
                    del searches[sid]
                    continue
            if sid in current:
                search.found.setdefault(current[sid].link_ids, current[sid])
            provisional[sid] = min(search.found.values(), key=lambda p: objective({**provisional, sid: p}))

        pending = sorted(provisional)

        def retain(cap, incumbent=None):
            started = perf_counter()
            candidates = {}
            for sid in pending:
                paths = sorted(searches[sid].found.values(), key=lambda p: objective({sid: p}))[:cap]
                # Never lose an already better joint combination through individual ranking.
                if incumbent and incumbent[sid].link_ids not in {p.link_ids for p in paths}:
                    paths[-1] = incumbent[sid]
                candidates[sid] = paths
            timings['candidate_ranking'] += (perf_counter() - started) * 1000
            return candidates

        def select(candidates, incumbent=None, deadline=None):
            started = perf_counter()
            combinations = prod(len(paths) for paths in candidates.values())
            rounds = 0
            if combinations <= options['max_combinations']:
                chosen_best = incumbent
                best_key = objective(incumbent) if incumbent is not None else None
                exact = True
                for index, paths in enumerate(product(*(candidates[sid] for sid in pending))):
                    if deadline is not None and index % 64 == 0 and perf_counter() >= deadline:
                        exact = False
                        break
                    trial = dict(zip(pending, paths))
                    trial_key = objective(trial)
                    if best_key is None or trial_key < best_key:
                        chosen_best = trial
                        best_key = trial_key
            else:
                orders = [pending, sorted(pending, key=lambda sid: (-services[sid].requirement.bandwidth_bps, sid)),
                          sorted(pending, key=lambda sid: (len(candidates[sid]), sid))]
                starts = [incumbent] if incumbent else []
                for order in orders:
                    if starts and deadline is not None and perf_counter() >= deadline:
                        break
                    chosen = {}
                    for sid in order:
                        chosen[sid] = min(candidates[sid], key=lambda p: objective({**chosen, sid: p}))
                    starts.append(chosen)
                chosen_best = min(starts, key=objective)
                while rounds < options['max_improvement_rounds']:
                    improved = chosen_best
                    for sid in pending:
                        for path in candidates[sid]:
                            if deadline is not None and perf_counter() >= deadline:
                                break
                            trial = {**chosen_best, sid: path}
                            if objective(trial) < objective(improved):
                                improved = trial
                        if deadline is not None and perf_counter() >= deadline:
                            break
                    if objective(improved) >= objective(chosen_best):
                        break
                    chosen_best = improved
                    rounds += 1
                exact = False
            timings['joint_selection'] += (perf_counter() - started) * 1000
            return chosen_best, exact, rounds, combinations

        cap = options['max_candidates']
        candidates = retain(cap)
        best, exact, rounds, combinations = select(candidates)
        improvement_passes = 0
        deadline = perf_counter() + options['improvement_budget_ms'] / 1000
        while objective(best)[1] > 0:
            if all(not s.stack and len(s.found) <= cap for s in searches.values()):
                stop_reason = 'static_search_exhausted'
                break
            if perf_counter() >= deadline:
                stop_reason = 'improvement_budget_exhausted'
                break
            improvement_passes += 1
            for sid in pending:
                search = searches[sid]
                if search.stack:
                    if search.expanded:
                        budgets[sid] = self._next_budget(budgets[sid])
                    started = perf_counter()
                    search.advance(budgets[sid], deadline)
                    timings['static_search'] += (perf_counter() - started) * 1000
            cap = min(options['max_improved_candidates'], cap * 2)
            candidates = retain(cap, best)
            best, exact, new_rounds, combinations = select(candidates, best, deadline)
            rounds += new_rounds
            if objective(best)[1] == 0:
                stop_reason = 'no_protected_conflict'
                break
            if cap == options['max_improved_candidates'] and all(not s.stack for s in searches.values()):
                stop_reason = 'candidate_cap_reached'
                break
        else:
            stop_reason = 'no_protected_conflict'
        # Improve one service at a time without growing the joint search product.
        started = perf_counter()
        media_deadline = min(deadline, started + 0.010)
        media_changes = []
        loads = loads_of(best)
        for sid in sorted(pending, key=lambda k: -services[k].priority):
            service = services[sid]
            if service.service_type == 'data' or perf_counter() >= media_deadline:
                continue
            search, old = searches[sid], best[sid]
            if search.stack and len(search.found) < options['max_candidates']:
                search.advance(search.expanded + 128, min(media_deadline, perf_counter() + 0.002))
            demand = service.requirement.bandwidth_bps
            old_quality = media_quality(service, old)
            installed = tuple(service.paths or ())
            choice, quality = old, old_quality
            for path in search.found.values():
                if perf_counter() >= media_deadline:
                    break
                extra = len(path.link_ids) - len(old.link_ids)
                if extra > 2:
                    continue
                score = media_quality(service, path)
                gain = score - old_quality
                if score <= quality or (extra > 0 and gain < 0.03):
                    continue
                if old.link_ids == installed and gain <= SWITCH_LOSS.get(service.service_type, 0):
                    continue
                # New resources must have room. Shared hops keep their original load.
                if any(loads.get(r, 0) + protected_load.get(r, 0) + demand > residual[r]
                       for r in path.resource_ids if r not in old.resource_ids):
                    continue
                choice, quality = path, score
            if choice is not old:
                best[sid] = choice
                loads = loads_of(best)
                media_changes.append(sid)
        timings['media_selection'] = (perf_counter() - started) * 1000
        joint_exact = exact
        exact = exact and not media_changes
        complete = all(not s.stack and len(s.found) <= len(candidates[sid])
                       for sid, s in searches.items())
        result.routes = best
        result.link_load_bps = loads_of(best)
        for rid in sorted(protected_load.keys() | result.link_load_bps.keys()):
            pl, fl = protected_load.get(rid, 0), result.link_load_bps.get(rid, 0)
            overload = max(0, pl + fl - residual[rid])
            if overload > 0:
                result.conflicts.append(ResourceConflict(rid, residual[rid], pl, fl, overload,
                                        tuple(sorted(protected_users.get(rid, ()))),
                                        tuple(sid for sid in pending if rid in best[sid].resource_ids)))
        result.protection_feasible = not any(c.protected_service_ids for c in result.conflicts)
        result.solver_info = {'method': 'exact_product' if joint_exact else 'multistart_local_search',
                              'status': 'partial_skipped' if skipped else ('complete_with_conflicts' if result.conflicts else 'complete'),
                              'skipped_services': skipped,
                              'media_changes': media_changes,
                              'search_complete': complete, 'optimal_within_candidate_set': exact,
                              'global_optimal': complete and exact, 'combinations': combinations,
                              'static_candidate_counts': {sid: len(s.found) for sid, s in searches.items()},
                              'search_labels': {sid: s.expanded for sid, s in searches.items()},
                              'cluster_search_labels': {sid: s.cluster_expanded for sid, s in searches.items()},
                              'full_graph_search_labels': {sid: s.full_expanded for sid, s in searches.items()},
                              'qos_bound_prunes': {sid: s.pruned_bounds for sid, s in searches.items()},
                              'first_path_labels': {sid: s.first_path_labels for sid, s in searches.items()},
                              'full_graph_started': {sid: s._full_started for sid, s in searches.items()},
                              'candidate_sources': sources,
                              'search_expansion_counts': {sid: max(0, s.expansions - 1) for sid, s in searches.items()},
                              'improvement_passes': improvement_passes, 'stop_reason': stop_reason,
                              'candidate_cap': cap, 'timings_ms': timings,
                              'retained_candidate_counts': {sid: len(p) for sid, p in candidates.items()},
                              'improvement_rounds': rounds, 'limits': options}
        return {'fallback_result': result, 'all_routes': {**protected, **best}}


def fallback_planner(state: RoutingState) -> dict:
    """Functional entry point for FallbackPlanner."""
    return FallbackPlanner().plan(state)
