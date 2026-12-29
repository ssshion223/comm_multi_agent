"""联合选路测试。穷举基准直接按逐秒状态计算，不调用规划器的评分函数。"""
from itertools import groupby, permutations, product
from random import Random
import unittest

import test_dynamic_reliability as fixture
from resctl_agent.routing.plan_comparison import PlanComparison
from resctl_agent.routing.routing_policy import RoutingPolicy
from resctl_agent.routing.route_planner import RoutePlanner


class ComparisonTest(unittest.TestCase):
    def test_reference_never_drifts(self):
        # 800 → 796 → 793：每次下降均不超过 0.5%，只有前两项满足统一门槛。
        for order in permutations([(800, 160000), (796, 320000), (793, 600000)]):
            compare = PlanComparison(RoutingPolicy(), 1000)
            for f, g in order:
                compare.offer({'s': f}, (f, 0, g/1_000_000, 0, 0, 0, 0), 1)
            self.assertEqual(compare.best, {'s': 796})
            self.assertEqual(compare.report()['reliability_floor'], .796)
            self.assertEqual(compare.reference, .8)

    def test_settings(self):
        for args in [dict(tolerance=1.01), dict(continuity_weight=-1), dict(tolerance=float('nan'))]:
            with self.assertRaises(ValueError):
                RoutingPolicy(**args)

    def setUp(self):
        self.c = fixture.DynamicTest()
        self.c.setUp()
        self.addCleanup(self.c.doCleanups)

    def plan(self, half=0, **args):
        state = self.c.state()
        policy = RoutingPolicy(half_life_s=half, **args)
        return RoutePlanner(state['link_res'], policy=policy).plan(state)['planning_result']

    def test_disjoint_and_zero_tolerance(self):
        self.c.budget.services['TSV1'].paths = []
        self.c.two_paths(60_100_000)
        for options, first in [({}, 'AD'), ({'tolerance': 0}, 'AB'),
                               ({'continuity_weight': 0}, 'AB')]:
            p = self.plan(**options)
            self.assertEqual(p.accepted['TSV1'].link_ids[0], first)
        info = self.plan().solver_info
        self.assertAlmostEqual(info['reliability_reference'], 3.2)
        self.assertAlmostEqual(info['combined_score'], .8 * 3.196 + .2 * info['weighted_continuity'])

    def test_default_policy_combines_decay_and_continuity(self):
        self.c.budget.services['TSV1'].paths = []
        self.c.two_paths(60_100_000)
        state = self.c.state()
        policy = RoutingPolicy()
        result = RoutePlanner(state['link_res'], policy=policy).plan(state)['planning_result']
        info = result.solver_info
        self.assertTrue(info['decay_active'])
        self.assertEqual(info['half_life_s'], 240)
        self.assertEqual(result.accepted['TSV1'].link_ids[0], 'AD')
        self.assertNotAlmostEqual(info['reliability_by_service']['TSV1'],
                                  info['raw_reliability_by_service']['TSV1'])
        self.assertGreaterEqual(info['net_reliability'], info['reliability_floor'])
        self.assertAlmostEqual(info['combined_score'],
                               .8 * info['net_reliability'] + .2 * info['weighted_continuity'])

    def test_priority_guard_and_recovery(self):
        c = self.c
        c.budget.services['TSV2'] = fixture.flow('TSV2', 20, 3)
        c.net.links['AB'].link_qos.bandwidth_bps = 30
        c.record(0)
        c.net.links['AB'].link_qos.bandwidth_bps = 100
        c.record(100)
        info = self.plan().solver_info
        self.assertEqual(info['priority_sum'], 7)
        self.assertEqual(info['reliability_reference'], 0)
        self.assertEqual(info['combined_score'], 0)

    def test_heuristic(self):
        c = self.c
        c.budget.services = {f'TSV{i}': fixture.flow(f'TSV{i}', 8, i) for i in range(1, 9)}
        c.two_paths(60_100_000)
        p = self.plan(switch_fallback_s=0)
        info = p.solver_info
        self.assertEqual(info['status'], 'heuristic_feasible')
        self.assertEqual(info['priority_sum'], 36)
        self.assertGreaterEqual(info['net_reliability'], info['reliability_floor'])
        self.assertEqual(p.link_load_bps, {'pos-AD': 64, 'pos-DC': 64})
        self.assertEqual(self.plan(switch_fallback_s=0).accepted, p.accepted)

    def test_static_and_empty(self):
        self.c.record(0)
        info = self.plan().solver_info
        self.assertEqual(info['combined_score'], info['weighted_reliability'])
        self.assertIsNone(info['weighted_continuity'])
        self.assertEqual(RoutePlanner({}, policy=RoutingPolicy())._plan([]).solver_info['combined_score'], 0)

    def test_exact_against_exhaustive(self):
        c = self.c
        c.add('AD')
        c.add('DC')
        demands = (60, 50, 40, 30)
        priorities = (4, 3, 2, 2)
        ids = [f'TSV{i}' for i in range(4)]
        c.budget.services = {s: fixture.flow(s, d, p) for s, d, p in zip(ids, demands, priorities)}
        rng = Random(35)
        for iteration in range(12):
            c.history = fixture.ReliabilityHistory(0)
            history = []
            for i in range(16):
                caps = (rng.randrange(20, 101), rng.randrange(20, 101))
                history.append(caps)
                for j, lid in enumerate(('AB', 'AD')):
                    c.net.links[lid].link_qos.bandwidth_bps = caps[j]
                c.record(i * 10**6)
            for lid in ('AB', 'AD'):
                c.net.links[lid].link_qos.bandwidth_bps = 100
            c.record(16 * 10**6)
            half = (0, 4, 240)[iteration % 3]
            weights = [2**((i-15)/half) if half else 1 for i in range(16)]
            feasible = []
            for routes in product((-1, 0, 1), repeat=4):
                loads = [sum(d for d, a in zip(demands, routes) if a == j) for j in (0, 1)]
                if max(loads) > 100:
                    continue
                priority = f = g = cost = 0
                for route, value in zip(routes, priorities):
                    if route == -1:
                        continue
                    good = [cap[route] >= loads[route] for cap in history]
                    priority += value
                    if route == 1:
                        cost += value / 100
                    f += value * sum(w for w, ok in zip(weights, good) if ok) / sum(weights)
                    good_time = sum(good)
                    if good_time:
                        squares = sum(len(list(run))**2 for ok, run in groupby(good) if ok)
                        g += value * squares / good_time**2 * min(1, good_time/30)
                feasible.append((priority, f-cost, g))
            top = max(p for p, f, g in feasible)
            best_f = max(f for p, f, g in feasible if p == top)
            combined = max(.8*f+.2*g for p, f, g in feasible if p == top and f >= best_f - abs(best_f)*.005)
            plan = self.plan(half=half)
            info = plan.solver_info
            self.assertEqual(info['method'], 'input_cost_selected_exact_search')
            self.assertEqual(info['priority_sum'], top)
            self.assertAlmostEqual(info['reliability_reference'], best_f)
            self.assertAlmostEqual(info['combined_score'], combined)
            self.assertLessEqual(max(plan.link_load_bps.values()), 100)
