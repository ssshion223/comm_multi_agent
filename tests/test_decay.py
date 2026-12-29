"""指数时间积分、容量回放与工作流配置。"""
import os
import unittest
from unittest.mock import patch

import test_dynamic_reliability as fixture
from resctl_agent.routing.dynamic_reliability import DecayWeights, summarize_intervals
from resctl_agent.routing.route_planner import RoutePlanner
from resctl_agent.routing.routing_policy import RoutingPolicy


class DecayTest(unittest.TestCase):
    def setUp(self):
        self.case = fixture.DynamicTest()
        self.case.setUp()
        self.addCleanup(self.case.doCleanups)

    def test_recent_and_old_failure(self):
        decay = DecayWeights(300_000_000, 100)
        for a, b, probability in [(200, 300, 3/7), (0, 100, 6/7)]:
            failed = [(a * 10**6, b * 10**6)]
            stats = summarize_intervals(decay.duration, failed, decay)
            self.assertEqual(stats.good_us, 200_000_000)
            self.assertAlmostEqual(stats.effective_us / decay.duration, probability)
            self.assertEqual(stats.report(decay.duration),
                             summarize_intervals(decay.duration, failed).report(decay.duration))

    def test_overlap_and_extreme_duration(self):
        for duration, half in [(10, 1e9), (2**53, 1), (300, 120)]:
            decay = DecayWeights(duration, half)
            self.assertEqual(summarize_intervals(duration, [], decay).effective_us, duration)
            self.assertEqual(summarize_intervals(duration, [(0, duration)], decay).effective_us, 0)
            self.assertEqual(summarize_intervals(duration, [(1, 4), (3, 5), (5, 8)], decay),
                             summarize_intervals(duration, [(1, 8)], decay))
            self.assertGreater(decay.fraction(duration-1, duration), 0)

    def test_half_life_configuration(self):
        c = self.case
        c.record(0)
        c.batch(300_000_000, fixture.change(200_000_000, 'AB', 'link_down'),
                fixture.change(300_000_000, 'AB', 'link_up'))
        for half, expected in [(0, 2/3), (100, 3/7)]:
            with patch.dict(os.environ, dict(ROUTING_HALF_LIFE_S=str(half))):
                info = c.plan().solver_info
            self.assertEqual(info['decay_active'], half > 0)
            self.assertAlmostEqual(info['weighted_reliability'], 4 * expected)
            self.assertEqual(info['raw_reliability_by_service']['TSV1'], 2/3)
            self.assertAlmostEqual(info['weighted_continuity'], 4.0)

    def test_prefer_earlier_outage(self):
        c = self.case
        c.add('AD')
        c.add('DC')
        c.net.links['AD'].up = False
        c.record(0)
        c.batch(300_000_000, fixture.change(100_000_000, 'AD', 'link_up'),
                fixture.change(200_000_000, 'AB', 'link_down'),
                fixture.change(300_000_000, 'AB', 'link_up'))
        state = c.state()
        for seconds, first in [(0, 'AB'), (60, 'AD'), (120, 'AD'), (240, 'AD'), (480, 'AD')]:
            planner = RoutePlanner(state['link_res'], policy=RoutingPolicy(half_life_s=seconds))
            result = planner.plan(state)['planning_result']
            self.assertEqual(result.accepted['TSV1'].link_ids[0], first)

    def test_joint_load(self):
        c = self.case
        c.budget.services['TSV2'] = fixture.flow('TSV2', 20, 3)
        c.net.links['AB'].link_qos.bandwidth_bps = 30
        c.record(0)
        c.net.links['AB'].link_qos.bandwidth_bps = 100
        c.record(200_000_000)
        c.batch(300_000_000)
        state = c.state()
        for seconds, expected in [(0, 1/3), (50, 48/63)]:
            result = RoutePlanner(state['link_res'], policy=RoutingPolicy(half_life_s=seconds)).plan(state)
            p = result['planning_result']
            self.assertEqual(len(p.accepted), 2)
            self.assertEqual(p.link_load_bps['pos-AB'], 40)
            self.assertEqual(p.solver_info['priority_sum'], 7)
            self.assertAlmostEqual(p.solver_info['weighted_reliability'], 7 * expected)
            self.assertAlmostEqual(p.solver_info['combined_score'], 7 * (.8 * expected + .2))

    def test_recovery_and_invalid_history(self):
        c = self.case
        c.net.links['AB'].up = False
        c.record(0)
        c.batch(100, fixture.change(100, 'AB', 'link_up'))
        with patch.dict(os.environ, {'ROUTING_HALF_LIFE_S': '240'}):
            self.assertEqual(c.score(), 0)
            for data in [{}, {'duration_us': 20}]:
                info = c.plan(data).solver_info
                self.assertEqual(info['reliability_model'], 'fixed')
                self.assertFalse(info['decay_active'])
                self.assertEqual(info['raw_reliability_by_service'], {})

    def test_bad_settings(self):
        for half in [-1, float('nan'), float('inf')]:
            with self.assertRaises(ValueError):
                RoutingPolicy(half_life_s=half)
