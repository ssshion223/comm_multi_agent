"""第四步的完整方案比较。各次起点、枚举叶子和局部换路共用同一个基准。"""


class PlanComparison:
    def __init__(self, policy, duration):
        self.policy = policy
        self.duration = duration
        self.priority = 0
        self.reference = None
        self.best = {}
        self._frontier = []

    def _floor(self):
        # 极端情况下净分为负，门槛仍必须覆盖基准本身。
        return self.reference - abs(self.reference) * self.policy.tolerance

    def offer(self, chosen, key, priority):
        """统一比较扣除换路代价后的加权可靠性。门槛与综合分共享同一净值。"""
        main, recovered, continuity, neg_peak, neg_changes, neg_cost, penalty = key
        if priority < self.priority:
            return
        net = main / (self.duration or 1) - penalty
        if priority > self.priority:
            self.priority = priority
            self.reference = None
            self._frontier.clear()
        if self.reference is None or net > self.reference:
            self.reference = net
        floor = self._floor()
        if net < floor:
            return

        # 所有起点共用门槛，保留门槛升高后仍可能胜出的方案。
        w = self.policy.continuity_weight if self.duration else 0
        score = (1 - w) * net + w * continuity
        rank = (score, net, recovered, continuity, neg_changes, neg_peak, neg_cost)
        if any(f >= net and other >= rank for f, other, _ in self._frontier):
            return
        self._frontier = [(f, other, plan) for f, other, plan in self._frontier
                          if f >= floor and not (net >= f and rank >= other)]
        self._frontier.append((net, rank, chosen.copy()))
        self.best = max(self._frontier, key=lambda item: item[1])[2]

    def can_prune(self, priority_bound):
        return priority_bound < self.priority

    def report(self):
        return dict(priority_reference=self.priority,
                    reliability_reference=self.reference,
                    reliability_floor=self._floor(),
                    reliability_tolerance=self.policy.tolerance,
                    continuity_weight=self.policy.continuity_weight if self.duration else 0,
                    combined_score=max(rank[0] for _, rank, _ in self._frontier))
