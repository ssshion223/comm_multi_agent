"""按当前方案回放本场历史。在同一时段检查全路径，保留故障的相关性。"""
from math import exp, expm1, fsum, hypot, isfinite, log
from typing import NamedTuple

from .routing_policy import RoutingPolicy


class PathHistory(NamedTuple):
    """同一观测期内的路径统计。平方和保留为整数，比较时无需浮点舍入。"""
    good_us: int
    sum_good_squared: int
    bad_intervals: int
    longest_bad_us: int
    current_good_us: int
    decayed_us: float | None = None  # 归一化为 T × R，原合格时长保持不变

    @property
    def effective_us(self):
        return self.good_us if self.decayed_us is None else self.decayed_us

    @property
    def continuity(self):
        # 条件为两个采样点都落在合格时间内。全程不合格时没有连续性证据。
        return self.sum_good_squared / self.good_us**2 if self.good_us else 0.0

    def supported_continuity(self, min_good_us):
        if self.good_us >= min_good_us:
            return self.continuity
        return self.continuity * (self.good_us / min_good_us)

    def report(self, duration):
        return dict(good_us=self.good_us, bad_us=duration-self.good_us,
                    bad_intervals=self.bad_intervals, longest_bad_us=self.longest_bad_us,
                    current_good_us=self.current_good_us,
                    continuity=self.continuity)


class DecayWeights:
    """每个合格段 [a,b) 的指数积分占整个观测期积分的比例。"""

    def __init__(self, duration, half_life_s):
        self.duration = duration
        self.rate = (log(2) / 1_000_000) / half_life_s
        self.normalizer = -expm1(-self.rate * duration)
        self.ends = {duration: 1.0}

    def fraction(self, a, b):
        if b not in self.ends:
            self.ends[b] = exp(-self.rate * (self.duration - b))
        return self.ends[b] * (-expm1(-self.rate * (b - a)) / self.normalizer)


def summarize_intervals(duration, failed, decay=None):
    """计算不合格区间的并集及连续合格段长度。相邻故障之间没有合格时间。"""
    good = squared = count = longest = end = 0
    pieces = [] if decay else None
    begin = None
    for a, b in sorted(failed):
        if begin is None or a > end:
            gap = a - end
            if decay and gap:
                pieces.append(decay.fraction(end, a))
            good += gap
            squared += gap * gap
            begin = a
            count += 1
        end = max(end, b)
        longest = max(longest, end - begin)
    tail = duration - end
    effective = None
    if decay:
        if tail:
            pieces.append(decay.fraction(end, duration))
        effective = min(1.0, fsum(pieces)) * duration
    return PathHistory(good + tail, squared + tail * tail, count, longest, tail, effective)


def _time(value):
    # A2A protobuf 数字可能以浮点数形式到达。
    if type(value) not in (int, float) or not (0 < value <= 2**53 and int(value) == value):
        raise ValueError("invalid microsecond offset")
    return int(value)


def _validated(history, topology):
    duration = _time(history["duration_us"])
    links = history["links"]
    if not isinstance(links, dict):
        raise ValueError("missing link histories")
    for lid, rows in links.items():
        if lid not in topology.links or not isinstance(rows, (tuple, list)):
            raise ValueError("unknown history link")
        previous = 0
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) != 8:
                raise ValueError("invalid history row")
            end = _time(row[0])
            if (end <= previous or type(row[1]) is not bool
                    or any(type(x) not in (int, float) or not isfinite(x) or x < 0
                           for x in row[2:]) or row[5] > 1):
                raise ValueError("invalid link state or interval")
            previous = end
        if previous != duration:
            raise ValueError("incomplete history")
    return duration, links


def _meets(rows, target):
    # 与 PathFinder._extend / _feasible 同一口径。带宽在联合分配后另算。
    delay = jitter = ber = loss = 0.0
    for _, d, j, b, p in rows:
        delay += d
        jitter = hypot(jitter, j)
        ber += b
        loss += (1 - loss) * p
    return (delay <= target.delay_ms + 1.0 and jitter <= target.jitter_ms + 1e-9
            and ber <= target.ber + 1e-12 and loss <= target.packet_loss_rate + 1e-9)


class DynamicReliability:
    """缓存只在一次规划内有效。缺少历史或历史不完整时整轮回退。"""
    def __init__(self, history, topology, capacity, max_load=None, *, policy=None):
        self.decay = None
        self.duration = 0
        self.reason = "no_history"
        self.profiles = {}
        self.qos = {}
        self.limits = {}
        if not history or topology is None:
            return
        try:
            self.duration, links = _validated(history, topology)
        except (ValueError, KeyError, TypeError, OverflowError):
            self.reason = "invalid_history"
            return
        self.reason = None
        half_life = (policy or RoutingPolicy.from_env()).half_life_s
        if half_life:
            self.decay = DecayWeights(self.duration, half_life)
        # 当前方案的单向负载不会大于所有候选使用者的总需求或当前容量。
        # 忽略历史上高于该上界的带宽变化，不影响任何可行方案的评分。
        for lid, edge in topology.links.items():
            pos, neg = "pos-" + lid, "neg-" + lid
            if max_load is not None and pos not in max_load and neg not in max_load:
                continue
            q = edge.link_qos
            live = (edge.up and topology.nodes[edge.src_node_id].online
                    and topology.nodes[edge.dst_node_id].online and q.bandwidth_bps > 0)
            current = (self.duration, live, q.delay_ms, q.jitter_ms, q.ber,
                       q.packet_loss_rate, capacity[pos], capacity[neg])
            series = links.get(lid, (current,))
            self.qos[lid] = self._qos_series(series, current)
            for rid, col in ((pos, 6), (neg, 7)):
                ceiling = capacity[rid] if max_load is None else min(capacity[rid], max_load.get(rid, 0))
                limits = self.limits[rid] = []
                start = 0
                for row in series:
                    end = int(row[0])
                    if not row[1] or row[col] < ceiling:
                        limits.append((start, end, row[col] if row[1] else -1))
                    start = end

    @staticmethod
    def _qos_series(series, current):
        # 断链区间在 limits 中必定失败，此处沿用上一个参数值，避免重复切段。
        last = current[2:6]
        merged = []
        for row in series:
            values = row[2:6] if row[1] else last
            values = tuple(values)
            if merged and values == last:
                merged.pop()
            merged.append((int(row[0]), *values))
            last = values
        return merged

    def _profile(self, path, target):
        # 仅在端到端 QoS 参数变化时重新聚合。每条路径只做一次。
        series = [iter(self.qos[lid]) for lid in path.link_ids]
        rows = [next(it) for it in series]
        failed = []
        start = 0
        while start < self.duration:
            end = min((row[0] for row in rows), default=self.duration)
            if not _meets(rows, target):
                failed.append((start, end))
            if end < self.duration:
                for i, row in enumerate(rows):
                    if row[0] == end:
                        rows[i] = next(series[i])
            start = end

        # 断链或单业务自身就超过容量的时段必定失败。其余时段取决于共享负载。
        shared = {}
        for rid in path.resource_ids:
            for start, end, limit in self.limits[rid]:
                if limit < target.bandwidth_bps:
                    failed.append((start, end))
                else:
                    shared.setdefault(rid, []).append((start, end, limit))
        if not shared:
            return summarize_intervals(self.duration, failed, self.decay)
        return failed, shared, {}

    def statistics(self, service, path, loads):
        """loads 是当前方案所有已分配测试业务的单向总负载，单位 bit/s。"""
        key = (service.service_id, path.resource_ids)
        profile = self.profiles.get(key)
        if profile is None:
            profile = self.profiles[key] = self._profile(path, service.requirement)
        if isinstance(profile, PathHistory):
            return profile
        fixed, shared, cache = profile
        demand = tuple(loads[rid] for rid in shared)
        if demand not in cache:
            failed = fixed.copy()
            for rid, intervals in shared.items():
                load = loads[rid]
                failed.extend((a, b) for a, b, limit in intervals if load > limit)
            cache[demand] = summarize_intervals(self.duration, failed, self.decay)
        return cache[demand]

    def score(self, service, path, loads):
        """兼容第一版对单条路径的查询。"""
        return self.statistics(service, path, loads).effective_us / self.duration
