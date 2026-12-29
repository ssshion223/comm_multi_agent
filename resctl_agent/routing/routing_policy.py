"""第四步选路参数。每次创建规划器读取一次，避免同一轮的配置发生变化。"""
from dataclasses import dataclass
from math import isfinite
from os import getenv


@dataclass(frozen=True)
class RoutingPolicy:
    half_life_s: float = 240.0
    tolerance: float = 0.005
    continuity_weight: float = 0.20
    horizon_s: float = 100.0
    switch_fallback_s: float = 1.0
    continuity_min_good_s: float = 30.0

    def __post_init__(self):
        if not isfinite(self.half_life_s) or self.half_life_s < 0:
            raise ValueError("ROUTING_HALF_LIFE_S must be finite and non-negative")

        if not isfinite(self.horizon_s) or self.horizon_s <= 0:
            raise ValueError("ROUTING_HORIZON_S must be finite and positive")
        for value in (self.switch_fallback_s, self.continuity_min_good_s):
            if not isfinite(value) or value < 0:
                raise ValueError("Switch cost and minimum good time must be finite and non-negative")
        if not 0 <= self.tolerance <= 1 or not 0 <= self.continuity_weight <= 1:
            raise ValueError("Tolerance and continuity weight must be in [0, 1]")

    @classmethod
    def from_env(cls):
        return cls(half_life_s=float(getenv("ROUTING_HALF_LIFE_S", cls.half_life_s)),
                   tolerance=float(getenv("ROUTING_TOLERANCE", cls.tolerance)),
                   continuity_weight=float(getenv("ROUTING_CONTINUITY_WEIGHT", cls.continuity_weight)),
                   horizon_s=float(getenv("ROUTING_HORIZON_S", cls.horizon_s)),
                   switch_fallback_s=float(getenv("ROUTING_SWITCH_FALLBACK_S", cls.switch_fallback_s)),
                   continuity_min_good_s=float(getenv("ROUTING_CONTINUITY_MIN_GOOD_S",
                                                      cls.continuity_min_good_s)))
