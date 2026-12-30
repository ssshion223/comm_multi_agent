"""Local scheduling policy. No service IDs, scenario scripts or evaluator data."""
from dataclasses import dataclass

STARTUP_SECONDS = 300.0
INITIAL_WINDOW = 4  # three normal slots plus one held for an emergency
MAX_WINDOW = 6
CONFIRM_TIMEOUT = 120.0


@dataclass(frozen=True)
class FeedbackPolicy:
    healthy: int
    unhealthy: int
    cooldown: int
    review: int
    retry_limit: int
    switch_backoff: int


STARTUP = FeedbackPolicy(10, 4, 20, 20, 30, 60)
STEADY = FeedbackPolicy(12, 6, 60, 45, 60, 180)

# Seconds unless otherwise specified. These are routing heuristics, not scores.
SWITCH_SETTLE = 5.
OBSERVE_MIN = 15.
OBSERVE_MAX = 30.
MIN_SAMPLES = 3
RATE_DROP = .20
FAILED_HOLDS = (120., 300., 600.)
ROLLBACK_TTL = 45.
MIN_GAIN = .15
