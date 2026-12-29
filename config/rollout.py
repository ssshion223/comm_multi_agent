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
