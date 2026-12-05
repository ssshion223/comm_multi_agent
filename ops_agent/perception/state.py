from typing import TypedDict
from ..data_class import OpsSnapshot


class PerceptionGraphState(TypedDict, total=False):
    initial_acquired: bool = False
    sync_net_state: bool = False
    link_assessment: bool = False
    build_snapshot: bool = False
    event_count: int
    snapshot: OpsSnapshot
    error: str | None = None