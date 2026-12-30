from typing import TypedDict, Literal
from dataclasses import dataclass


class OrchestrateGraphState(TypedDict):
    next_action: Literal[
        "invoke_ops",
        "invoke_resctl",
        "recovery",
        "end"
    ]
    ops_message_type: Literal[
        "OPS_INITIALIZE",
        "OPS_SYNC_NET_STATE",
        "OPS_REPORT_CONTEXT"
    ] | None
    resctl_message_type: Literal["PLAN_PATH"] | None
    initialization: bool
    ops_initialized: bool
    ops_snapshot: dict | None
    assigned_services: list[str] | None
    report_job_submitted: bool
    ack_seq: int | None
    recovery_hints: dict
    confirmed_changes: dict
    follow_up: bool
    submission_interrupted: bool
    error: str | None

@dataclass
class Decision:
    next_action: str
    ops_message_type: str | None = None
    resctl_message_type: str | None = None
