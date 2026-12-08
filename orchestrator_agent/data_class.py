from dataclasses import dataclass
from typing import Any, TypedDict
# @dataclass
# class WorkflowState(TypedDict):
#     # for llm input
#     ops_initialized: bool
#     route_initialized: bool
#     total_poll_interval: float
#     event_poll_start: bool
#     event_trigger: bool
#     has_affected_service: bool

#     error: str | None
#     action: str
#     # for agent context
#     link_res: Any
#     network_topo: Any
#     clusters_graph: Any
#     affected_services: Any



@dataclass(frozen=True)
class Decision:
    action: str

class InitializationError(RuntimeError):
    pass