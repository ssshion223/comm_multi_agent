"""In-process transport with the same call interface as AgentClient."""

from collections.abc import Awaitable, Callable
from typing import Any


class LocalAgentClient:
    """Call an agent executor directly without HTTP or A2A transport."""

    def __init__(
        self,
        dispatch: Callable[[dict], Awaitable[dict[str, Any]]],
    ):
        self._dispatch = dispatch

    async def connect(self):
        return None

    async def close(self):
        return None

    async def call(self, data: dict, timeout: float = 120) -> dict[str, Any]:
        # Local calls do not have a transport to time out. Cancelling the
        # awaiting task is the caller's responsibility and propagates normally.
        del timeout
        return await self._dispatch(data)


def create_local_agent_client(executor) -> LocalAgentClient:
    return LocalAgentClient(executor.dispatch)
