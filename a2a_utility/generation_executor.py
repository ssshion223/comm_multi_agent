"""Stable A2A executor that delegates to the current in-process generation."""

import logging

from .a2a_base_agent_executor import BaseAgentExecutor
from .process_lifecycle import switch_id


class GenerationAgentExecutor(BaseAgentExecutor):
    """Keep one A2A endpoint alive while its backing agent instance is replaced."""

    def __init__(self, role: str, controller):
        super().__init__()
        self.role = role
        self.controller = controller

    async def dispatch(self, request: dict) -> dict:
        message_type = request.get("type")
        if message_type == "AGENT_GENERATION":
            return self.controller.generation_status()
        if message_type == "RESTART_AGENT":
            value = switch_id(request)
            return self.controller.request_restart(value)
        try:
            executor = await self.controller.wait_role_executor(self.role)
            return await executor.dispatch(request)
        except Exception as error:
            logging.exception(
                "In-process %s command failed: %s",
                self.role,
                message_type,
            )
            return {
                "status": "failed",
                "payload": None,
                "error": f"{type(error).__name__}: {error}",
            }
