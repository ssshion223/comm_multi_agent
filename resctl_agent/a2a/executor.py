"""Dispatch resource-control A2A commands."""
from a2a_utility import BaseAgentExecutor
from ..body import ResctlAgent
from .serializer import decode_input, to_jsonable


class ResctlAgentExecutor(BaseAgentExecutor):
    def __init__(self, resctl_agent: ResctlAgent):
        super().__init__()
        self.resctl_agent = resctl_agent

    async def dispatch(self, request: dict) -> dict:
        try:
            if not isinstance(request, dict) or request.get("type") != "PLAN_PATH":
                raise ValueError("Unsupported command; expected PLAN_PATH")
            payload = request.get("payload")
            if not isinstance(payload, dict) or not isinstance(payload.get("opsSnapshot"), dict):
                raise ValueError("payload.opsSnapshot must be a complete snapshot object")
            data = decode_input(payload["opsSnapshot"])
            result = await self.resctl_agent.start_async(data)
            route_result = to_jsonable({key: result[key] for key in (
                "planning_result", "fallback_result", "all_routes",
                "submission_receipts", "submission_request_ids", "modified_service_ids")})
            return {"status": "success", "payload": {
                "route_result": route_result,
                "assigned_services": list(result["modified_service_ids"]),
            }, "error": None}
        except Exception as error:
            return {"status": "failed", "payload": None,
                    "error": f"{type(error).__name__}: {error}"}


def create_resctl_agent_executor(resctl_agent: ResctlAgent):
    return ResctlAgentExecutor(resctl_agent)
