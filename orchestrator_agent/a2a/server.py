import os

from a2a.types import AgentSkill
from config.configuration import orchestrator_url

from a2a_utility import create_agent_card, create_agent_server
from .executor import create_orchestrator_agent_executor
from ..body import OrchestratorAgent
DEFAULT_HOST = os.getenv("AGENT_BIND_HOST", "127.0.0.1")
DEFAULT_PORT = 9002

def create_orchestrator_server(
        orchestrator_agent: OrchestratorAgent | None = None,
        host: str = DEFAULT_HOST,
        port: int = DEFAULT_PORT,
        executor=None,
):
    if executor is None:
        if orchestrator_agent is None:
            raise ValueError("orchestrator_agent or executor is required")
        executor = create_orchestrator_agent_executor(
            orchestrator_agent=orchestrator_agent
        )
    agent_card = create_agent_card(
        name="orchestrator_agent",
        description=(
            "coordinates network perception, resource-control"
        ),
        url=orchestrator_url.rstrip("/") + "/" if host == "0.0.0.0" else f"http://{host}:{port}/",
        skills=[
            AgentSkill(
                id="network_operations_orchestration",
                name="Network Operations Orchestration",
                description=(
                    "coordinates OpsAgent and ResctlAgent to process"
                ),
                tags=["orchestration", "network", "multi-agent", "a2a"],
                input_modes=["application/json"],
                output_modes=["application/json"],
                examples=[
                    (
                        '{"type":"ORCHESTRATE_INITIALIZE",'
                        '"payload":{}}'
                    ),
                    (
                        '{"type":"ORCHESTRATE_NETWORK_EVENT",'
                        '"payload":{}}'
                    )
                ],
            ),
            AgentSkill(
                id="failure_recovery",
                name="Failure Recovery Planning",
                description=(
                    "Diagnoses orchestration failures and selects "
                    "retry, fallback, or termination actions."
                ),
                tags=[
                    "recovery",
                    "failure",
                    "llm",
                ],
                input_modes=["application/json"],
                output_modes=["application/json"],
                examples=[
                    (
                        '{"type":"RECOVER_FROM_ERROR",'
                        '"payload":{"error":"OPS_UNAVAILABLE"}}'
                    ),
                ]
            )
        ]
    )
    return create_agent_server(
        agent_executor=executor,
        agent_card=agent_card,
        host=host,
        port=port
    )
