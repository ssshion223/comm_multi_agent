import os

from a2a.types import AgentSkill
from config.configuration import ops_url

from a2a_utility import (
    create_agent_card,
    create_agent_server
)
from ..body import OpsAgent
from .executor import create_ops_agent_executor

DEFAULT_HOST = os.getenv("AGENT_BIND_HOST", "127.0.0.1")
DEFAULT_PORT = int(os.getenv("OPS_PORT", "9001"))

def create_ops_server(
        ops_agent: OpsAgent, 
        host: str = DEFAULT_HOST, 
        port: int = DEFAULT_PORT
    ):
    agent_card = create_agent_card(
        name="ops_agent",
        description="suibianxiede",
        url=ops_url.rstrip("/") + "/" if host == "0.0.0.0" else f"http://{host}:{port}/",
        skills=[
            AgentSkill(
                id="ops_initialize",
                name="Initialize Ops",
                description="suibianxiede",
                tags=["network", "perception", "initialize"],
                input_modes=["application/json"],
                output_modes=["application/json"],
                examples=['{"type": "OPS_INITIALIZE", "payload": {}}']
            ),
            AgentSkill(
                id="ops_sync_net_state",
                name="Sync Netwokr State",
                description="suibianxiede",
                tags=["network", "perception", "sync state"],
                input_modes=["application/json"],
                output_modes=["application/json"],
                examples=['{"type": "OPS_SYNC_NET_STATE", "payload": {}}']
            )
        ]
    )
    agent_executor = create_ops_agent_executor(ops_agent=ops_agent)
    return create_agent_server(
        agent_executor=agent_executor,
        agent_card=agent_card,
        host=host,
        port=port
    )

