# ==============================
# configuration
# ==============================

import os

# Official simulator deployment endpoints; override through environment variables.
llm_url = os.getenv("LLM_BASE_URL", "http://host.containers.internal:10110/v1")
llm_api_key = os.getenv("LLM_API_KEY", "sk-aieval-default-master-key")
llm_model = os.getenv("LLM_MODEL", "CONTEST_LLM")

# simulator client config
sim_base_url = os.getenv("SIM_BASE_URL", "http://host.containers.internal:10100/api/open/v1")
sim_token = os.getenv("SIM_TOKEN", "open-3e3b67617787ba3538fb87f4")
sim_agent_id = os.getenv("SIM_AGENT_ID", "B03-20261109-0008")

# Local agent services; override when agents run in separate containers.
ops_url = os.getenv("OPS_URL", "http://127.0.0.1:9001")
resctl_url = os.getenv("RESCTL_URL", "http://127.0.0.1:9003")
orchestrator_url = os.getenv(
    "ORCHESTRATOR_URL",
    "http://127.0.0.1:9002",
)
