# ==============================
# configuration
# ==============================

import os
import json
from pathlib import Path

# Official simulator deployment endpoints; override through environment variables.
llm_url = os.getenv("LLM_BASE_URL", "http://127.0.0.1:10110/v1")
llm_api_key = os.getenv("LLM_API_KEY", "not-set")
llm_model = os.getenv("LLM_MODEL", "CONTEST_LLM")

# simulator client config
sim_base_url = os.getenv("SIM_BASE_URL", "http://127.0.0.1:10100/api/open/v1")
sim_token = os.getenv("SIM_TOKEN", "")
_local_conf = Path(__file__).resolve().parents[2] / "local_sim/conf/gateway.json"
if not sim_token and sim_base_url.rstrip("/") == "http://127.0.0.1:28100/api/open/v1" and _local_conf.is_file():
    sim_token = json.loads(_local_conf.read_bytes())["openTokens"][0]
sim_agent_id = os.getenv("SIM_AGENT_ID", "B03-20261109-0008")

# Local agent services; override when agents run in separate containers.
ops_url = os.getenv("OPS_URL", "http://127.0.0.1:9001")
resctl_url = os.getenv("RESCTL_URL", "http://127.0.0.1:9003")
orchestrator_url = os.getenv(
    "ORCHESTRATOR_URL",
    "http://127.0.0.1:9002",
)
