# ==============================
# configuration
# ==============================

import os
import json
from pathlib import Path

# Official simulator deployment endpoints; override through environment variables.
llm_url = os.getenv("LLM_BASE_URL", "http://127.0.0.1:10110/v1")
llm_api_key = os.getenv("LLM_API_KEY", "")
llm_model = os.getenv("LLM_MODEL", "CONTEST_LLM")

_SERVER_SIM_URLS = ("http://127.0.0.1:10100/api/open/v1",
                    "http://192.168.1.25:10100/api/open/v1")
_SERVER_LLM_URLS = ("http://127.0.0.1:10110/v1",
                    "http://192.168.1.25:10110/v1")
# Built-in defaults for the standard same-host server deployment.  Priority:
# environment variable > config/server.private.json > built-in server default.
# Keeping the standard values here means a fresh git pull on the server needs
# no local config edit; the local 28100 harness still reads its own token.
_DEFAULT_SERVER_SIM_TOKEN = "open-3e3b67617787ba3538fb87f4"
_DEFAULT_SERVER_LLM_API_KEY = "sk-aieval-default-master-key"

# simulator client config
sim_base_url = os.getenv("SIM_BASE_URL", "http://127.0.0.1:10100/api/open/v1")
sim_token = os.getenv("SIM_TOKEN", "")
_local_conf = Path(__file__).resolve().parents[2] / "local_sim/conf/gateway.json"
if not sim_token and sim_base_url.rstrip("/") == "http://127.0.0.1:28100/api/open/v1" and _local_conf.is_file():
    sim_token = json.loads(_local_conf.read_bytes())["openTokens"][0]
elif not sim_token and sim_base_url.rstrip("/") in _SERVER_SIM_URLS:
    _private = Path(__file__).with_name("server.private.json")
    if _private.is_file():
        _defaults = json.loads(_private.read_bytes())
        sim_token = sim_token or _defaults["sim_token"]
        if llm_url.rstrip("/") in _SERVER_LLM_URLS:
            llm_api_key = llm_api_key or _defaults["llm_api_key"]
if not sim_token and sim_base_url.rstrip("/") in _SERVER_SIM_URLS:
    sim_token = _DEFAULT_SERVER_SIM_TOKEN
if not llm_api_key and llm_url.rstrip("/") in _SERVER_LLM_URLS:
    llm_api_key = _DEFAULT_SERVER_LLM_API_KEY
llm_api_key = llm_api_key or "not-set"
sim_agent_id = os.getenv("SIM_AGENT_ID", "B03-20261109-0008")

# Local agent services; override when agents run in separate containers.
ops_url = os.getenv("OPS_URL", "http://127.0.0.1:9001")
resctl_url = os.getenv("RESCTL_URL", "http://127.0.0.1:9003")
orchestrator_url = os.getenv(
    "ORCHESTRATOR_URL",
    "http://127.0.0.1:9002",
)

