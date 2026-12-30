# ==============================
# configuration
# ==============================

import os
import json
import sys
import threading
import time
from contextvars import ContextVar
from pathlib import Path
from uuid import uuid4

# Maximum admitted priority points traded for path stability per event replan.
route_priority_slack = max(0, int(os.getenv("ROUTE_PRIORITY_SLACK", "1")))

# Actual QoS monitoring. Set the interval to 0 to disable background polling.
qos_poll_seconds = max(0.0, float(os.getenv("QOS_POLL_SECONDS", "5")))
qos_failure_samples = max(1, int(os.getenv("QOS_FAILURE_SAMPLES", "3")))
qos_replan_cooldown = max(0.0, float(os.getenv("QOS_REPLAN_COOLDOWN", "30")))

# Local Windows runs write under test only. Containers emit capture-friendly stdout.
metrics_mode = os.getenv("SIM_METRICS", "file" if os.name == "nt" else "stdout")


class SimulationMetrics:
    """One append stream per agent process. Never log headers or raw payloads."""
    def __init__(self):
        self.run_id = ""
        self.role = ""
        self._file = None
        self._lock = threading.Lock()
        self._purpose = ContextVar("sim_query_purpose", default="")
        self._warned = False

    def start(self, role, run_id=None):
        if metrics_mode not in ("file", "stdout"):
            return
        run_id = run_id or uuid4().hex
        if not isinstance(run_id, str) or len(run_id) != 32 or not all(c in "0123456789abcdef" for c in run_id):
            return
        with self._lock:
            if (run_id, role) == (self.run_id, self.role):
                return
            if self._file:
                self._file.close()
                self._file = None
            self.run_id, self.role = run_id, role
        self.emit("start", slack=route_priority_slack, poll_s=qos_poll_seconds,
                  samples=qos_failure_samples, cooldown_s=qos_replan_cooldown)

    def emit(self, kind, **fields):
        if not self.run_id:
            return
        try:
            with self._lock:
                line = json.dumps(dict(run=self.run_id, agent=self.role, ts_us=time.time_ns() // 1000,
                                       kind=kind, **fields), separators=(",", ":"))
                if metrics_mode == "file":
                    if self._file is None:
                        root = Path(__file__).resolve().parents[1] / "test" / "metrics" / self.run_id
                        root.mkdir(parents=True, exist_ok=True)
                        self._file = (root / f"{self.role}-{os.getpid()}.jsonl").open(
                            "a", encoding="utf-8", buffering=1)
                    self._file.write(line + "\n")
                else:
                    print("SIM_METRIC " + line, flush=True)
        except Exception as exc:
            if not self._warned:
                self._warned = True
                print("Simulation metrics unavailable:", type(exc).__name__, file=sys.stderr)

    def get(self, purpose, client, *args, **kwargs):
        token = self._purpose.set(purpose)
        try:
            return client.get_json(*args, **kwargs)
        finally:
            self._purpose.reset(token)

    def purpose(self):
        return self._purpose.get()


metrics = SimulationMetrics()

# Official simulator deployment endpoints; override through environment variables.
llm_url = os.getenv("LLM_BASE_URL", "http://192.168.1.25:10110/v1")
llm_api_key = os.getenv("LLM_API_KEY", "sk-aieval-default-master-key")
llm_model = os.getenv("LLM_MODEL", "CONTEST_LLM")

# simulator client config
sim_base_url = os.getenv("SIM_BASE_URL", "http://192.168.1.25:10100/api/open/v1")
sim_token = os.getenv("SIM_TOKEN", "open-3e3b67617787ba3538fb87f4")
sim_agent_id = os.getenv("SIM_AGENT_ID", "B03-20261109-0008")


# Local agent services; override when agents run in separate containers.
ops_url = os.getenv("OPS_URL", "http://127.0.0.1:9001")
resctl_url = os.getenv("RESCTL_URL", "http://127.0.0.1:9003")
orchestrator_url = os.getenv(
    "ORCHESTRATOR_URL",
    "http://127.0.0.1:9002",
)
