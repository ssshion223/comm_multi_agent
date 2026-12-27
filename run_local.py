"""Launch only the three agents for an already running local simulation."""
import os
import subprocess
import sys
import time
import socket
from pathlib import Path
from urllib.parse import urlsplit
os.environ.setdefault("SIM_BASE_URL", "http://127.0.0.1:28100/api/open/v1")
from config import configuration as cfg

def main(local_only=True):
    urls = (cfg.ops_url, cfg.resctl_url, cfg.orchestrator_url, cfg.sim_base_url, cfg.llm_url)
    if any(urlsplit(u).hostname != "127.0.0.1" for u in (urls if local_only else urls[:3])):
        raise SystemExit("Local launcher accepts only 127.0.0.1 endpoints.")
    if not cfg.sim_token:
        raise SystemExit("Set SIM_TOKEN or restore local_sim/conf/gateway.json.")
    for u in urls[:3]:
        with socket.socket() as sock:
            if sock.connect_ex(("127.0.0.1", urlsplit(u).port)) == 0:
                raise SystemExit(f"Agent already listening: {u}")
    from preflight import check
    check()
    print("Gateway ready. Starting agents with visible logs.", flush=True)
    env = dict(os.environ, NO_PROXY="127.0.0.1,localhost", AGENT_BIND_HOST="127.0.0.1",
               PYTHONDONTWRITEBYTECODE="1")
    procs = []
    try:
        for name in ("ops", "resctl", "orchestrator"):
            procs.append(subprocess.Popen(
                [sys.executable, "-B", "-u", "-m", f"{name}_agent.{name}_run"],
                cwd=Path(__file__).resolve().parent, env=env))
        pending = {urlsplit(u).port for u in urls[:3]}
        deadline = time.monotonic() + 45
        while pending and time.monotonic() < deadline and all(p.poll() is None for p in procs):
            for port in tuple(pending):
                with socket.socket() as sock:
                    sock.settimeout(.25)
                    if sock.connect_ex(("127.0.0.1", port)) == 0:
                        pending.remove(port)
            time.sleep(.25)
        if pending:
            raise SystemExit(f"Agent startup failed; missing listeners: {sorted(pending)}")
        print("READY: OPS / orchestrator / Resctl listening", flush=True)
        while all(p.poll() is None for p in procs):
            time.sleep(1)
        raise SystemExit("An agent exited. Check the terminal output.")
    except KeyboardInterrupt:
        pass
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            p.wait()

if __name__ == "__main__":
    main()
