"""Common server entrypoint: ``python -m comm_agent_run``.

The deployment's common ``single_run.sh`` starts this module.  It keeps the
three optimise agent supervisors alive in one foreground process so their
existing scenario-generation switching keeps working unchanged.
"""

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROLES = ("ops", "resctl", "orchestrator")


def main():
    if hasattr(os, "setsid"):
        try:
            os.setsid()
        except OSError:
            pass
    root = Path(__file__).resolve().parent
    env = os.environ.copy()
    env.setdefault("PYTHONDONTWRITEBYTECODE", "1")
    env.setdefault("PYTHONUTF8", "1")
    children = {}
    stopping = False

    def start(role):
        module = f"{role}_agent.{role}_run"
        children[role] = subprocess.Popen(
            [sys.executable, "-B", "-u", "-m", "tools.agent_supervisor", module],
            cwd=str(root),
            env=env,
            stdin=subprocess.DEVNULL,
        )

    def request_stop(signum, frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    if hasattr(signal, "SIGHUP"):
        # run_nolog.sh/single_run.sh start this in the background without
        # nohup; keep the agents alive if their parent shell/session exits.
        signal.signal(signal.SIGHUP, signal.SIG_IGN)

    for role in ROLES:
        start(role)

    try:
        while not stopping:
            time.sleep(0.5)
            for role, child in list(children.items()):
                if child.poll() is not None and not stopping:
                    time.sleep(0.2)
                    if not stopping:
                        start(role)
    finally:
        for child in children.values():
            if child.poll() is None:
                try:
                    child.terminate()
                except ProcessLookupError:
                    pass
        deadline = time.monotonic() + 15.0
        for child in children.values():
            if child.poll() is None:
                try:
                    child.wait(timeout=max(0.0, deadline - time.monotonic()))
                except subprocess.TimeoutExpired:
                    child.kill()
        for child in children.values():
            if child.poll() is None:
                try:
                    child.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    pass


if __name__ == "__main__":
    main()
