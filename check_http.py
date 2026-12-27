"""Loopback-only, real HTTP + A2A process test. No simulator or SSH connection."""
import os
import json
import threading
import socket
import sys
import subprocess
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit
from replay_local import read, path_data

ROOT = Path(__file__).resolve().parent
HOST = "127.0.0.1"
TOPO = read("net-topo.json")
for node in TOPO["nodes"]:
    node.setdefault("status", "online")
for edge in TOPO["links"]:
    edge.setdefault("status", "up")
paths = {s["serviceId"]: s["paths"][0]["links"] for s in read("service-paths.json")["services"]}
items = {s["serviceId"]: dict(s, status="running", path=path_data(paths[s["serviceId"]]))
         for s in read("bg-service.json")}
posts, polls, confirmations = [], [], set()
stress = "--stress" in sys.argv
heartbeat_only = "--heartbeat" in sys.argv
additions = [e["attrs"] for e in read("scripts/script-04.json") if e["eventType"] == "service_adjust"]
edges = {x["linkId"]: x for x in TOPO["links"]}
blocked_posts = []
failed_intervals = []
change_count = 0
added = next(e["attrs"] for e in read("scripts/script-04.json") if e["eventType"] == "service_adjust")
new = added["serviceId"]
sent = False


class Mock(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            pass  # a test child with an idle keep-alive socket exited

    def log_message(self, *args):
        pass

    def send(self, data):
        payload = json.dumps(data).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def do_GET(self):
        global sent, change_count
        key = urlsplit(self.path).path.removeprefix("/api/open/v1")
        if key == "/topology":
            data = {"nodes": TOPO["nodes"]}
        elif key == "/links":
            data = {"links": TOPO["links"]}
        elif key == "/services":
            data = {"services": [{"serviceId": s} for s in items]}
        elif key == "/events":
            polls.append(time.monotonic())
            i = len(polls)
            # Repeated successful, observable, but unchanged node status.
            evs = [dict(eventId=f"heartbeat-{i}", tsUs=100+i, type="node_state_changed",
                        payload=dict(nodeId="GND001", state="online"))]
            if stress:
                # At 5 Hz, change real parameters even while plans are computing.
                if i <= 32:
                    for lid in ("L00002", "L00119", "L00123"):
                        q = edges[lid]["params"]
                        q["delayMs"] += .25 if i % 2 else -.25
                        evs.append(dict(eventId=f"pulse-{i}-{lid}", tsUs=100+i,
                                        type="link_state_changed", payload=dict(
                                            linkId=lid, event="param_change", params=dict(q))))
                if i == 7:
                    for spec in additions:
                        sid = spec["serviceId"]
                        items[sid] = dict(spec, path=None, status="running")
                        evs.append(dict(eventId="add-"+sid, tsUs=100+i, type="service_state_changed",
                                        payload=dict(serviceId=sid, status="running", pathChanged=True)))
                if i in (14, 29):
                    for lid in ("L00093", "L00122"):
                        status = "down" if i == 14 else "up"
                        edges[lid]["status"] = status
                        evs.append(dict(eventId=f"switch-{i}-{lid}", tsUs=100+i,
                                        type="link_state_changed", payload=dict(linkId=lid, event="link_"+status)))
                change_count += len(evs) - 1
            elif posts and not sent and not heartbeat_only:
                items[new] = dict(added, path=None, status="running")
                evs.append(dict(eventId="new-test", tsUs=100+i, type="service_state_changed",
                                payload=dict(serviceId=new, status="running", pathChanged=True)))
                sent = True
            data = {"events": evs, "nextSinceTsUs": 100+i}
        elif key.startswith("/services/"):
            sid = key.split("/")[2]
            data = items[sid]
            if key.endswith("/path"):
                data = data["path"]
                if data and data["pathId"] != "P00000":
                    confirmations.add(data["pathId"])
        else:
            return self.send_error(404)
        self.send(dict(code=0, data=data, tsUs=100))

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path.endswith("/chat/completions"):
            return self.send(dict(id="mock", model="mock", created=0, object="chat.completion",
                                  choices=[dict(index=0, finish_reason="stop",
                                                message=dict(role="assistant", content="OK"))]))
        assert self.path.startswith("/api/open/v1/services/") and self.path.endswith("/path")
        sid = self.path.split("/")[-2]
        assert sid.startswith("TSV") and body["segments"]
        assert items[sid].get("path") is None or items[sid]["path"]["segments"] != body["segments"]
        if any(edges[x["id"]]["status"] == "down" for x in body["segments"]):
            blocked_posts.append(sid)
        posts.append(sid)
        if stress and 14 <= len(polls) < 29:
            failed_intervals.append(sid)
        pid = "P" + str(len(posts))
        items[sid]["path"] = dict(pathId=pid, segments=body["segments"])
        self.send(dict(code=0, data=dict(result="accepted", pathId=pid)))


def log_reader(stream, name, lines):
    for line in stream:
        if any(k in line for k in ("ERROR", "Traceback", "Error:", "BATCH", "OPS_READY", "POST_RESPONSE")):
            lines.append((name, line.strip()[:170]))


def main():
    legacy = "--legacy-copy" in sys.argv
    cwd = ROOT.parent / "post_check_legacy" if legacy else ROOT
    assert cwd.is_dir()
    server = ThreadingHTTPServer((HOST, 0), Mock)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://{HOST}:{server.server_port}"
    env = dict(os.environ, SIM_TOKEN="loopback-test", SIM_BASE_URL=url+"/api/open/v1",
               AGENT_BIND_HOST=HOST, LLM_BASE_URL=url+"/v1", NO_PROXY="*", no_proxy="*",
               PYTHONDONTWRITEBYTECODE="1", PYTHONUTF8="1", AGENT_CONTROL_SOCKET="")
    children, lines, sockets = [], [], []
    for i, name in enumerate(("OPS", "ORCHESTRATOR", "RESCTL"), 9001):
        s = socket.socket()
        sockets.append(s)
        s.bind((HOST, i if legacy else 0))
        port = str(s.getsockname()[1])
        env[name+"_PORT"] = port
        env[name+"_URL"] = f"http://{HOST}:{port}"
    for s in sockets:
        s.close()
    try:
        for name in ("ops", "resctl", "orchestrator"):
            p = subprocess.Popen([sys.executable, "-B", "-u", "-m", name+"_agent."+name+"_run"],
                                 env=env, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                 text=True, encoding="utf8", errors="replace")
            children.append(p)
            threading.Thread(target=log_reader, args=(p.stdout, name, lines), daemon=True).start()
        start = time.monotonic()
        while time.monotonic() - start < 45 and all(p.poll() is None for p in children):
            if len(polls) >= (80 if stress else 46):
                break
            time.sleep(.1)
        print("legacy" if legacy else "optimized", "polls", len(polls), "POSTs", len(posts),
              "unique_path_confirms", len(confirmations), "services", posts[:8],
              "changes", change_count, "blocked_posts", blocked_posts, "during_fault", failed_intervals,
              "add_posts", [s for s in posts if s in {x["serviceId"] for x in additions}])
        for entry in lines[-3:]:
            print(*entry)
        assert len(polls) >= 46
        if not legacy:
            assert posts and not blocked_posts
            if stress:
                assert len(polls) >= 80
                assert all(items[x["serviceId"]]["path"] for x in additions)
            elif not heartbeat_only:
                assert posts.count(new) == 1
    finally:
        for p in children:
            if p.poll() is None:
                p.terminate()
        for p in children:
            p.wait()
        server.shutdown()


if __name__ == "__main__":
    main()
