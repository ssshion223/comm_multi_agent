"""In-memory integration check. No network, evaluator, or future path labels."""
import asyncio
import sys
import os
os.environ.setdefault("SIM_TOKEN", "offline-test")
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import json
import time
import queue

from ops_agent.perception.workflow import PerceptionWorkflow
from ops_agent.perception import feedback
from ops_agent.a2a.executor import OpsAgentExecutor
from orchestrator_agent.orchestrate.workflow import OrchestrateWorkflow
from resctl_agent.a2a.executor import ResctlAgentExecutor
from resctl_agent.body import ResctlAgent
from resctl_agent.routing import route_submitter as submit

ROOT = Path(__file__).resolve().parent
SC = ROOT.parent / "logs/data/scenarios/sce20261224-conf06/sce07"


def read(name):
    return json.loads((SC / name).read_bytes())


def path_data(links, pid="P00000"):
    return dict(pathId=pid, segments=[dict(type="link", id=k) for k in links])


class Peer:
    def __init__(self, executor):
        self.executor = executor

    async def call(self, msg, **kwargs):
        result = await self.executor.dispatch(json.loads(json.dumps(msg)))
        assert result["status"] in ("accept", "success", "interrupted"), result.get("error")
        return result


class Transport:
    def __init__(self, wf):
        self.wf = wf
        self.posts = []
        self.details = {}
        self.time = 0

    def get_json(self, path):
        sid = path.split("/")[2]
        item = self.details[sid]
        return dict(code=0, data=item["path"] if path.endswith("/path") else item)

    def post_json(self, path, body):
        sid = path.split("/")[2]
        links = [s["id"] for s in body["segments"]]
        record = self.details[sid]
        old = (record.get("path") or {}).get("segments", [])
        assert links != [s["id"] for s in old], ("duplicate", sid)
        topo = self.wf.topology_manager.topology
        node = record["srcNodeId"]
        seen = {node}
        for lid in links:
            link = topo.links[lid]
            assert link.up and topo.nodes[node].online
            assert node in (link.src_node_id, link.dst_node_id)
            node = link.dst_node_id if node == link.src_node_id else link.src_node_id
            assert node not in seen
            seen.add(node)
        assert node == record["dstNodeId"] and topo.nodes[node].online
        self.posts.append((self.time, sid))
        pid = "P" + str(len(self.posts))
        record["path"] = path_data(links, pid)
        self.wf.network_sensor.event_queue.put([dict(type="service_state_changed",
            payload=dict(serviceId=sid, status="running", pathChanged=True))])
        return dict(code=0, data=dict(pathId=pid, result="accepted"))


def setup():
    wf = PerceptionWorkflow(queue.Queue())
    tm, ba = wf.topology_manager, wf.link_budget_analyzer
    t = read("net-topo.json")
    for n in t["nodes"]:
        n.setdefault("status", "online")
    for e in t["links"]:
        e.setdefault("status", "up")
    tm.topology = tm._build_global_topology(t, t)
    tm.cluster_graph = tm._build_cluster_graph()
    api = Transport(wf)
    wf.network_sensor.client.close()
    wf.network_sensor.client = api
    # Only use T0 path 1. No postEvents values enter the agents.
    paths = {x["serviceId"]: x["paths"][0]["links"]
             for x in read("service-paths.json")["services"]}
    for s in read("bg-service.json"):
        sid = s["serviceId"]
        api.details[sid] = dict(s, status="running", path=path_data(paths[sid]))
    raw = {sid: dict(code=0, data=item) for sid, item in api.details.items()}
    tm.bind_uav_masters(ba.load_services(tm.topology, raw))
    ba.start_qos_retry = lambda _: None
    wf._initial_ready = True
    ops = SimpleNamespace(perception_workflow=wf, perception_sync_net_state=wf.perception_sync_net_state,
                          perception_initial_acquire=wf.perception_initialize,
                          report_event_queue=wf.report_event_queue, report_job_queue=asyncio.Queue())
    router = ResctlAgent(api)
    flow = OrchestrateWorkflow(Peer(OpsAgentExecutor(ops)), Peer(ResctlAgentExecutor(router)))
    return wf, api, flow


def inject(api, e, index):
    a, kind = e["attrs"], e["eventType"]
    if kind == "link_param_change":
        event = dict(type="link_state_changed", payload=dict(event="param_change",
                     linkId=a["linkId"], params=a))
    elif kind == "link_state":
        event = dict(type="link_state_changed", payload=dict(linkId=a["linkId"], event="link_"+a["state"]))
    elif kind == "service_adjust":
        assert a["op"] == "add"
        api.details[a["serviceId"]] = dict(a, path=None, status="running")
        event = dict(type="service_state_changed", payload=dict(serviceId=a["serviceId"],
                     status="running", pathChanged=True))
    elif kind in ("node_offline", "node_move", "node_online"):
        event = dict(type="node_state_changed", payload=a)
    else:
        raise ValueError(kind)
    event["eventId"] = f"fixture-{index}"
    api.wf.network_sensor.event_queue.put([event])


class SimClock:
    def __init__(self, api):
        self.api = api
        self.offset = 0.

    def monotonic(self):
        return 10000. + self.api.time + self.offset

    def sleep(self, seconds):
        self.offset += max(seconds, 1e-6)


async def replay(script="script-04"):
    wf, api, flow = setup()
    events = read(f"scripts/{script}.json")
    submit._ACCEPTED_PATHS.clear()
    submit._CONFIRMED_AT.clear()
    clock = SimClock(api)
    wf.link_budget_analyzer.feedback.started_at = clock.monotonic()
    with patch.object(submit, "time", clock), patch.object(feedback, "time", clock):
        await flow.network_initialize()
        print("initial POSTs", len(api.posts), flush=True)
        for i, e in enumerate(events, 1):
            if e["eventType"] == "stop":
                break
            api.time = e["time"]
            inject(api, e, i)
            start, prev = time.perf_counter(), len(api.posts)
            result = await flow.event_update()
            elapsed = round((time.perf_counter()-start)*1000)
            impacts = result["ops_snapshot"].get("impacts") or {}
            changed = [sid for _, sid in api.posts[prev:]]
            if impacts:
                assert set(changed) <= set(impacts)
            assert not wf.impacts.snapshot()[1]
            api.time += 3
            n = len(api.posts)
            follow = await flow.event_update()
            assert not follow["ops_snapshot"].get("impacts")
            print(e["time"], e["eventType"], "targets", list(impacts), "POST", changed,
                  "pass_ms", elapsed, "follow", api.posts[n:], flush=True)
        count = sum(k.startswith("TSV") for k in api.details)
        missing = [sid for sid, d in api.details.items() if sid.startswith("TSV") and not d.get("path")]
        print("services", count, "records", len(events), "POSTs", len(api.posts), "no path", missing)
        if script == "script-04":
            assert count == 40 and len(events) == 15
            assert not missing, missing


if __name__ == "__main__":
    asyncio.run(replay(sys.argv[1] if len(sys.argv)>1 else "script-04"))
