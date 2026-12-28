"""Regression checks for the init/QoS repair version.

Covers:
  * initial routes are posted before waiting for per-service installations;
  * an event no longer discards the whole batch, only routes touching changed objects.
"""
import asyncio
import time
from types import SimpleNamespace
from unittest.mock import patch

from replay_local import setup, path_data
from ops_agent.a2a.serializer import serialize as serialize_ops
from resctl_agent.a2a.serializer import decode_input
from resctl_agent.routing import route_submitter as submit
from resctl_agent.routing.workflow import RoutingWorkflow


async def initial_state():
    wf, api, _flow = setup()
    result = await wf.perception_sync_net_state()
    data = decode_input(serialize_ops(result["snapshot"]))
    rw = RoutingWorkflow(api)
    state = rw._initial_state(data)
    state.update(rw._path_finder(state))
    state.update(rw._route_planner(state))
    return wf, api, state


async def check_initial_batch_is_posted_before_confirmation():
    wf, api, flow = setup()
    posts, pending, next_id = [], {}, [0]
    first_get_after = [None]
    original_get, original_post = api.get_json, api.post_json

    def post(path, body):
        sid = path.split("/")[2]
        posts.append(sid)
        next_id[0] += 1
        pid = f"S{next_id[0]:04d}"
        pending[sid] = {"path": path_data([s["id"] for s in body["segments"]], pid),
                        "polls": 0}
        return dict(code=0, data=dict(pathId=pid, result="accepted"))

    def get(path):
        if path.endswith("/path"):
            sid = path.split("/")[2]
            if sid in pending:
                if first_get_after[0] is None:
                    first_get_after[0] = len(posts)
                pending[sid]["polls"] += 1
                if pending[sid]["polls"] < 3:
                    return dict(code=2003, msg="path installing")
                api.details[sid]["path"] = pending.pop(sid)["path"]
        return original_get(path)

    api.post_json, api.get_json = post, get
    submit._ACCEPTED_PATHS.clear()
    submit._CONFIRMED_AT.clear()
    clock = SimpleNamespace(monotonic=lambda: 1000.0, sleep=lambda _: None)
    with patch.object(submit, "time", clock):
        await flow.network_initialize()
    print("initial fast path posts", len(posts), "first GET after", first_get_after[0])
    assert len(posts) > 1
    assert first_get_after[0] == len(posts), "GET confirmation started before all POSTs"


async def check_interrupt_keeps_unaffected_routes():
    wf, api, state = await initial_state()
    submit._ACCEPTED_PATHS.clear()
    submit._CONFIRMED_AT.clear()
    baseline = submit.RouteSubmitter.run(state, api)["modified_service_ids"]
    assert len(baseline) > 1, baseline
    target = next(iter(baseline))
    wf, api, state = await initial_state()
    submit._ACCEPTED_PATHS.clear()
    submit._CONFIRMED_AT.clear()
    receipts = submit.RouteSubmitter.run(
        state, api, should_interrupt=lambda: True,
        blocks=lambda sid, path, old: sid == target)["modified_service_ids"]
    print("interrupt continuation", "baseline", len(baseline),
          "with-event", len(receipts), "deferred", target)
    assert target not in receipts
    assert len(receipts) >= len(baseline) - 1
    assert len(receipts) > 1, "event still discarded the rest of the batch"


async def main():
    await check_initial_batch_is_posted_before_confirmation()
    await check_interrupt_keeps_unaffected_routes()


if __name__ == "__main__":
    asyncio.run(main())
