"""Integration checks for bounded initialization and interrupt/resume."""
import asyncio
from unittest.mock import patch
from config.rollout import STARTUP_INITIAL_WINDOW, STARTUP_MAX_WINDOW
from replay_local import setup, path_data, SimClock
from resctl_agent.routing import route_submitter as submit


async def check_window():
    wf, api, flow = setup()
    posts, pending, next_id = [], {}, [0]
    first_get_after = [None]
    original_get = api.get_json

    def post(path, body):
        sid = path.split("/")[2]
        posts.append(sid)
        next_id[0] += 1
        pid = f"S{next_id[0]:04d}"
        pending[sid] = {"path": path_data([s["id"] for s in body["segments"]], pid),
                        "polls": 0}
        assert len(pending) <= STARTUP_MAX_WINDOW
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
    clock = SimClock(api)
    with patch.object(submit, "time", clock):
        await flow.network_initialize()
    print("initial fast path posts", len(posts), "first GET after", first_get_after[0])
    assert len(posts) > 1
    assert first_get_after[0] == STARTUP_INITIAL_WINDOW - 1 < len(posts)
    assert not pending


async def check_interrupt():
    wf, api, flow = setup()
    submit._ACCEPTED_PATHS.clear()
    submit._CONFIRMED_AT.clear()
    router = flow.resctl_client.executor.resctl_agent.routing_workflow
    old_post = api.post_json

    def post(path, body):
        response = old_post(path, body)
        if len(api.posts) == 1:
            router.interrupt.invalidate(["*"])
        return response

    api.post_json = post
    with patch.object(submit, "time", SimClock(api)):
        first = await flow.network_initialize()
        assert first["follow_up"] and len(api.posts) == len(router.rollout.active) == 1
        sid = api.posts[0][1]
        assert not first["assigned_services"]
        result = await flow.event_update()
        for _ in range(2):
            if not result.get("follow_up"):
                break
            result = await flow.event_update()
        assert not router.rollout.active
        assert len(api.posts) > 1 and sum(s == sid for _, s in api.posts) == 1
        print("preempted after one POST, total after resume", len(api.posts))


async def main():
    await check_window()
    await check_interrupt()


if __name__ == "__main__":
    asyncio.run(main())
