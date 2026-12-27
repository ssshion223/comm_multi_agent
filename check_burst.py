"""Check fault recovery, capacity reservation, and replayed state transitions."""
import asyncio
import sys
from collections import Counter
import time
from types import SimpleNamespace
from unittest.mock import patch

from replay_local import setup, read, submit, inject
from resctl_agent.routing.repair import scope
from resctl_agent.routing.quality import Quality
from resctl_agent.routing.workflow import Invalidation
from resctl_agent.a2a.serializer import decode_input


async def run(primary="L00093", secondary="L00122"):
    wf, api, flow = setup()
    clock = SimpleNamespace(monotonic=lambda: 1000000 + api.time, sleep=lambda _: None)
    submit._ACCEPTED_PATHS.clear()
    submit._CONFIRMED_AT.clear()
    with patch.object(submit, "time", clock):
        await flow.network_initialize()
        for i, e in enumerate(read("scripts/script-04.json")):
            if e["eventType"] == "service_adjust":
                inject(api, e, i)
        api.time = 50
        await flow.event_update()
        api.time = 55
        await flow.event_update()
        await wf.perception_sync_net_state()
        ba = wf.link_budget_analyzer
        def running():
            return {sid: list(s.paths) for sid, s in ba.services.items() if s.category == "test"}
        before = running()
        assert len(before) == 40 and all(before.values())
        # Two busy links and an A->B->A->B sequence in one acquisition page.
        failed = {primary, secondary}
        affected = {sid for sid, links in before.items() if failed.intersection(links)}
        assert affected
        api.time = 100
        for i, (lid, status) in enumerate([(primary,"down"),(primary,"up"),
                                           (primary,"down"),(secondary,"down")]):
            inject(api, dict(attrs=dict(linkId=lid, state=status), eventType="link_state"), 20+i)
        t = time.perf_counter()
        result = await flow.event_update()
        ms = round(1000*(time.perf_counter()-t), 1)
        snap = result["ops_snapshot"]
        assert set(snap["impacts"]) == affected
        assert set(result["assigned_services"]) <= affected
        state = decode_input(snap)
        for lid in failed:
            assert not state["network_topo"].links[lid].up
        narrowed = scope(state)
        q = Quality(state)
        reserve = Counter()
        for sid, s in state["services"].items():
            if sid not in affected:
                for rid in q._keys(s.src_node_id, s.paths):
                    reserve[rid] += s.requirement.bandwidth_bps
        for rid, capacity in state["link_res"].items():
            assert narrowed["link_res"][rid] == capacity - reserve[rid]
        await wf.perception_sync_net_state()
        after = running()
        for sid in set(before)-affected:
            assert before[sid] == after[sid]
        fixed = {sid for sid in affected if not failed.intersection(after[sid])}
        for sid in fixed:
            assert after[sid]
        print("faults", sorted(failed), "affected", len(affected), "fast_repaired",len(fixed),
              "ms",ms,"outside_changes",0, "reserved_resources_checked",len(reserve))
        api.time += 3
        await flow.event_update()
        await wf.perception_sync_net_state()
        unresolved = {sid for sid, links in running().items() if failed.intersection(links)}
        print("unresolved after full pass", sorted(unresolved))
        if primary == "L00093":
            assert len(affected) >= 10 and not unresolved
        assert unresolved <= affected
        api.time += 10
        for i, lid in enumerate(sorted(failed)):
            inject(api, dict(attrs=dict(linkId=lid,state="up"),eventType="link_state"), 30+i)
        await flow.event_update()
        assert all(wf.topology_manager.topology.links[lid].up for lid in failed)
        print("recovered topology OK")
    gate = Invalidation()
    path = SimpleNamespace(link_ids=("L1","L2"),node_ids=("A","B","C"))
    gate.invalidate(["L4"])
    assert not gate.blocks("TSV1", path, ())
    assert gate.blocks("TSV1", path, ["L4"])
    gate.invalidate(["B"])
    assert gate.blocks("TSV1", path, ())
    gate.clear()
    assert not gate.is_set()
    # Last acknowledgment must not consume an event arriving in the next snapshot.
    event = dict(eventId="evt", type="service_state_changed",
                 payload=dict(serviceId="TSV0001",status="running",pathChanged=False))
    wf.impacts.capture([event],wf.topology_manager.topology,ba.services)
    seq,_ = wf.impacts.snapshot()
    wf.impacts.capture([dict(event,eventId="later")],wf.topology_manager.topology,ba.services)
    wf.impacts.acknowledge(seq)
    assert wf.impacts.snapshot()[1] == {"TSV0001":["later"]}


if __name__ == "__main__":
    asyncio.run(run("L00122", "L00128") if "--partition" in sys.argv else run())
