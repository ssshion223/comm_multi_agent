"""Compare the route picked on a recovery event to a historical successful route.

No historical route is loaded before the new plan has completed. No live transport.
"""
import asyncio
import json
from pathlib import Path
from unittest.mock import patch
from replay_local import setup, inject, read, SimClock, submit, feedback


async def check():
    wf, api, flow = setup()
    sid, lid = 'TSV0037', 'L00019'
    clock = SimClock(api)
    submit._ACCEPTED_PATHS.clear()
    submit._CONFIRMED_AT.clear()
    wf.link_budget_analyzer.feedback.started_at = clock.monotonic()
    with patch.object(submit, "time", clock), patch.object(feedback, "time", clock):
        await flow.network_initialize()
        for i, e in enumerate(read("scripts/script-11.json"), 1):
            if e['eventType'] == 'stop':
                break
            api.time = e['time']
            attrs = e['attrs']
            up = attrs.get('linkId') == lid and attrs.get('state') == 'up'
            if up:
                assert sid in wf.recovery.by_link[lid]
                assert lid not in wf.link_budget_analyzer.services[sid].paths
            n = len(api.posts)
            inject(api, e, i)
            result = await flow.event_update()
            if up:
                ids = result['ops_snapshot']['impacts'][sid]
                assert f'fixture-{i}' in ids
                assert (api.time, sid) in api.posts[n:]
                picked = result['confirmed_changes'][sid]['after']
                assert lid in picked
                print('event', api.time, 'focused', len(result['ops_snapshot']['impacts']),
                      'same-pass POST', sid, 'hops', len(picked))
                break
            api.time += 3
            await flow.event_update()
        else:
            raise AssertionError("recovery missing")
    folder = Path(__file__).resolve().parent.parent/'server_scores_20261229'/'20261229-191823'
    if folder.exists():
        with next(folder.rglob('path_event_stat.log')).open('rb') as stream:
            previous = [x['links'] for x in map(json.loads, stream) if x.get('serviceId') == sid
                        and x.get('source') == 'agent' and x.get('result') == 'accepted']
        print('same ordered links as historical fifth route:', picked == previous[4])
        assert picked == previous[4]


if __name__ == '__main__':
    asyncio.run(check())
