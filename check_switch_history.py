"""Offline diagnostic for recorded candidate moves, not a counterfactual simulation.

Feed the actual, even vetoed, trajectory. Only the known prefix enters each decision.
This isolates individual switch thresholds without replaying competing migrations.
"""
from argparse import ArgumentParser
from collections import defaultdict
import json
from pathlib import Path

from replay_local import setup, path_data
from ops_agent.perception.feedback import ReceiverFeedback
from resctl_agent.a2a.serializer import decode_input
from ops_agent.a2a.serializer import serialize
from ops_agent.data_class import OpsSnapshot
from resctl_agent.routing.path_finder import PathFinder
from resctl_agent.routing.switch_guard import SwitchGuard


def inspect(folder, selected):
    def read(name):
        with next(folder.rglob(name)).open('rb') as stream:
            for line in stream:
                yield json.loads(line)

    instance = json.loads(next(folder.rglob('instance.json')).read_bytes())
    if instance['scenarioId'] != 'sce07' or not instance['suiteId'].endswith('conf06'):
        raise ValueError('Expected conf06/sce07')
    t0 = instance['t0TsUs']
    rx, paths = defaultdict(list), defaultdict(list)
    for row in read('rx_stat.log'):
        if row['serviceId'] in selected:
            rx[row['serviceId']].append(row)
    for row in read('path_event_stat.log'):
        if row['serviceId'] in selected and row['result'] == 'accepted':
            paths[row['serviceId']].append(row)
    events = list(read('scenario_event_stat.log'))
    results = []
    for sid in selected:
        wf, _, _ = setup()
        analyzer = wf.link_budget_analyzer
        topo = wf.topology_manager.topology
        if sid not in analyzer.services:
            raise ValueError('Select a T0 service')
        svc = analyzer.services[sid]
        fb = ReceiverFeedback()
        fb.started_at = 0
        i, j, last, next_read = 0, 0, 0., 0.
        times = []
        for p in paths[sid]:
            end = (p['effectiveTsUs']-t0)/1e6
            if p['source'] != 'agent':
                svc.paths = p['links']
                continue
            at = (p['submitTsUs']-t0)/1e6
            while True:
                rtime = rx[sid][i]['tsUs'] if i < len(rx[sid]) else float('inf')
                etime = events[j]['effectiveTsUs'] if j < len(events) else float('inf')
                if min(rtime, etime) >= p['submitTsUs']:
                    break
                if rtime < etime:
                    row = rx[sid][i]
                    i += 1
                    now = (row['tsUs']-t0)/1e6
                    if now >= last and now >= next_read:
                        next_read = now + 5
                        fb.observe(svc, dict(status='running', tsUs=row['tsUs'], actual=row,
                                            path=path_data(svc.paths)), now)
                    continue
                event = events[j]
                j += 1
                attr, kind = event['eventAttr'], event['eventType']
                if kind == 'link_state':
                    evt = dict(type='link_state_changed', payload=dict(
                        linkId=attr['linkId'], event='link_'+attr['state']))
                elif kind == 'link_param_change':
                    evt = dict(type='link_state_changed', payload=dict(
                        linkId=attr['linkId'], event='param_change', params=attr))
                elif kind in ('node_offline', 'node_online'):
                    evt = dict(type='node_state_changed', payload=attr)
                else:
                    continue
                fb.topology_change([evt], topo, (event['effectiveTsUs']-t0)/1e6)
                wf.topology_manager.topo_event_update([evt])
            # Only the inspected service and background are modelled here.
            analyzer.link_budget_compute(topo)
            fb.decorate({sid: svc}, at)
            state = decode_input(serialize(OpsSnapshot(network_topo=topo, services={sid: svc},
                    clusters_graph=wf.topology_manager.cluster_graph, link_res=analyzer.residual_bw)))
            finder = PathFinder(state['network_topo'], state['clusters_graph'], state['link_res'])
            candidate = finder._validate_return(state['services'][sid], '/'.join(p['links']))
            source = 'protected'
            if not candidate:
                # Reconstruct a logged best-effort candidate using the fallback
                # static checks. Leave background load in the decision model.
                physical = {k: topo.links[k[4:]].link_qos.bandwidth_bps for k in state['link_res']}
                finder = PathFinder(state['network_topo'], state['clusters_graph'], physical)
                candidate = finder._validate_return(state['services'][sid], '/'.join(p['links']))
                source = 'static_only'
            broken = any(not topo.links[k].up or any(not topo.nodes[n].online for n in
                         (topo.links[k].src_node_id, topo.links[k].dst_node_id)) for k in svc.paths)
            reason = 'not_feasible'
            if candidate:
                decision = SwitchGuard(state).decide(sid, candidate, times[-1] if times else 5., broken)
                reason = decision.reason
                action = 'allow' if decision.send else 'hold'
            else:
                action = 'skip'
            print(sid, round(at), action, reason, source)
            results.append((sid, round(at), action, reason))
            # Keep following the observed route, independently of our diagnostic.
            info = svc.switch_info or {}
            old = svc.paths
            svc.paths = p['links']
            meta = dict(n=info.get('n',0), rate=info.get('rate',0), prior_bad=info.get('prior_bad',False),
                        counted=info.get('counted',False), reason='recorded', can_return=False,
                        request=p['pathId'], elapsed=end-at, age=0.)
            fb.installed(svc, dict(before=old, after=svc.paths, switch=meta), end)
            last = end
            times.append(end-at)
    return results


if __name__ == '__main__':
    parser = ArgumentParser()
    parser.add_argument('folder', type=Path)
    parser.add_argument('services', nargs='+')
    args = parser.parse_args()
    inspect(args.folder, args.services)
