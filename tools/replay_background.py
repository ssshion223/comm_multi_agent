"""Offline only. Compare first candidate at script end, never use it as a planning input."""
from collections import Counter
from copy import deepcopy
from pathlib import Path
from time import perf_counter
import json
import sys
from zipfile import ZipFile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ops_agent.background_prediction import BackgroundForecast
from ops_agent.data_class import Node, Link, NetworkTopology, Service, QoS


def qos(data):
    return QoS(*(data[k] for k in ('delayMs', 'jitterMs', 'bandwidthBps', 'ber', 'packetLossRate')))


def network(raw):
    nodes = {n['nodeId']: Node(n['nodeId'], n['nodeType'], None, True)
             for n in raw['nodes'] if n['nodeType'] in ('uav', 'ground')}
    links = {}
    adj = {n: {} for n in nodes}
    for row in raw['links']:
        a, b, lid = row['srcNodeId'], row['dstNodeId'], row['linkId']
        if a in nodes and b in nodes:
            links[lid] = Link(lid, row['linkType'], a, b, True, qos(row['params']))
            adj[a].setdefault(b, set()).add(lid)
            adj[b].setdefault(a, set()).add(lid)
    return NetworkTopology(nodes, links, adj)


def change(top, event):
    attrs, kind = event['attrs'], event['eventType']
    if kind in ('node_offline', 'node_move'):
        node = attrs['nodeId']
        if node in top.nodes:
            if kind == 'node_offline':
                top.nodes[node].online = False
            return {'type': 'node_state_changed', 'payload': {'nodeId': node}}
    if kind in ('link_param_change', 'link_state'):
        lid = attrs['linkId']
        if lid in top.links:
            if kind == 'link_state':
                top.links[lid].up = attrs['state'] == 'up'
            else:
                top.links[lid].link_qos = qos(attrs)
            return {'type': 'link_state_changed', 'payload': {'linkId': lid}}
    return None


def compare_capacity(top, services, forecast, final, stats):
    """Hold the same TSV candidate fixed. Check false usable-bandwidth decisions."""
    cap = {prefix+lid: edge.link_qos.bandwidth_bps if edge.up else 0
           for lid, edge in top.links.items() for prefix in ('pos-', 'neg-')}
    budgets = [cap.copy() for _ in range(3)]
    def keys(src, links):
        node = src
        result = []
        for lid in links:
            edge = top.links.get(lid)
            if edge is None:
                return None
            if node == edge.src_node_id:
                node = edge.dst_node_id
                result.append('pos-' + lid)
            elif node == edge.dst_node_id:
                node = edge.src_node_id
                result.append('neg-' + lid)
            else:
                return None
        return result
    for row in final['services']:
        sid = row['serviceId']
        if sid not in services or not row['paths']:
            continue
        svc = services[sid]
        old = svc.paths
        variants = [keys(svc.src_node_id, p) for p in
                    (old, forecast.paths.get(sid, old), row['paths'][0]['links'])]
        if None in variants:
            stats['unmodelled_background'] += 1
            continue
        for budget, hops in zip(budgets, variants):
            for rid in hops:
                budget[rid] -= svc.requirement.bandwidth_bps
    for row in final['services']:
        if not row['serviceId'].startswith('TSV'):
            continue
        for path in row['paths']:
            hops = keys(row['srcNodeId'], path['links'])
            if not hops:
                continue
            demand = row['requirement']['bandwidthBps']
            stats['tested_tsv_candidates'] += 1
            old, pred, ref = [all(b[k] >= demand for k in hops) for b in budgets]
            stats['old_false_available'] += int(old and not ref)
            stats['new_false_available'] += int(pred and not ref)
            stats['old_false_blocked'] += int(not old and ref)
            stats['new_false_blocked'] += int(not pred and ref)


def replay(z):
    def read(name):
        return json.loads(z.read(name).decode('utf-8-sig'))
    stats = Counter()
    times = []
    for name in sorted(z.namelist()):
        if not name.endswith('/service-paths.json'):
            continue
        stats['scenarios'] += 1
        base = name[:-len('service-paths.json')]
        initial = network(read(base + 'net-topo.json'))
        data = read(name)
        first = {s['serviceId']: s['paths'][0]['links'] for s in data['services'] if s['paths']}
        services = {}
        for row in read(base + 'bg-service.json'):
            sid = row['serviceId']
            if row['category'] == 'background' and sid in first:
                services[sid] = Service(sid, 'background', row['serviceType'], row['srcNodeId'],
                                        row['dstNodeId'], row['priority'], True,
                                        qos(row['requirement']), first[sid])
        for script, final in sorted(data['postEvents'].items()):
            stats['scripts'] += 1
            top, forecast = deepcopy(initial), BackgroundForecast()
            for event in sorted(read(base+'scripts/'+script+'.json'), key=lambda e: e['time']):
                stats['events'] += 1
                update = change(top, event)
                if not update:
                    continue
                stats['network_events'] += 1
                residual = {sign+lid: e.link_qos.bandwidth_bps if e.up else 0
                            for lid, e in top.links.items() for sign in ('pos-', 'neg-')}
                start = perf_counter()
                forecast.observe([update], top, services, {}, set())
                stats['replanned'] += len(forecast.dirty)
                stats['limit_hits'] += forecast.reserve(services, top, residual)
                times.append((perf_counter()-start)*1000)
            # Only here do we look at final candidates. Offline/missing paths
            # have no target route, so are excluded from exact-match counts.
            compare_capacity(top, services, forecast, final, stats)
            for svc in final['services']:
                sid = svc['serviceId']
                if sid not in services or not svc['paths']:
                    continue
                routes = [tuple(p['links']) for p in svc['paths']]
                old = tuple(first[sid])
                pred = forecast.paths.get(sid, old)
                stats['comparable'] += 1
                stats['baseline_exact'] += int(old == routes[0])
                stats['predicted_exact'] += int(pred == routes[0])
                if routes[0] != old:
                    stats['changed'] += 1
                    stats['changed_exact'] += int(pred == routes[0])
                    stats['changed_in_candidates'] += int(pred in routes)
                else:
                    stats['unnecessary_changes'] += int(pred != old)
    stats['p95_ms'] = round(sorted(times)[int(.95*len(times))], 3)
    return dict(stats)


if __name__ == '__main__':
    with ZipFile(sys.argv[1]) as bundle:
        print(json.dumps(replay(bundle), indent=2))
