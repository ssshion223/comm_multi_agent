"""Run: python -B -m unittest discover -s tests -v (no network calls)."""
from copy import deepcopy
from dataclasses import asdict
import importlib.abc
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace as Record
import unittest

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from route_agent import (RouteAgent, RouteSubmitter, RoutingInputAdapter, QoS, Node,
                         Link, NetworkTopology, Cluster, ClusterGraph)


def snapshot():
    nodes = {n: Node(n, 'ground', True) for n in ('a', 'b', 'c')}
    links = {'ab': Link('ab', 'microwave', 'a', 'b', True, QoS(1, 1, 100, 0, 0)),
             'bc': Link('bc', 'microwave', 'b', 'c', True, QoS(1, 1, 100, 0, 0))}
    adj = {'a': {'b': {'ab'}}, 'b': {'a': {'ab'}, 'c': {'bc'}}, 'c': {'b': {'bc'}}}
    graph = ClusterGraph({'cluster': Cluster('cluster', 'a', set(nodes), adj, {})}, {}, {})
    services = {sid: Record(service_id=sid, category='test', src_node_id='a', dst_node_id='c',
                           priority=priority, requirement=QoS(10, 10, 6, .1, .1))
                for sid, priority in [('high', 2), ('low', 1)]}
    return dict(link_res={'ab': 10, 'bc': 10}, network_topo=NetworkTopology(nodes, links, adj),
                clusters_graph=graph, affected_services=services)


class FakeClient:
    def __init__(self, fail_at=None):
        self.calls = []
        self.fail_at = fail_at

    def post_json(self, path, body):
        self.calls.append((path, body))
        if len(self.calls) == self.fail_at:
            return {'code': 1, 'data': {'result': 'rejected'}}
        return {'code': 0, 'data': {'result': 'accepted'}}


class RoutingContractTests(unittest.TestCase):
    def test_shared_capacity_and_immutable_input(self):
        data = snapshot()
        original = deepcopy(data)
        agent = RouteAgent()
        result = agent.start(data)
        self.assertEqual(set(result.accepted), {'high'})
        self.assertEqual(result.rejected, {'low': 'resource_conflict'})
        self.assertEqual(result.link_load_bps, {'ab': 6, 'bc': 6})
        self.assertEqual(data, original)
        self.assertEqual(result.to_service_results()[0].paths, ['ab', 'bc'])

    def test_get_data_current_producer_compatibility(self):
        # Actual get_data() without constructing clients, starting threads or reading files.
        from ops_agent.body import OpsAgent
        from ops_agent import data_class as upstream
        data = snapshot()
        raw = data['network_topo']
        topo = upstream.NetworkTopology(
            {k: upstream.Node(**asdict(v)) for k, v in raw.nodes.items()},
            {k: upstream.Link(v.link_id, v.link_type, v.src_node_id, v.dst_node_id, v.up,
                              upstream.QoS(**asdict(v.link_qos))) for k, v in raw.links.items()}, raw.adjacency)
        producer = OpsAgent.__new__(OpsAgent)
        producer.topology_manager = Record(topology=topo, cluster_graph=data['clusters_graph'])
        producer.link_budget_analyzer = Record(residual_bw=data['link_res'],
                                               affected_services=data['affected_services'])
        private, _, requests = RoutingInputAdapter.prepare(producer.get_data())
        self.assertIs(type(private), NetworkTopology)
        self.assertIs(type(private.links['ab'].link_qos), QoS)
        self.assertIs(type(requests[0].qos), QoS)
        self.assertEqual(len(RouteAgent().start(producer.get_data()).accepted), 1)

    def test_empty_batch_does_not_plan_all(self):
        data = snapshot()
        data['affected_services'] = {}
        result = RouteAgent().start(data)
        self.assertEqual(result.accepted, {})
        self.assertEqual(result.rejected, {})

    def test_only_selected_services_and_fixed_capacity(self):
        data = snapshot()
        del data['affected_services']['low']
        data['link_res'] = {'ab': 5, 'bc': 5}
        result = RouteAgent().start(data)
        self.assertEqual(result.rejected, {'high': 'no_qos_feasible_path'})

    def test_reject_old_agent_interface_missing_fields_and_bad_refs(self):
        for bad in (Record(), {}, {'network_topo': None}):
            with self.assertRaises(ValueError):
                RouteAgent().start(bad)
        data = snapshot()
        del data['link_res']['ab']
        with self.assertRaisesRegex(ValueError, 'Missing residual'):
            RouteAgent().start(data)
        data = snapshot()
        data['clusters_graph'].clusters['cluster'].gnd_adjacency['a']['b'] = {'missing'}
        with self.assertRaisesRegex(ValueError, 'Invalid cluster edge'):
            RouteAgent().start(data)

    def test_invalid_bandwidth_and_negative_capacity(self):
        for invalid in (float('nan'), float('inf')):
            data = snapshot()
            data['link_res']['ab'] = invalid
            with self.assertRaises(ValueError):
                RouteAgent().start(data)
        data = snapshot()
        data['link_res']['ab'] = -10
        self.assertFalse(RouteAgent().start(data).accepted)

    def test_failed_new_run_clears_stale_state(self):
        agent = RouteAgent()
        agent.start(snapshot())
        with self.assertRaises(ValueError):
            agent.start({})
        self.assertIsNone(agent.result)
        self.assertIsNone(agent.path_finder)
        self.assertEqual(agent.services, [])

    def test_submission_explicit_transport_and_request_id(self):
        agent = RouteAgent()
        result = agent.start(snapshot())
        client = FakeClient()
        submitter = RouteSubmitter(client)
        submitter.submit_result(result, agent.services, {'high': 'retry-id'})
        path, body = client.calls[0]
        self.assertEqual(path, '/services/high/path')
        self.assertEqual(body['requestId'], 'retry-id')
        self.assertEqual(body['segments'], [{'type': 'link', 'id': 'ab'}, {'type': 'link', 'id': 'bc'}])
        self.assertEqual(set(submitter.receipts), {'high'})

    def test_submission_partial_failure_and_prevalidation(self):
        data = snapshot()
        data['link_res'] = {'ab': 20, 'bc': 20}
        agent = RouteAgent()
        result = agent.start(data)
        client = FakeClient(fail_at=2)
        submitter = RouteSubmitter(client)
        with self.assertRaises(RuntimeError):
            submitter.submit_result(result, agent.services)
        self.assertEqual(len(submitter.receipts), 1)
        self.assertEqual(len(submitter.request_ids), 2)
        self.assertIs(submitter.result, result)
        client = FakeClient()
        with self.assertRaises(ValueError):
            RouteSubmitter(client).submit_result(result, agent.services[:1])
        self.assertEqual(client.calls, [])

    def test_package_import_and_computation_without_other_packages(self):
        code = '''
import sys, importlib.abc, runpy
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.split('.')[0] in {'ops_agent','http_utility','config','requests'}:
            raise ImportError('Forbidden dependency: ' + fullname)
sys.meta_path.insert(0, Block())
ns = runpy.run_path('tests/test_route_input_contract.py', run_name='fixture')
assert len(ns['RouteAgent']().start(ns['snapshot']()).accepted) == 1
'''
        result = subprocess.run([sys.executable, '-B', '-c', code], cwd=ROOT, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == '__main__':
    unittest.main()
