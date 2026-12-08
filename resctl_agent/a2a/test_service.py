"""Cross-process A2A regression tests; run in the conda route environment."""
import asyncio
import copy
import json
from pathlib import Path
import socket
import subprocess
import sys
import time
import unittest
from urllib.request import urlopen

from a2a.client import ClientConfig, create_client
from a2a.helpers import get_data_parts, new_data_message
from a2a.types import Role, SendMessageRequest, TaskState
from a2a.utils.constants import AGENT_CARD_WELL_KNOWN_PATH


def payload():
    qos = dict(delay_ms=1, jitter_ms=0, bandwidth_bps=10, ber=0, packet_loss_rate=0)
    adjacency = {'A': {'B': ['L']}, 'B': {'A': ['L']}}
    return {
        'network_topo': {
            'nodes': {n: dict(node_id=n, kind='ground', online=True) for n in ('A', 'B')},
            'links': {'L': dict(link_id='L', link_type='5g', src_node_id='A',
                                dst_node_id='B', up=True, link_qos=qos)},
            'adjacency': adjacency},
        'clusters_graph': {
            'clusters': {'c': dict(Cluster_id='c', gateway_node='A',
                                  gnd_ids=['A', 'B'], gnd_adjacency=adjacency,
                                  uav_adjacency={})},
            'cluster_adjacency': {}, 'uav2clusters': {}},
        'link_res': {'pos-L': 10, 'neg-L': 10},
        'services': {'s': dict(service_id='s', category='test', service_type='data',
                               src_node_id='A', dst_node_id='B', priority=1,
                               status=True, requirement={**qos, 'delay_ms': 10,
                                                         'bandwidth_bps': 6}, paths=[])},
        'fallback_options': {'improvement_budget_ms': 0}}


class ServiceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            port = sock.getsockname()[1]
        cls.url = f'http://127.0.0.1:{port}/'
        cls.process = subprocess.Popen(
            [sys.executable, '-c',
             'from http_utility.sim_client import SimClient; '
             'SimClient.post_json = lambda self, path, body: '
             '{"code": 0, "data": {"result": "accepted"}}; '
             'from resctl_agent.a2a.server import main; main()',
             '--port', str(port)],
            cwd=Path(__file__).resolve().parents[2],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        cls.addClassCleanup(cls.stop_server)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if cls.process.poll() is not None:
                raise RuntimeError('A2A service exited before startup')
            try:
                with urlopen(cls.url.rstrip('/') + AGENT_CARD_WELL_KNOWN_PATH,
                             timeout=1) as response:
                    cls.card = json.load(response)
                break
            except OSError:
                time.sleep(.1)
        else:
            raise RuntimeError('A2A service did not start within 30 seconds')

    @classmethod
    def stop_server(cls):
        cls.process.terminate()
        try:
            cls.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            cls.process.kill()
            cls.process.wait()

    async def send(self, data):
        client = await create_client(agent=self.url, client_config=ClientConfig(streaming=False))
        try:
            task = None
            async for event in client.send_message(SendMessageRequest(message=new_data_message(
                    data={"type": "PLAN_PATH", "payload": {"opsSnapshot": data}}, media_type='application/json', role=Role.ROLE_USER))):
                if event.HasField('task'):
                    task = event.task
            self.assertIsNotNone(task)
            return task
        finally:
            await client.close()

    def result(self, task):
        self.assertEqual(task.status.state, TaskState.TASK_STATE_COMPLETED)
        response = get_data_parts(task.artifacts[0].parts)[0]
        self.assertEqual(response["status"], "success")
        return response["payload"]["route_result"]

    def test_discovery_and_normal_plan(self):
        self.assertEqual(self.card['name'], 'resctl_agent')
        result = self.result(asyncio.run(self.send(payload())))
        self.assertEqual(result['all_routes']['s']['resource_ids'], ['pos-L'])
        self.assertEqual(set(result['planning_result']['accepted']), {'s'})
        self.assertFalse(result['fallback_result']['routes'])
        self.assertEqual(set(result['submission_receipts']), {'s'})
        self.assertEqual(result['modified_service_ids'], ['s'])

    def test_concurrent_requests_are_isolated(self):
        normal = payload()
        fallback = copy.deepcopy(normal)
        fallback['link_res']['pos-L'] = 0
        async def run():
            return await asyncio.gather(self.send(normal), self.send(fallback))
        first, second = map(self.result, asyncio.run(run()))
        self.assertEqual(set(first['planning_result']['accepted']), {'s'})
        self.assertEqual(set(second['fallback_result']['routes']), {'s'})
        self.assertTrue(second['fallback_result']['conflicts'])

    def test_failure_and_subsequent_recovery(self):
        task = asyncio.run(self.send({}))
        self.assertEqual(get_data_parts(task.artifacts[0].parts)[0]["status"], "failed")
        self.result(asyncio.run(self.send(payload())))

    def test_missing_cluster_field_is_not_filled(self):
        data = payload()
        del data['clusters_graph']['clusters']['c']['gnd_adjacency']
        task = asyncio.run(self.send(data))
        self.assertEqual(get_data_parts(task.artifacts[0].parts)[0]["status"], "failed")

    def test_offline_link_still_blocks_route(self):
        data = payload()
        data['network_topo']['links']['L']['up'] = False
        task = asyncio.run(self.send(data))
        self.assertEqual(get_data_parts(task.artifacts[0].parts)[0]["status"], "failed")

    def test_unmet_qos_still_blocks_route(self):
        data = payload()
        data['services']['s']['requirement']['bandwidth_bps'] = 20
        task = asyncio.run(self.send(data))
        self.assertEqual(get_data_parts(task.artifacts[0].parts)[0]["status"], "failed")


if __name__ == '__main__':
    unittest.main()
