"""Routing graph submission node and transport adapter."""
from collections.abc import Mapping, Sequence
from typing import Protocol
from uuid import uuid4
import logging
import time
from requests.exceptions import HTTPError, RequestException

from ..data_class import CandidatePath, PlanningResult, Service, FallbackPlanningResult


# Only the latest accepted path per service is retained (A -> B -> A is allowed).
_ACCEPTED_PATHS: dict[str, tuple[str, ...]] = {}
_DYNAMIC_CONFIRM_TIMEOUT = 120.0


class JsonTransport(Protocol):
    def post_json(self, path: str, body: dict) -> dict: ...
    def get_json(self, path: str) -> dict: ...


class RouteSubmitter:
    """Submit routes through a caller transport or the configured simulator.

    Stop the batch if installation of an accepted or uncertain POST cannot be confirmed.
    Reuse request_ids explicitly when retrying a submission.
    """
    def __init__(self, client: JsonTransport):
        self.client = client
        self.receipts: dict[str, dict] = {}
        self.request_ids: dict[str, str] = {}
        self.result: PlanningResult | None = None
        self.submission_stop_code: int | None = None

    def _submit(self, service: Service, path: CandidatePath,
               request_id: str | None = None) -> dict:
        request_id = request_id or f'route-{uuid4().hex}'
        self.request_ids[service.service_id] = request_id
        body = {
            'requestId': request_id,
            'srcNodeId': service.src_node_id,
            'dstNodeId': service.dst_node_id,
            'segments': [{'type': 'link', 'id': lid} for lid in path.link_ids],
        }
        try:
            response = self.client.post_json(f'/services/{service.service_id}/path', body)
        except HTTPError as error:
            # The simulator can return business code 1003 with HTTP 404.
            if error.response is None:
                raise
            try:
                response = error.response.json()
            except ValueError:
                raise error
            if not isinstance(response, dict) or response.get('code') not in (1003, 2001, 2002, 2003):
                raise
        if response.get('code') in (2001, 2002, 2003):
            return response
        if response.get('code') == 1003:
            logging.warning('Skipping route submission for %s this round: %s',
                            service.service_id, response)
            return response
        if response['code'] != 0 or response['data']['result'] != 'accepted':
            raise RuntimeError(f'Path submission failed for {service.service_id}: {response}')
        self.receipts[service.service_id] = response
        _ACCEPTED_PATHS[service.service_id] = tuple(path.link_ids)
        return response

    def _wait_installed(self, service_id, path, receipt, should_stop=lambda: False, *, timeout=None):
        """An accepted POST is not installation confirmation (business code 2003)."""
        expected_id = (receipt.get('data') or {}).get('pathId')
        started = time.monotonic()
        attempts = 0
        while not should_stop():
            if timeout is not None and time.monotonic() - started >= timeout:
                logging.warning('Stopping route batch: installation unconfirmed after %.1fs for %s',
                                timeout, service_id)
                return False
            time.sleep(1.0)
            if should_stop():
                break
            attempts += 1
            try:
                response = self.client.get_json(f'/services/{service_id}/path')
            except HTTPError as error:
                try:
                    response = error.response.json() if error.response is not None else {}
                except ValueError:
                    response = {}
            except RequestException as error:
                response = {}
                logging.warning('Path confirmation query failed for %s: %s', service_id, error)
            data = response.get('data') or {}
            if response.get('code') in (2001, 2002):
                self.submission_stop_code = response['code']
                return False
            if response.get('code') == 0:
                links = tuple(segment['id'] for segment in data.get('segments', [])
                              if segment.get('type') == 'link')
                if (expected_id is None or data.get('pathId') == expected_id) and links == tuple(path.link_ids):
                    logging.info('Path installed: service=%s pathId=%s elapsed=%.3fs',
                                 service_id, expected_id, time.monotonic() - started)
                    return True
                if expected_id is None:
                    # A POST timeout may leave the server still processing admission.
                    continue
                logging.warning('Stopping submissions: %s installation ended without '
                                'the requested path (expected=%s actual=%s links=%s)',
                                service_id, expected_id, data.get('pathId'), links)
                return False
            if response.get('code') == 1003:
                logging.warning('Stopping submissions: service %s disappeared: %s',
                                service_id, response)
                return False
            if attempts == 1 or attempts % 10 == 0:
                logging.info('Waiting for path installation: service=%s pathId=%s '
                             'elapsed=%.3fs response=%s', service_id, expected_id,
                             time.monotonic() - started, response)
        return False

    @staticmethod
    def _installation_work(service, path, topology):
        """Four removals per old/new ground switch, four additions per new switch."""
        old_nodes = set()
        for lid in service.paths:
            link = topology.links.get(lid)
            if link is not None:
                old_nodes.update((link.src_node_id, link.dst_node_id))
        ground = {nid for nid, node in topology.nodes.items() if node.kind == 'ground'}
        old_switches = old_nodes & ground
        new_switches = set(path.node_ids) & ground
        if not service.paths:
            return 4 * len(new_switches)
        return 4 * (len(old_switches | new_switches) + len(new_switches))

    def _submit_result(self, result: PlanningResult, services: Sequence[Service],
                      request_ids: Mapping[str, str] | None = None,
                      fallback: FallbackPlanningResult | None = None,
                      paths_snapshot: Mapping[str, Sequence[str]] | None = None,
                      initialization: bool = False, topology=None,
                      should_stop=lambda: False) -> dict[str, dict]:
        """Submit the final protected and fallback routes."""
        self.result = None
        self.receipts = {}
        self.request_ids = {}
        self.submission_stop_code = None
        by_id = {s.service_id: s for s in services}
        if len(by_id) != len(services):
            raise ValueError('Duplicate service_id')
        routes = dict(result.accepted)
        if fallback is not None:
            if routes.keys() & fallback.routes.keys():
                raise ValueError('Protected and fallback routes overlap')
            routes = {**routes, **fallback.routes}
            if set(routes) - set(by_id):
                raise ValueError('Planning result references unknown services')
        self.result = result
        ordered_routes = list(routes.items())
        confirm_timeout = None if initialization else _DYNAMIC_CONFIRM_TIMEOUT
        if initialization:
            ordered_routes.sort(key=lambda item: (
                by_id[item[0]].qos_meet is not False,
                -by_id[item[0]].priority,
                self._installation_work(by_id[item[0]], item[1], topology),
                item[0],
            ))
        for sid, path in ordered_routes:
            if should_stop():
                break
            current_path = (paths_snapshot[sid] if paths_snapshot is not None
                            else by_id[sid].paths)
            if (tuple(current_path) == tuple(path.link_ids)
                    or _ACCEPTED_PATHS.get(sid) == tuple(path.link_ids)):
                continue
            try:
                if initialization:
                    logging.info('Initial route submission: service=%s priority=%s qosMeet=%s '
                                 'estimatedFlowCommands=%s links=%s', sid, by_id[sid].priority,
                                 by_id[sid].qos_meet,
                                 self._installation_work(by_id[sid], path, topology), path.link_ids)
                if should_stop():
                    break
                response = self._submit(by_id[sid], path, request_id=(request_ids or {}).get(sid))
                code = response.get('code')
                if code == 2003:
                    if not initialization:
                        logging.warning('Stopping dynamic batch: path already changing for %s', sid)
                        break
                    continue
                if code in (2001, 2002):
                    self.submission_stop_code = code
                    break
                if sid in self.receipts:
                    if not self._wait_installed(sid, path, response, should_stop, timeout=confirm_timeout):
                        if not initialization or (self.submission_stop_code is None and not should_stop()):
                            self.receipts.pop(sid, None)
                            _ACCEPTED_PATHS.pop(sid, None)
                        break
            except (RequestException, RuntimeError) as error:
                logging.warning('Route submission error for %s: %s', sid, error)
                if (isinstance(error, RequestException)
                        and (not isinstance(error, HTTPError) or error.response is None
                             or error.response.status_code >= 500)):
                    # Never issue another POST while the outcome of this POST is unknown.
                    logging.warning('Confirming POST with unknown outcome for %s', sid)
                    if not self._wait_installed(sid, path, {}, should_stop, timeout=confirm_timeout):
                        break
                    _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
                    self.receipts[sid] = {'code': 0, 'data': {'result': 'confirmed_after_transport_error'}}
        return dict(self.receipts)


    @classmethod
    def run(cls, state, client: JsonTransport | None = None, should_stop=lambda: False) -> dict:
        """Use invocation-local receipts and close only an internally owned client."""
        if client is None:
            from http_utility.sim_client import SimClient
            client = SimClient()
            owned = True
        else:
            owned = False
        try:
            submitter = cls(client)
            receipts = submitter._submit_result(
                state['planning_result'], list(state['services'].values()),
                fallback=state['fallback_result'],
                paths_snapshot=state['service_paths_snapshot'],
                initialization=state.get('initialization', False),
                topology=state['network_topo'], should_stop=should_stop)
            return {'modified_service_ids': list(receipts),
                    'submission_stop_code': submitter.submission_stop_code,
                    'submission_receipts': receipts,
                    'submission_request_ids': dict(submitter.request_ids)}
        finally:
            if owned:
                client.close()
