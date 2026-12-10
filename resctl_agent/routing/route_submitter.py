"""Routing graph submission node and transport adapter."""
from collections.abc import Mapping, Sequence
from typing import Protocol
from uuid import uuid4
import time
import logging
from requests.exceptions import HTTPError

from ..data_class import CandidatePath, PlanningResult, Service, FallbackPlanningResult


# (service_id, links) -> requestId accepted earlier in this process. Used only to
# surface submissions that never took effect; it never changes what gets submitted.
_ACCEPTED_PATHS: dict[tuple[str, tuple[str, ...]], str] = {}
# Keys that were accepted once but are still not reflected by the snapshot: the
# simulator installed and dropped them (for example a UAV access link that carries
# no data). Re-posting identical links cannot change the outcome, so they are
# skipped quietly from then on.
_UNCHANGED: set[tuple[str, tuple[str, ...]]] = set()


class JsonTransport(Protocol):
    def post_json(self, path: str, body: dict) -> dict: ...


class RouteSubmitter:
    """Submit routes through a caller transport or the configured simulator.

    Code 1003 skips one service for this invocation; other failures stop the batch.
    Reuse request_ids explicitly when retrying a submission.
    """
    def __init__(self, client: JsonTransport):
        self.client = client
        self.receipts: dict[str, dict] = {}
        self.request_ids: dict[str, str] = {}
        self.result: PlanningResult | None = None

    def _submit(self, service: Service, path: CandidatePath,
               request_id: str | None = None) -> dict:
        request_id = request_id or f'route-{uuid4().hex}'
        self.request_ids[service.service_id] = request_id
        # 0.5 s between submissions keeps the simulator's path-apply queue shallow:
        # issue time grows with the number of paths still waiting to be installed.
        time.sleep(0.5)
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
            if not isinstance(response, dict) or response.get('code') != 1003:
                raise
        if response.get('code') == 1003:
            logging.warning('Skipping route submission for %s this round: %s',
                            service.service_id, response)
            return response
        if response['code'] != 0 or response['data']['result'] != 'accepted':
            raise RuntimeError(f'Path submission failed for {service.service_id}: {response}')
        self.receipts[service.service_id] = response
        _ACCEPTED_PATHS[(service.service_id, tuple(path.link_ids))] = request_id
        return response

    def _submit_result(self, result: PlanningResult, services: Sequence[Service],
                      request_ids: Mapping[str, str] | None = None,
                      fallback: FallbackPlanningResult | None = None,
                      paths_snapshot: Mapping[str, Sequence[str]] | None = None) -> dict[str, dict]:
        """Submit the final protected and fallback routes."""
        self.result = None
        self.receipts = {}
        self.request_ids = {}
        by_id = {s.service_id: s for s in services}
        if len(by_id) != len(services):
            raise ValueError('Duplicate service_id')
        routes = dict(result.accepted)
        if fallback is not None:
            if routes.keys() & fallback.routes.keys():
                raise ValueError('Protected and fallback routes overlap')
            routes = {**routes, **fallback.routes}
            if set(routes) != set(by_id):
                raise ValueError('Complete planning result must cover all test services')
        self.result = result
        for sid, path in routes.items():
            current_path = (paths_snapshot[sid] if paths_snapshot is not None
                            else by_id[sid].paths)
            if tuple(current_path) == tuple(path.link_ids):
                continue
            key = (sid, tuple(path.link_ids))
            previous = _ACCEPTED_PATHS.get(key)
            if previous is not None:
                # Accepted once, yet the snapshot still holds another path: the
                # simulator applied the request and dropped it. Re-posting the same
                # links cannot help, so skip quietly instead of retrying every round.
                if key not in _UNCHANGED:
                    _UNCHANGED.add(key)
                    logging.info(
                        'Not re-submitting unchanged path for %s (accepted earlier '
                        'as %s, never applied)', sid, previous)
                continue
            self._submit(by_id[sid], path, request_id=(request_ids or {}).get(sid))
        return dict(self.receipts)


    @classmethod
    def run(cls, state, client: JsonTransport | None = None) -> dict:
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
                paths_snapshot=state['service_paths_snapshot'])
            return {'modified_service_ids': list(receipts),
                    'submission_receipts': receipts,
                    'submission_request_ids': dict(submitter.request_ids)}
        finally:
            if owned:
                client.close()
