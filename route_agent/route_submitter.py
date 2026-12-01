"""Explicit route submission through a caller-owned transport."""
from collections.abc import Mapping, Sequence
from typing import Protocol
from uuid import uuid4

from .data_class import CandidatePath, PlanningResult, ServiceRequest


class JsonTransport(Protocol):
    def post_json(self, path: str, body: dict) -> dict: ...


class RouteSubmitter:
    """No default client/config imports; transport lifecycle belongs to the caller.

    A failed batch stops at the first failure and keeps successful receipts.
    Reuse request_ids explicitly when retrying a submission.
    """
    def __init__(self, client: JsonTransport):
        self.client = client
        self.receipts: dict[str, dict] = {}
        self.request_ids: dict[str, str] = {}
        self.result: PlanningResult | None = None

    @staticmethod
    def _validate(service: ServiceRequest, path: CandidatePath):
        if (not path.node_ids or path.node_ids[0] != service.src_node_id
                or path.node_ids[-1] != service.dst_node_id
                or len(path.link_ids) + 1 != len(path.node_ids)
                or len(set(path.node_ids)) != len(path.node_ids)):
            raise ValueError('Path endpoints, simplicity or segment count do not match service')

    def submit(self, service: ServiceRequest, path: CandidatePath,
               request_id: str | None = None) -> dict:
        self._validate(service, path)
        request_id = request_id or f'route-{uuid4().hex}'
        self.request_ids[service.service_id] = request_id
        response = self.client.post_json(f'/services/{service.service_id}/path', {
            'requestId': request_id,
            'srcNodeId': service.src_node_id,
            'dstNodeId': service.dst_node_id,
            'segments': [{'type': 'link', 'id': lid} for lid in path.link_ids],
        })
        if (not isinstance(response, dict) or response.get('code') != 0
                or not isinstance(response.get('data'), dict)
                or response['data'].get('result') != 'accepted'):
            raise RuntimeError(f'Path submission failed for {service.service_id}: {response}')
        self.receipts[service.service_id] = response
        return response

    def submit_result(self, result: PlanningResult, services: Sequence[ServiceRequest],
                      request_ids: Mapping[str, str] | None = None) -> dict[str, dict]:
        """Prevalidate the whole batch, then submit only accepted services in order."""
        self.result = None
        self.receipts = {}
        self.request_ids = {}
        by_id = {s.service_id: s for s in services}
        if len(by_id) != len(services):
            raise ValueError('Duplicate service_id')
        missing = set(result.accepted) - by_id.keys()
        if missing:
            raise ValueError(f'Missing service requests: {sorted(missing)}')
        for sid, path in result.accepted.items():
            self._validate(by_id[sid], path)
        self.result = result
        for sid, path in result.accepted.items():
            self.submit(by_id[sid], path, request_id=(request_ids or {}).get(sid))
        return dict(self.receipts)
