"""Routing graph submission node and transport adapter."""
from collections import deque
from concurrent.futures import ThreadPoolExecutor, wait
from collections.abc import Mapping, Sequence
from typing import Protocol
from uuid import uuid4
import logging
import time
from requests.exceptions import HTTPError, RequestException, Timeout

from ..data_class import CandidatePath, PlanningResult, Service, FallbackPlanningResult


# Only cache paths after installation has been confirmed.
_ACCEPTED_PATHS: dict[str, tuple[str, ...]] = {}
_CONFIRM_TIMEOUT = 120.0
_RETRY_DELAY = 1.0
_PROBE_TIMEOUT = 0.2
_PROBE_MAX_WAIT = 10.0


class JsonTransport(Protocol):
    def post_json(self, path: str, body: dict) -> dict: ...
    def get_json(self, path: str, *, timeout: float | None = None) -> dict: ...


class InstallationGate:
    """One outstanding confirmation per workflow. Only the batch thread changes pending."""
    def __init__(self):
        self.worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix='route-confirm')
        self.pending = None
        self.retry_after = {}

    def start(self, owner, sid, path, receipt, should_stop):
        if self.pending is not None:
            raise RuntimeError('Previous installation still pending')
        self.pending = (owner, sid, path, receipt)
        self.future = self.worker.submit(owner._wait_installed, sid, path, receipt, should_stop)

    def collect(self, should_interrupt, should_stop):
        owner, sid, path, receipt = self.pending
        started = time.monotonic()
        if self.future is None:
            self.future = self.worker.submit(owner._wait_installed, sid, path, receipt, should_stop)
        while not self.future.done():
            if should_interrupt() or should_stop():
                logging.info('Installation carried forward: service=%s request=%s waited=%.3fs',
                             sid, owner.request_ids[sid], time.monotonic() - started)
                return False
            wait([self.future], timeout=0.05)
        try:
            result = self.future.result()
        except Exception:
            logging.exception('Installation confirmation failed for %s', sid)
            result = False
        logging.info('Installation gate: service=%s result=%s wait=%.3fs',
                     sid, result, time.monotonic() - started)
        if result is False and not owner.submission_stop_code and not should_stop() and not owner.disappeared:
            # Unknown outcome: keep the gate closed, recheck on the next batch.
            self.future = None
        else:
            self.pending = None
            if result:
                _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
            else:
                _ACCEPTED_PATHS.pop(sid, None)
                if result is None:
                    self.retry_after[sid] = time.monotonic() + _RETRY_DELAY
        return result


class RouteSubmitter:
    """Submit routes through a caller transport or the configured simulator.

    Stop the batch if installation of an accepted or uncertain POST cannot be confirmed.
    Retry a confirmed mismatch once at the end of the batch with a fresh ID.
    """
    def __init__(self, client: JsonTransport, gate=None):
        self.client = client
        self.gate = gate
        self.actual_links = None
        self.disappeared = False
        self.receipts: dict[str, dict] = {}
        self.request_ids: dict[str, str] = {}
        self.result: PlanningResult | None = None
        self.submission_stop_code: int | None = None

    def _probe_before_post(self, sid, should_stop, should_interrupt):
        """Wait for two fast reads. Only cancellation can veto a POST."""
        deadline = time.monotonic() + _PROBE_MAX_WAIT
        fast = 0
        while fast < 2:
            if should_stop() or should_interrupt():
                return False
            start = time.monotonic()
            remaining = deadline - start
            if remaining <= 0:
                break
            try:
                self.client.get_json(f'/services/{sid}/path',
                                     timeout=min(_PROBE_TIMEOUT, remaining))
            except Timeout:
                fast = 0
                continue
            except (RequestException, ValueError):
                # A failed probe says nothing about the outcome of a POST.
                break
            fast = fast + 1 if time.monotonic() - start < _PROBE_TIMEOUT else 0
        return True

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
        return response

    def _confirm(self, sid, path, receipt, should_stop, should_interrupt):
        if self.gate is None:
            return self._wait_installed(sid, path, receipt, should_stop)
        self.gate.start(self, sid, path, receipt, should_stop)
        return self.gate.collect(should_interrupt, should_stop)

    def _wait_installed(self, service_id, path, receipt, should_stop=lambda: False) -> bool | None:
        """True for installed, None for a confirmed mismatch, False to stop the batch."""
        expected_id = (receipt.get('data') or {}).get('pathId')
        started = time.monotonic()
        attempts = 0
        while not should_stop():
            if time.monotonic() - started >= _CONFIRM_TIMEOUT:
                logging.warning('Stopping route batch: installation unconfirmed after %.1fs for %s',
                                _CONFIRM_TIMEOUT, service_id)
                return False
            time.sleep(0.1)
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
                self.actual_links = links
                if (expected_id is None or data.get('pathId') == expected_id) and links == tuple(path.link_ids):
                    logging.info('Path installed: service=%s pathId=%s elapsed=%.3fs',
                                 service_id, expected_id, time.monotonic() - started)
                    return True
                if expected_id is None:
                    # A POST timeout may leave the server still processing admission.
                    continue
                logging.warning('%s installation ended without '
                                'the requested path (expected=%s actual=%s links=%s)',
                                service_id, expected_id, data.get('pathId'), links)
                return None
            if response.get('code') == 1003:
                self.disappeared = True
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
                      *, topology, affected_link_list: Sequence[str] = (),
                      should_stop=lambda: False, should_interrupt=lambda: False) -> dict[str, dict]:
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
        work = {sid: self._installation_work(by_id[sid], path, topology)
                for sid, path in routes.items()}
        ordered_routes = sorted(routes.items(), key=lambda item: (
            by_id[item[0]].qos_meet is not False,
            -by_id[item[0]].priority,
            work[item[0]],
            item[0],
        ))
        pending = deque((sid, path, None) for sid, path in ordered_routes)
        # Promote only first attempts whose pre-plan path used an event link.
        # Removing one entry at a time preserves the order of all other routes.
        affected = set(affected_link_list)
        related = deque()
        if affected:
            for entry in pending:
                sid = entry[0]
                previous = paths_snapshot[sid] if paths_snapshot is not None else by_id[sid].paths
                if not affected.isdisjoint(previous):
                    related.append(entry)
        while pending:
            event_priority = bool(related)
            if event_priority:
                entry = related.popleft()
                pending.remove(entry)
                sid, path, retry_at = entry
            else:
                sid, path, retry_at = pending.popleft()
            if should_stop() or should_interrupt():
                break
            if retry_at is not None:
                while (remaining := retry_at - time.monotonic()) > 0:
                    if should_stop() or should_interrupt():
                        return dict(self.receipts)
                    time.sleep(min(remaining, 0.1))
            current_path = (paths_snapshot[sid] if paths_snapshot is not None
                            else by_id[sid].paths)
            try:
                cached = _ACCEPTED_PATHS.get(sid)
                if retry_at is not None or (
                        paths_snapshot is not None and cached and cached != tuple(current_path)):
                    # The OPS snapshot may precede our last POST, or a system
                    # reroute may have superseded it. Recheck before retrying.
                    check = self.client.get_json(f'/services/{sid}/path')
                    if check.get('code') in (2001, 2002):
                        self.submission_stop_code = check['code']
                        break
                    if check.get('code') != 0:
                        continue
                    current_path = tuple(seg['id'] for seg in check['data']['segments']
                                         if seg['type'] == 'link')
                    if cached != current_path:
                        _ACCEPTED_PATHS.pop(sid, None)
                if tuple(current_path) == tuple(path.link_ids) or (
                        paths_snapshot is None and cached == tuple(path.link_ids)):
                    continue
            except (RequestException, KeyError, TypeError, ValueError) as error:
                logging.warning('Could not verify conflicting path for %s: %s', sid, error)
                continue
            if not event_priority and not self._probe_before_post(sid, should_stop, should_interrupt):
                break
            if self.gate:
                # A mismatch may have been observed in a different planning batch.
                while (remaining := self.gate.retry_after.get(sid, 0) - time.monotonic()) > 0:
                    if should_stop() or should_interrupt():
                        return dict(self.receipts)
                    time.sleep(min(remaining, 0.1))
                self.gate.retry_after.pop(sid, None)
            try:
                if should_stop() or should_interrupt():
                    break
                logging.info('Route submission: service=%s priority=%s qosMeet=%s '
                             'estimatedFlowCommands=%s links=%s', sid, by_id[sid].priority,
                             by_id[sid].qos_meet, work[sid], path.link_ids)
                request_id = None if retry_at is not None else (request_ids or {}).get(sid)
                started = time.monotonic()
                response = self._submit(by_id[sid], path, request_id=request_id)
                code = response.get('code')
                logging.info('Route POST: service=%s request=%s event_priority=%s code=%s elapsed=%.3fs',
                             sid, self.request_ids[sid], event_priority, code, time.monotonic() - started)
                if code == 0:
                    related.clear()
                if code == 2003:
                    logging.warning('Skipping %s: path already changing', sid)
                    continue
                if code in (2001, 2002):
                    self.submission_stop_code = code
                    break
                if sid in self.receipts:
                    installed = self._confirm(sid, path, response, should_stop, should_interrupt)
                    if not installed:
                        self.receipts.pop(sid, None)
                        _ACCEPTED_PATHS.pop(sid, None)
                        if installed is None:
                            if retry_at is None:
                                pending.append((sid, path, time.monotonic() + _RETRY_DELAY))
                                logging.info('Queued one end-of-batch retry for %s', sid)
                            else:
                                logging.warning('Retry exhausted for %s', sid)
                            continue
                        break
                    _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
            except (RequestException, RuntimeError) as error:
                logging.warning('Route submission error for %s: %s', sid, error)
                if (isinstance(error, RequestException)
                        and (not isinstance(error, HTTPError) or error.response is None
                             or error.response.status_code >= 500)):
                    # Never issue another POST while the outcome of this POST is unknown.
                    logging.warning('Confirming POST with unknown outcome for %s', sid)
                    if not self._confirm(sid, path, {}, should_stop, should_interrupt):
                        _ACCEPTED_PATHS.pop(sid, None)
                        break
                    _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
                    self.receipts[sid] = {'code': 0, 'data': {'result': 'confirmed_after_transport_error'}}
        return dict(self.receipts)


    @classmethod
    def run(cls, state, client: JsonTransport | None = None, should_stop=lambda: False,
            should_interrupt=lambda: False, gate=None) -> dict:
        """Use invocation-local receipts and close only an internally owned client."""
        if client is None:
            from http_utility.sim_client import SimClient
            client = SimClient()
            owned = True
        else:
            owned = False
        try:
            submitter = cls(client, gate)
            receipts = submitter._submit_result(
                state['planning_result'], list(state['services'].values()),
                fallback=state['fallback_result'],
                paths_snapshot=state['service_paths_snapshot'],
                affected_link_list=state.get('affected_link_list', ()),
                topology=state['network_topo'], should_stop=should_stop, should_interrupt=should_interrupt)
            return {'modified_service_ids': list(receipts),
                    'submission_stop_code': submitter.submission_stop_code,
                    'submission_receipts': receipts,
                    'submission_request_ids': dict(submitter.request_ids)}
        finally:
            if owned:
                client.close()
