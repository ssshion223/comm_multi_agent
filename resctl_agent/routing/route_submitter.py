"""Routing graph submission node and transport adapter."""
from collections import deque
from collections.abc import Mapping, Sequence
from typing import Protocol
from uuid import uuid4
import logging
import time
from requests.exceptions import HTTPError, RequestException

from ..data_class import CandidatePath, PlanningResult, Service, FallbackPlanningResult


# Only cache paths after installation has been confirmed.
_ACCEPTED_PATHS: dict[str, tuple[str, ...]] = {}
_CONFIRMED_AT = {}
_SETTLE_SECONDS = 8.0
_CONFIRM_TIMEOUT = 120.0
_RETRY_DELAY = 1.0


class JsonTransport(Protocol):
    def post_json(self, path: str, body: dict) -> dict: ...
    def get_json(self, path: str) -> dict: ...


class RouteSubmitter:
    """Submit routes through a caller transport or the configured simulator.

    Stop the batch if installation of an accepted or uncertain POST cannot be confirmed.
    Retry a confirmed mismatch once at the end of the batch with a fresh ID.
    """
    def __init__(self, client: JsonTransport):
        self.client = client
        self.impacts = {}
        self.feasible_current = set()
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
            logging.info("Route POST: service=%s request=%s observedEvents=%s",
                         service.service_id, request_id, self.impacts.get(service.service_id, []))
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
        logging.info("POST_RESPONSE service=%s request=%s code=%s", service.service_id,
                     request_id, response.get("code"))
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
            time.sleep(min(.50, .10 + .05 * attempts))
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
                if expected_id is None or (attempts < 5 and data.get("pathId") != expected_id):
                    # A previous path can still be visible just after admission.
                    continue
                logging.warning('%s installation ended without '
                                'the requested path (expected=%s actual=%s links=%s)',
                                service_id, expected_id, data.get('pathId'), links)
                return None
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
                      *, topology,
                      should_stop=lambda: False, should_interrupt=lambda: False,
                      blocks=None, initial: bool = False) -> dict[str, dict]:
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
            bool(by_id[item[0]].paths) and item[0] in self.feasible_current,
            by_id[item[0]].qos_meet is not False,
            -by_id[item[0]].priority,
            work[item[0]],
            item[0],
        ))
        pending = deque((sid, path, None) for sid, path in ordered_routes)
        if initial and len(pending) > 1:
            return self._submit_initial_batch(
                pending, by_id, result, paths_snapshot, work,
                should_stop=should_stop, should_interrupt=should_interrupt, blocks=blocks)
        while pending:
            sid, path, retry_at = pending.popleft()
            if should_stop():
                break
            if should_interrupt():
                # An event no longer discards the rest of the batch. Only routes
                # touching the changed objects are deferred; independent routes
                # keep installing while the event is handed to the next pass.
                if blocks is None:
                    break
                if sid not in result.accepted or blocks(sid, path, by_id[sid].paths):
                    logging.info("DEFER service=%s reason=stale_snapshot", sid)
                    continue
            if retry_at is not None:
                while (remaining := retry_at - time.monotonic()) > 0:
                    if should_stop():
                        break
                    if should_interrupt() and blocks is None:
                        break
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
                if (sid not in self.impacts and sid in self.feasible_current
                        and cached == tuple(current_path)
                        and by_id[sid].qos_meet is not False
                        and time.monotonic() - _CONFIRMED_AT.get(sid, -1e9) < _SETTLE_SECONDS):
                    logging.info("Settling confirmed route: service=%s", sid)
                    continue
                if tuple(current_path) == tuple(path.link_ids) or (
                        paths_snapshot is None and cached == tuple(path.link_ids)):
                    logging.info("SKIP service=%s reason=identical_path", sid)
                    continue
            except (RequestException, KeyError, TypeError, ValueError) as error:
                logging.warning('Could not verify conflicting path for %s: %s', sid, error)
                continue
            try:
                if should_stop():
                    break
                if should_interrupt():
                    if blocks is None:
                        break
                    if sid not in result.accepted or blocks(sid, path, current_path):
                        logging.info("DEFER service=%s reason=stale_snapshot", sid)
                        continue
                logging.info('Route submission: service=%s priority=%s qosMeet=%s '
                             'estimatedFlowCommands=%s links=%s', sid, by_id[sid].priority,
                             by_id[sid].qos_meet, work[sid], path.link_ids)
                request_id = None if retry_at is not None else (request_ids or {}).get(sid)
                response = self._submit(by_id[sid], path, request_id=request_id)
                code = response.get('code')
                if code == 2003:
                    logging.warning('Skipping %s: path already changing', sid)
                    continue
                if code in (2001, 2002):
                    self.submission_stop_code = code
                    break
                if sid in self.receipts:
                    installed = self._wait_installed(sid, path, response, should_stop)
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
                    _CONFIRMED_AT[sid] = time.monotonic()
            except (RequestException, RuntimeError) as error:
                logging.warning('Route submission error for %s: %s', sid, error)
                if (isinstance(error, RequestException)
                        and (not isinstance(error, HTTPError) or error.response is None
                             or error.response.status_code >= 500)):
                    # Never issue another POST while the outcome of this POST is unknown.
                    logging.warning('Confirming POST with unknown outcome for %s', sid)
                    if not self._wait_installed(sid, path, {}, should_stop):
                        _ACCEPTED_PATHS.pop(sid, None)
                        break
                    _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
                    _CONFIRMED_AT[sid] = time.monotonic()
                    self.receipts[sid] = {'code': 0, 'data': {'result': 'confirmed_after_transport_error'}}
        return dict(self.receipts)


    def _submit_initial_batch(self, pending, by_id, result, paths_snapshot, work, *,
                              should_stop, should_interrupt, blocks) -> dict[str, dict]:
        """Post independent initial routes before waiting for their installs.

        Waiting for one installation before POSTing the next serializes the
        whole initial rollout behind the simulator's per-service install time
        (often 8-20 s).  That is the main reason most test services remain on
        their default paths through the first 300 s.  The routes are capacity-
        independent, so POST them back-to-back and confirm them afterwards.
        """
        awaiting = []
        retries = []
        for sid, path, _ in pending:
            if should_stop():
                break
            if should_interrupt():
                if blocks is None:
                    break
                if sid not in result.accepted or blocks(sid, path, by_id[sid].paths):
                    logging.info("DEFER service=%s reason=stale_snapshot", sid)
                    continue
            current_path = (paths_snapshot[sid] if paths_snapshot is not None
                            else by_id[sid].paths)
            try:
                cached = _ACCEPTED_PATHS.get(sid)
                if paths_snapshot is not None and cached and cached != tuple(current_path):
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
                if (sid not in self.impacts and sid in self.feasible_current
                        and cached == tuple(current_path)
                        and by_id[sid].qos_meet is not False
                        and time.monotonic() - _CONFIRMED_AT.get(sid, -1e9) < _SETTLE_SECONDS):
                    logging.info("Settling confirmed route: service=%s", sid)
                    continue
                if tuple(current_path) == tuple(path.link_ids) or (
                        paths_snapshot is None and cached == tuple(path.link_ids)):
                    logging.info("SKIP service=%s reason=identical_path", sid)
                    continue
            except (RequestException, KeyError, TypeError, ValueError) as error:
                logging.warning('Could not verify conflicting path for %s: %s', sid, error)
                continue
            try:
                if should_stop():
                    break
                if should_interrupt():
                    if blocks is None:
                        break
                    if sid not in result.accepted or blocks(sid, path, current_path):
                        logging.info("DEFER service=%s reason=stale_snapshot", sid)
                        continue
                logging.info('Route submission: service=%s priority=%s qosMeet=%s '
                             'estimatedFlowCommands=%s links=%s', sid, by_id[sid].priority,
                             by_id[sid].qos_meet, work[sid], path.link_ids)
                response = self._submit(by_id[sid], path)
                code = response.get('code')
                if code == 2003:
                    logging.warning('Skipping %s: path already changing', sid)
                    continue
                if code in (2001, 2002):
                    self.submission_stop_code = code
                    break
                if sid in self.receipts:
                    awaiting.append((sid, path, response))
            except (RequestException, RuntimeError) as error:
                logging.warning('Route submission error for %s: %s', sid, error)
                if (isinstance(error, RequestException)
                        and (not isinstance(error, HTTPError) or error.response is None
                             or error.response.status_code >= 500)):
                    logging.warning('Confirming POST with unknown outcome for %s', sid)
                    if not self._wait_installed(sid, path, {}, should_stop):
                        _ACCEPTED_PATHS.pop(sid, None)
                        self.receipts.pop(sid, None)
                        if self.submission_stop_code in (2001, 2002):
                            break
                    else:
                        _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
                        _CONFIRMED_AT[sid] = time.monotonic()
                continue
        # Confirm the batches of in-flight installs.  An event arriving here
        # must not drop accepted routes; the next event_update re-plans them.
        deadline = time.monotonic() + 120.
        for index, (sid, path, response) in enumerate(awaiting):
            if should_stop() or self.submission_stop_code in (2001, 2002):
                for unconfirmed, _, _ in awaiting[index:]:
                    self.receipts.pop(unconfirmed, None)
                    _ACCEPTED_PATHS.pop(unconfirmed, None)
                break
            if time.monotonic() > deadline:
                logging.warning('Initial installation confirmation deadline reached; '
                                '%d routes deferred to the next pass', len(awaiting) - index)
                for unconfirmed, _, _ in awaiting[index:]:
                    self.receipts.pop(unconfirmed, None)
                    _ACCEPTED_PATHS.pop(unconfirmed, None)
                break
            installed = self._wait_installed(sid, path, response, should_stop)
            if installed:
                _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
                _CONFIRMED_AT[sid] = time.monotonic()
            else:
                self.receipts.pop(sid, None)
                _ACCEPTED_PATHS.pop(sid, None)
                if installed is None:
                    retries.append((sid, path))
                    logging.info('Queued one end-of-batch retry for %s', sid)
                elif self.submission_stop_code in (2001, 2002):
                    break
        for sid, path in retries:
            if should_stop() or self.submission_stop_code in (2001, 2002):
                break
            if should_interrupt():
                if blocks is None:
                    break
                if sid not in result.accepted or blocks(sid, path, by_id[sid].paths):
                    logging.info("DEFER service=%s reason=stale_snapshot", sid)
                    continue
            try:
                check = self.client.get_json(f'/services/{sid}/path')
                if check.get('code') in (2001, 2002):
                    self.submission_stop_code = check['code']
                    break
                if check.get('code') != 0:
                    continue
                current_path = tuple(seg['id'] for seg in check['data']['segments']
                                     if seg['type'] == 'link')
                if tuple(current_path) == tuple(path.link_ids):
                    logging.info("SKIP service=%s reason=identical_path", sid)
                    continue
                logging.info('Route submission: service=%s priority=%s qosMeet=%s '
                             'estimatedFlowCommands=%s links=%s', sid, by_id[sid].priority,
                             by_id[sid].qos_meet, work[sid], path.link_ids)
                response = self._submit(by_id[sid], path)
                code = response.get('code')
                if code == 2003:
                    logging.warning('Skipping %s: path already changing', sid)
                    continue
                if code in (2001, 2002):
                    self.submission_stop_code = code
                    break
                if sid in self.receipts:
                    installed = self._wait_installed(sid, path, response, should_stop)
                    if installed:
                        _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
                        _CONFIRMED_AT[sid] = time.monotonic()
                    else:
                        self.receipts.pop(sid, None)
                        _ACCEPTED_PATHS.pop(sid, None)
                        logging.warning('Retry exhausted for %s', sid)
            except (RequestException, RuntimeError) as error:
                logging.warning('Initial retry failed for %s: %s', sid, error)
        return dict(self.receipts)

    @classmethod
    def run(cls, state, client: JsonTransport | None = None, should_stop=lambda: False,
            should_interrupt=lambda: False, blocks=None, initial: bool = False) -> dict:
        """Use invocation-local receipts and close only an internally owned client."""
        if client is None:
            from http_utility.sim_client import SimClient
            client = SimClient()
            owned = True
        else:
            owned = False
        try:
            submitter = cls(client)
            submitter.impacts = state.get("impacts") or {}
            submitter.feasible_current = {
                c.service.service_id for c in state.get("candidates", [])
                if any(p.link_ids == tuple(c.service.paths) for p in c.paths)
            }
            receipts = submitter._submit_result(
                state['planning_result'], list(state['services'].values()),
                fallback=state['fallback_result'],
                paths_snapshot=state['service_paths_snapshot'],
                topology=state['network_topo'], should_stop=should_stop, should_interrupt=should_interrupt,
                blocks=blocks, initial=initial)
            logging.info("BATCH active=%d planned=%d attempted_services=%d installed=%d interrupted=%s stop=%s",
                         sum(s.status for s in state['services'].values()), len(state.get("all_routes", {})),
                         len(submitter.request_ids), len(receipts), should_interrupt(), submitter.submission_stop_code)
            for sid, reason in state['fallback_result'].solver_info.get("skipped_services", {}).items():
                logging.warning("SKIP service=%s reason=%s", sid, reason)
            if submitter.impacts:
                for sid in state["planning_result"].rejected:
                    logging.info("DEFER service=%s reason=full_replan", sid)
            return {'modified_service_ids': list(receipts),
                    'submission_stop_code': submitter.submission_stop_code,
                    'submission_receipts': receipts,
                    'submission_request_ids': dict(submitter.request_ids)}
        finally:
            if owned:
                client.close()
