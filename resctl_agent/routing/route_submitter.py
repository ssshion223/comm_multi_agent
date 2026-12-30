"""Routing graph submission node and transport adapter."""
from collections import deque
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from threading import Condition
from typing import Protocol
from uuid import uuid4
import logging
import time
from http_utility.config import metrics, route_install_slots
from requests.exceptions import HTTPError, RequestException, Timeout

from ..data_class import CandidatePath, PlanningResult, Service, FallbackPlanningResult, stable_paths


# Only cache paths after installation has been confirmed.
_ACCEPTED_PATHS: dict[str, tuple[str, ...]] = {}
_CONFIRM_TIMEOUT = 120.0
_RETRY_DELAY = 1.0
_PROBE_TIMEOUT = 0.2
_PROBE_MAX_WAIT = 10.0
_POST_INTERVAL = 0.100


class InstallWindow:
    """Shared across plans. Only the writer issues POSTs and collects results."""
    def __init__(self):
        self.writer = Condition()
        self.limit = route_install_slots
        self.active = {}
        self.unknown = deque()
        self.next_post = 0.0
        self.stopped = None

    def blocked(self, sid, links):
        return (len(self.active) >= self.limit or sid in self.active
                or any(not links.isdisjoint(job[0]) for job in self.active.values()))

    def collect(self):
        for sid, (_, future, finish) in list(self.active.items()):
            if future.done():
                finish(future)
                del self.active[sid]
                self.writer.notify_all()

    def pause(self, seconds=0.01):
        # Yield the single writer, including to a newer event plan.
        self.writer.wait(seconds)
        self.collect()

    def serial(self, reason):
        if self.limit > 1:
            logging.warning("Switching to serial route installation: %s", reason)
            self.limit = 1


class JsonTransport(Protocol):
    def post_json(self, path: str, body: dict) -> dict: ...
    def get_json(self, path: str, *, timeout: float | None = None) -> dict: ...


class RouteSubmitter:
    """Submit routes through a caller transport or the configured simulator.

    Stop the batch if installation of an accepted or uncertain POST cannot be confirmed.
    Retry a confirmed mismatch once at the end of the batch with a fresh ID.
    """
    def __init__(self, client: JsonTransport, window=None):
        self.client = client
        self.window = window or InstallWindow()
        self.receipts: dict[str, dict] = {}
        self.request_ids: dict[str, str] = {}
        self.result: PlanningResult | None = None
        self.submission_stop_code: int | None = None
        self.unconfirmed = False
        self.pending_installation = None
        self.disappeared = set()
        self.sequence = 0
        self.inflight = set()

    def _confirm_async(self, sid, path, receipt, links, retry_at, pending, should_stop):
        window = self.window
        monitor = RouteSubmitter(self.client, window)
        monitor.sequence = self.sequence
        monitor.request_ids[sid] = self.request_ids[sid]
        self.receipts.pop(sid, None)

        def finish(future):
            self.inflight.discard(sid)
            try:
                installed = future.result()
            except Exception:
                logging.exception("Installation check failed for %s", sid)
                installed = False
            if installed:
                _ACCEPTED_PATHS[sid] = tuple(path.link_ids)
                self.receipts[sid] = receipt or {
                    "code": 0, "data": {"result": "confirmed_after_transport_error"}}
                return
            _ACCEPTED_PATHS.pop(sid, None)
            if monitor.submission_stop_code:
                window.stopped = monitor.submission_stop_code
            elif sid in monitor.disappeared or should_stop():
                return
            elif installed is None:
                window.serial("path mismatch")
                if retry_at is None:
                    pending.append((sid, path, time.monotonic() + _RETRY_DELAY))
            else:
                window.serial("installation unconfirmed")
                window.unknown.append(monitor.pending_installation or dict(
                    service_id=sid, path_id=(receipt.get("data") or {}).get("pathId"),
                    request=monitor.request_ids[sid], links=tuple(path.link_ids)))

        future = self.pool.submit(monitor._wait_installed, sid, path, receipt, should_stop)
        self.inflight.add(sid)
        window.active[sid] = (links, future, finish)

    def _drain(self):
        while self.inflight:
            self.window.pause()
        if self.window.unknown:
            self.unconfirmed = True
            self.pending_installation = self.window.unknown[0]
        if self.window.stopped:
            self.submission_stop_code = self.window.stopped

    @staticmethod
    def _idle_repairs(state):
        """Validate changes against installed loads, including routes left untouched."""
        topology = state["network_topo"]
        services = state["services"]
        free = dict(state["link_res"])
        installed = {}
        for sid, service in services.items():
            if not service.status:
                continue
            node = service.src_node_id
            installed[sid] = set()
            for lid in state["service_paths_snapshot"][sid]:
                link = topology.links.get(lid)
                if not link or node not in (link.src_node_id, link.dst_node_id):
                    logging.warning("Skipping QoS maintenance: unknown installed route for %s", sid)
                    return set()
                dst = link.dst_node_id if node == link.src_node_id else link.src_node_id
                rid = topology.directed_key(lid, node, dst)
                free[rid] = free.get(rid, 0) - service.requirement.bandwidth_bps
                installed[sid].add(rid)
                node = dst
        allowed = set()
        accepted = state["planning_result"].accepted
        targets = set(state["qos_repair_ids"]) & accepted.keys() & installed.keys()
        for sid in sorted(targets, key=lambda s: (-services[s].priority, s)):
            path = accepted[sid]
            if tuple(state["service_paths_snapshot"][sid]) == path.link_ids:
                continue
            demand = services[sid].requirement.bandwidth_bps
            extra = set(path.resource_ids) - installed[sid]
            if all(free.get(rid, 0) >= demand for rid in extra):
                allowed.add(sid)
                # Do not spend bandwidth released by a change that may not install.
                for rid in extra:
                    free[rid] -= demand
        return allowed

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
                metrics.get("probe", self.client, f'/services/{sid}/path',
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
            self.window.next_post = time.monotonic() + _POST_INTERVAL
            response = self.client.post_json(f'/services/{service.service_id}/path', body)
        except HTTPError as error:
            # The simulator can return business code 1003 with HTTP 404.
            if error.response is None:
                raise
            try:
                response = error.response.json()
            except ValueError:
                raise error
            if not isinstance(response, dict) or response.get('code') not in (1003, 1005, 2001, 2002, 2003):
                raise
        if response.get('code') in (1005, 2001, 2002, 2003):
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
                self.unconfirmed = True
                self.pending_installation = dict(service_id=service_id, path_id=expected_id,
                                                 request=self.request_ids.get(service_id),
                                                 links=tuple(path.link_ids))
                metrics.emit("timeout", seq=self.sequence, sid=service_id, request=self.request_ids.get(service_id))
                logging.warning('Stopping route batch: installation unconfirmed after %.1fs for %s',
                                _CONFIRM_TIMEOUT, service_id)
                return False
            time.sleep(0.1)
            if should_stop():
                break
            attempts += 1
            try:
                response = metrics.get("confirm", self.client, f'/services/{service_id}/path')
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
                    metrics.emit("installed", seq=self.sequence, sid=service_id, request=self.request_ids.get(service_id),
                                 attempts=attempts, links=links)
                    logging.info('Path installed: service=%s pathId=%s elapsed=%.3fs',
                                 service_id, expected_id, time.monotonic() - started)
                    return True
                if expected_id is None or data.get('pathId') != expected_id:
                    # The read may still expose the old path during installation.
                    continue
                logging.warning('%s installation ended without '
                                'the requested path (expected=%s actual=%s links=%s)',
                                service_id, expected_id, data.get('pathId'), links)
                return None
            if response.get('code') == 1003:
                self.disappeared.add(service_id)
                logging.warning('Skipping disappeared service %s: %s',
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
                      affected_service_ids: Sequence[str] = (),
                      idle_repairs=None,
                      should_stop=lambda: False, should_interrupt=lambda: False,
                      held=lambda sid, path: False) -> dict[str, dict]:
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
        if idle_repairs is not None:
            routes = {sid: path for sid, path in routes.items() if sid in idle_repairs}
        work = {sid: self._installation_work(by_id[sid], path, topology)
                for sid, path in routes.items()}
        ordered_routes = sorted(routes.items(), key=lambda item: (
            by_id[item[0]].qos_meet is not False,
            -by_id[item[0]].priority,
            work[item[0]],
            item[0],
        ))
        pending = deque((sid, path, None) for sid, path in ordered_routes)
        # A system reroute may already have removed the failed link from the snapshot.
        # Removing one entry at a time preserves the order of all other routes.
        affected = set(affected_link_list)
        related = deque()
        affected_ids = set(affected_service_ids)
        if affected or affected_ids:
            for entry in pending:
                sid = entry[0]
                previous = paths_snapshot[sid] if paths_snapshot is not None else by_id[sid].paths
                if sid in affected_ids or not affected.isdisjoint(previous):
                    related.append(entry)
        window = self.window

        def interrupted():
            return should_interrupt() or bool(window.unknown) or bool(window.stopped)

        while pending or self.inflight:
            window.collect()
            if should_stop() or interrupted() or self.submission_stop_code:
                break
            if not pending or len(window.active) >= window.limit:
                if window.active:
                    window.pause()
                continue
            event_priority = bool(related)
            if event_priority:
                entry = related.popleft()
                pending.remove(entry)
                sid, path, retry_at = entry
            else:
                # Fill a spare slot without moving a conflicting route ahead
                # of its dependency. Preserve priority among eligible routes.
                if window.active and len(window.active) < window.limit:
                    for entry in pending:
                        other, route, retry = entry
                        if retry is not None:
                            continue
                        old = paths_snapshot[other] if paths_snapshot is not None else by_id[other].paths
                        if not window.blocked(other, set(old).union(route.link_ids)):
                            pending.remove(entry)
                            pending.appendleft(entry)
                            break
                sid, path, retry_at = pending.popleft()
            if should_stop() or should_interrupt():
                break
            if held(sid, path):
                logging.info('Deferring affected service until replanning: %s', sid)
                continue
            if retry_at is not None:
                while (remaining := retry_at - time.monotonic()) > 0:
                    if should_stop() or should_interrupt():
                        return dict(self.receipts)
                    time.sleep(min(remaining, 0.1))
            current_path = (paths_snapshot[sid] if paths_snapshot is not None
                            else by_id[sid].paths)
            occupied = set(current_path) | set(path.link_ids)
            while window.blocked(sid, occupied) and not (should_stop() or interrupted()):
                window.pause()
            if should_stop() or interrupted():
                break
            if idle_repairs is not None and not self._probe_before_post(sid, should_stop, should_interrupt):
                break
            try:
                if idle_repairs is not None:
                    live = metrics.get("qos_recheck", self.client, f'/services/{sid}', timeout=2)
                    if live.get('code') in (2001, 2002):
                        self.submission_stop_code = live['code']
                        break
                    data = live.get("data") or {}
                    links = tuple(s["id"] for s in (data.get("path") or {}).get("segments", ())
                                  if s["type"] == "link")
                    if (live.get("code") != 0 or data.get("status") != "running"
                            or (data.get("actual") or {}).get("qosMeet") is not False
                            or links != tuple(current_path)):
                        continue
                cached = _ACCEPTED_PATHS.get(sid)
                if idle_repairs is None and (retry_at is not None or (
                        paths_snapshot is not None and cached and cached != tuple(current_path))):
                    # The OPS snapshot may precede our last POST, or a system
                    # reroute may have superseded it. Recheck before retrying.
                    check = metrics.get("path_recheck", self.client, f'/services/{sid}/path')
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
            if idle_repairs is None and not event_priority and not self._probe_before_post(sid, should_stop, should_interrupt):
                break
            try:
                occupied.update(current_path)
                window.collect()
                while not (should_stop() or interrupted()):
                    delay = window.next_post - time.monotonic()
                    if not window.blocked(sid, occupied) and delay <= 0:
                        break
                    window.pause(min(0.01, delay) if delay > 0 else 0.01)
                if should_stop() or interrupted():
                    break
                if held(sid, path):
                    logging.info('Deferring affected service after probe: %s', sid)
                    continue
                logging.info('Route submission: service=%s priority=%s qosMeet=%s '
                             'estimatedFlowCommands=%s links=%s', sid, by_id[sid].priority,
                             by_id[sid].qos_meet, work[sid], path.link_ids)
                request_id = None if retry_at is not None else (request_ids or {}).get(sid)
                request_id = request_id or f'route-{uuid4().hex}'
                metrics.emit("post", seq=self.sequence, sid=sid, request=request_id, priority=by_id[sid].priority,
                             meet=by_id[sid].qos_meet, old=current_path, new=path.link_ids,
                             first_priority=event_priority, retry=retry_at is not None,
                             install_slots=window.limit, installing=len(window.active))
                response = self._submit(by_id[sid], path, request_id=request_id)
                code = response.get('code')
                metrics.emit("post_result", seq=self.sequence, request=request_id, sid=sid, code=code)
                if code == 0:
                    related.clear()
                if code in (1005, 2003):
                    window.serial("rate limited or path already changing")
                    if retry_at is None:
                        pending.appendleft((sid, path, time.monotonic() + _RETRY_DELAY))
                        if event_priority:
                            related.appendleft(pending[0])
                    else:
                        logging.warning('Route retry exhausted for %s: code=%s', sid, code)
                    continue
                if code in (2001, 2002):
                    window.stopped = code
                    self.submission_stop_code = code
                    break
                if sid in self.receipts:
                    self._confirm_async(sid, path, response, occupied, retry_at, pending, should_stop)
            except (RequestException, RuntimeError) as error:
                logging.warning('Route submission error for %s: %s', sid, error)
                if (isinstance(error, RequestException)
                        and (not isinstance(error, HTTPError) or error.response is None
                             or error.response.status_code >= 500)):
                    # Never issue another POST while the outcome of this POST is unknown.
                    logging.warning('Confirming POST with unknown outcome for %s', sid)
                    window.serial("unknown POST outcome")
                    self._confirm_async(sid, path, {}, occupied, retry_at, pending, should_stop)
        return dict(self.receipts)


    @classmethod
    def recheck(cls, pending, client=None):
        """Replan after three consistent observations, without claiming POST success."""
        owned = client is None
        if owned:
            from http_utility.sim_client import SimClient
            client = SimClient()
        sid = pending["service_id"]
        previous = pending.pop("observed", None)
        count = pending.pop("observations", 0)
        try:
            try:
                reply = metrics.get("timeout_recheck", client, f"/services/{sid}/path", timeout=3)
            except HTTPError as error:
                reply = error.response.json() if error.response is not None else {}
            code = reply.get("code")
            if code in (2001, 2002, 1003):
                _ACCEPTED_PATHS.pop(sid, None)
                return code
            data = reply.get("data") or {}
            links = tuple(s["id"] for s in data.get("segments", []) if s["type"] == "link")
            if (code == 0 and links == pending["links"] and
                    (pending["path_id"] is None or pending["path_id"] == data.get("pathId"))):
                _ACCEPTED_PATHS[sid] = links
                return 0
            if code == 0 and links and all(links):
                observed = (data.get("pathId"), links)
                pending["observed"] = observed
                pending["observations"] = count + 1 if previous == observed else 1
                if pending["observations"] >= 3:
                    logging.warning("Stable alternate path after timeout for %s: %s", sid, links)
                    _ACCEPTED_PATHS[sid] = links
                    return "path_changed"
        except (RequestException, ValueError, KeyError, TypeError):
            logging.warning("Could not recheck pending route for %s", sid)
        finally:
            if owned:
                client.close()
        return None

    @classmethod
    def run(cls, state, client: JsonTransport | None = None, should_stop=lambda: False,
            should_interrupt=lambda: False, held=lambda sid, path: False, *, window=None) -> dict:
        """Use invocation-local receipts and close only an internally owned client."""
        if client is None:
            from http_utility.sim_client import SimClient
            client = SimClient()
            owned = True
        else:
            owned = False
        try:
            preferred, changed, missing = {}, [], []
            if state.get('event_replan'):
                preferred = stable_paths(state)
                routes = state['all_routes']
                changed = sorted(sid for sid, links in preferred.items()
                                 if sid in routes and routes[sid].link_ids != links)
                missing = sorted(preferred.keys() - routes.keys())
                logging.info('Event plan: preferred=%d retained=%d planned_changes=%s unassigned=%s',
                             len(preferred), len(preferred) - len(changed) - len(missing),
                             changed, missing)
            submitter = cls(client, window)
            submitter.sequence = state.get("plan_sequence", 0)
            idle = cls._idle_repairs(state) if state.get("qos_only") else None
            info = state["planning_result"].solver_info
            metrics.emit("plan", seq=submitter.sequence, priority=info.get("priority_sum"),
                         tradeoff=info.get("priority_tradeoff", 0),
                         congestion_before=info.get("congestion_before"),
                         congestion_after=info.get("congestion_after"),
                         congestion_changes=info.get("congestion_changes", 0),
                         accepted=len(state["planning_result"].accepted), fallback=len(state["fallback_result"].routes),
                         preferred=len(preferred), changed=changed, missing=missing,
                         idle_changes=sorted(idle) if idle is not None else None)
            if state.get("qos_repair_ids"):
                logging.info("QoS recovery: targets=%s idle_changes=%s",
                             state["qos_repair_ids"], sorted(idle) if idle is not None else "event plan")
            with ThreadPoolExecutor(max_workers=2, thread_name_prefix="route-confirm") as pool:
                submitter.pool = pool
                with submitter.window.writer:
                    try:
                        submitter._submit_result(
                            state['planning_result'], list(state['services'].values()),
                            fallback=state['fallback_result'],
                            paths_snapshot=state['service_paths_snapshot'],
                            affected_link_list=state.get('affected_link_list', ()),
                            affected_service_ids=state.get('affected_service_ids', ()),
                            idle_repairs=idle,
                            topology=state['network_topo'], should_stop=should_stop, should_interrupt=should_interrupt,
                            held=held)
                    finally:
                        submitter._drain()
                    receipts = {s: submitter.receipts[s] for s in submitter.request_ids
                                if s in submitter.receipts}
            return {'modified_service_ids': list(receipts),
                    'installation_unconfirmed': submitter.unconfirmed,
                    'pending_installation': submitter.pending_installation,
                    'submission_stop_code': submitter.submission_stop_code,
                    'submission_receipts': receipts,
                    'submission_request_ids': dict(submitter.request_ids)}
        finally:
            if owned:
                client.close()
