"""Routing graph submission node and transport adapter."""
from concurrent.futures import FIRST_COMPLETED, wait
from config.rollout import CONFIRM_TIMEOUT, STARTUP, STEADY, OBSERVE_MAX, STARTUP_PROBES
from .rollout import Moves, Rollout, Ticket
from .switch_guard import SwitchGuard
from typing import Protocol
from uuid import uuid4
import logging
import time
from requests.exceptions import HTTPError, RequestException

from ..data_class import CandidatePath, Service


# Only cache paths after installation has been confirmed.
_ACCEPTED_PATHS: dict[str, tuple[str, ...]] = {}
_CONFIRMED_AT = {}
_SETTLE_SECONDS = 8.0


class JsonTransport(Protocol):
    def post_json(self, path: str, body: dict) -> dict: ...
    def get_json(self, path: str) -> dict: ...


class RouteSubmitter:
    """One writer and a bounded set of outstanding simulator installs."""
    def __init__(self, client: JsonTransport):
        self.client = client
        self.impacts = {}
        self.feasible_current = set()
        self.receipts: dict[str, dict] = {}
        self.request_ids: dict[str, str] = {}
        self.changes = {}
        self.decisions = {}
        self.follow_up = False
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
            decision = self.decisions[service.service_id]
            logging.info("Route POST: service=%s request=%s observedEvents=%s tier=P%d reason=%s",
                         service.service_id, request_id, self.impacts.get(service.service_id, []),
                         decision.tier, decision.reason)
            post = getattr(self.client, "post_path", self.client.post_json)
            response = post(f'/services/{service.service_id}/path', body)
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
        return response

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

    def _read(self, sid, probe=None):
        try:
            if probe is not None:
                return probe.result()
            path = f"/services/{sid}/path"
            if hasattr(self.client, "probe_path"):
                return self.client.probe_path(path)
            return self.client.get_json(path)
        except HTTPError as error:
            if error.response is not None:
                try:
                    return error.response.json()
                except ValueError:
                    pass
        except (RequestException, ValueError):
            logging.warning("Path confirmation query failed for %s", sid)
        return {}

    @staticmethod
    def _links(data):
        return tuple(seg["id"] for seg in (data.get("segments") or [])
                     if seg.get("type") == "link")

    def _post_move(self, sid, path, moves, interrupted):
        svc, rollout = moves.services[sid], moves.rollout
        old = tuple(svc.paths)
        cached = _ACCEPTED_PATHS.get(sid)
        if cached and cached != old:
            # A lost path echo or an external reroute makes this plan stale.
            reply = self._read(sid)
            if reply.get("code") in (2001, 2002):
                self.submission_stop_code = reply["code"]
                return
            if reply.get("code") != 0:
                rollout.retry_after[sid] = time.monotonic() + 1.2
                self.follow_up = True
                return
            live = self._links(reply.get("data") or {})
            if live != old:
                self.changes[sid] = {"before": list(old), "after": list(live)}
                self.follow_up = True
                return
            _ACCEPTED_PATHS.pop(sid, None)
        if (self.decisions[sid].tier == 4 and sid not in self.impacts and sid in self.feasible_current
                and cached == old and svc.qos_meet is not False
                and time.monotonic() - _CONFIRMED_AT.get(sid, -1e9) < _SETTLE_SECONDS):
            return
        if interrupted():
            return
        # Long batches can change the measured cost before a queued move starts.
        if self.decisions[sid].reason in ('target_gain', 'explore'):
            fresh = self.guard.decide(sid, path, moves.seconds(sid), sid in moves.broken)
            if not fresh.send:
                logging.info("SWITCH_DECISION service=%s action=hold reason=cost_changed", sid)
                return
            self.decisions[sid] = fresh
        started = time.monotonic()
        try:
            receipt = self._submit(svc, path)
        except RuntimeError as error:
            logging.warning("Rejected route service=%s: %s", sid, error)
            return
        except (RequestException, ValueError, KeyError, TypeError) as error:
            if isinstance(error, HTTPError) and error.response is not None and 400 <= error.response.status_code < 500:
                logging.warning("HTTP rejection service=%s status=%s", sid, error.response.status_code)
                return
            # A timeout is not a rejection. Hold the reservation until GET
            # confirms the live route. Never blindly duplicate an uncertain POST.
            logging.warning("Unknown POST outcome service=%s error=%s", sid, type(error).__name__)
            receipt = {"code": None}
            rollout.congested(time.monotonic(), "transport")
        code = receipt.get("code")
        if code in (2001, 2002):
            self.submission_stop_code = code
            return
        if code == 1003:
            return
        if code == 2003:
            rollout.congested(time.monotonic(), "post_busy")
        moves.reserve(sid)
        decision = self.decisions[sid]
        info = svc.switch_info or {}
        # Freeze the pre-change baseline with the request, including across preemption.
        switch = dict(n=info.get('n', 0), rate=info.get('rate', 0.),
                      prior_bad=info.get('prior_bad', False), counted=info.get('counted', False),
                      can_return=(decision.tier >= 2 and decision.reason != 'rollback'
                                  and started - self.batch_start <= OBSERVE_MAX),
                      request=self.request_ids[sid], reason=decision.reason)
        rollout.active[sid] = Ticket(
            path, old, moves.old[sid] | moves.new[sid], moves.demand[sid],
            self.request_ids[sid], receipt, started, moves.work[sid], started + .15, switch=switch)

    def _poll(self, sid, moves, inherited):
        rollout = moves.rollout
        ticket = rollout.active[sid]
        reply = self._read(sid, ticket.probe)
        ticket.probe = None
        code = reply.get("code")
        now = time.monotonic()
        age = now - ticket.started
        ticket.polls += 1
        if code in (2001, 2002):
            self.submission_stop_code = code
            return
        if age >= 15 and not ticket.slow:
            ticket.slow = True
            rollout.congested(now, "slow_install")
        # GET 2003 means installation may still be running. A short busy
        # period is normal and does not by itself justify shrinking the window.
        ticket.next_poll = now + (3. if age >= CONFIRM_TIMEOUT else min(1., .15 * ticket.polls))
        if code not in (0, 1003):
            return
        data = reply.get("data") or {}
        live = self._links(data)
        expected = (ticket.receipt.get("data") or {}).get("pathId")
        installed = (code == 0 and live == tuple(ticket.path.link_ids)
                     and (not expected or data.get("pathId") == expected))
        if not installed and code == 0:
            # A previous route can be visible before installation starts.
            # Busy POSTs were refused, so retry them only after a live read.
            grace = 1.2 if ticket.receipt.get("code") == 2003 else CONFIRM_TIMEOUT
            if age < grace and (live in (ticket.before, tuple(ticket.path.link_ids)) or not live):
                return
        del rollout.active[sid]
        self.request_ids[sid] = ticket.request
        if code == 0:
            self.changes[sid] = {"before": list(ticket.before), "after": list(live)}
        if not installed or ticket.receipt.get("code") == 2003:
            _ACCEPTED_PATHS.pop(sid, None)
            rollout.retry_after[sid] = now + 1.2
            self.follow_up = True
            logging.warning("Reconcile service=%s code=%s elapsed=%.2f", sid, code, age)
            return
        # Inherited tickets are already charged against the frozen budget.
        # Continue independent moves, then resync once for all released links.
        if not inherited:
            moves.release(sid)
        self.receipts[sid] = ticket.receipt if ticket.receipt.get("code") == 0 else {
            "code": 0, "data": {"result": "confirmed_after_transport_error"}}
        _ACCEPTED_PATHS[sid] = live
        _CONFIRMED_AT[sid] = now
        if ticket.switch:
            self.changes[sid]['switch'] = dict(ticket.switch, elapsed=age, confirmed_at=now)
        rollout.completed(ticket, now, sid)
        rollout.waiting_since.pop(sid, None)
        logging.info("Path installed: service=%s pathId=%s elapsed=%.3fs", sid, data.get("pathId"), age)

    def _await_probe(self, rollout, moves, inherited, deadline, should_interrupt):
        """After filling available POST slots, race due GETs on independent paths.

        Only the scheduling thread applies replies. Each ticket holds at most
        one read, so an interrupt cannot drop the read or free bandwidth twice.
        """
        active = rollout.active
        reading = [ticket.probe for ticket in active.values() if ticket.probe is not None]
        queued = sorted((ticket.next_poll, sid) for sid, ticket in active.items()
                        if ticket.probe is None)
        now = time.monotonic()
        pause = min(.05, deadline - now)
        async_read = getattr(self.client, "probe_path_async", None) if rollout.startup else None
        for due, sid in queued:
            if due > now:
                pause = min(pause, due - now)
                break
            if not async_read:
                self._poll(sid, moves, sid in inherited)
                return
            if len(reading) >= STARTUP_PROBES or should_interrupt():
                break
            probe = async_read(f"/services/{sid}/path")
            active[sid].probe = probe
            reading.append(probe)
        if pause > 0 and not should_interrupt():
            if reading:
                wait(reading, timeout=pause, return_when=FIRST_COMPLETED)
            else:
                time.sleep(pause)

    def _schedule(self, state, rollout, should_stop, should_interrupt, blocks, emergency, recovery):
        protected = state["planning_result"].accepted
        fallback = state["fallback_result"].routes
        if protected.keys() & fallback.keys():
            raise ValueError("Protected and fallback routes overlap")
        routes = {**protected, **fallback}
        services = state["services"]
        start = self.batch_start = time.monotonic()
        work = {sid: self._installation_work(services[sid], path, state["network_topo"])
                for sid, path in routes.items()}
        moves = Moves(state, routes, work, rollout, start)
        inherited = set(rollout.active)
        pending = {sid for sid, path in routes.items()
                   if sid not in inherited and services[sid].status
                   and tuple(services[sid].paths) != tuple(path.link_ids)}
        if pending:
            self.guard = SwitchGuard(state)
            pending = self.guard.admit(pending, routes, moves)
            self.decisions = moves.decisions
        remaining = state.get("startup_remaining", 0.)
        rollout.set_phase(remaining > 0)
        budget = min(remaining, STARTUP.review) if remaining > 0 else STEADY.review
        deadline = start + (min(3., budget) if self.impacts else budget)

        def interrupted():
            return should_stop() or emergency()

        def stale(sid):
            return interrupted() or (should_interrupt() and (
                sid in fallback or blocks is None or blocks(sid, routes[sid], services[sid].paths)))

        logging.info("ROLLOUT ready=%d inherited=%d slots=%d startup_remaining=%.1f focused=%s",
                     len(pending), len(inherited), rollout.window, remaining, bool(self.impacts))
        peak = len(inherited)
        waits = {}
        while pending or rollout.active:
            if interrupted() or self.submission_stop_code or self.follow_up:
                break
            # Apply every available result before admitting another move. A
            # slow read on one path must not delay an unrelated completion.
            for sid, ticket in list(rollout.active.items()):
                if ticket.probe is not None and ticket.probe.done():
                    self._poll(sid, moves, sid in inherited)
                    if self.submission_stop_code:
                        break
            if self.submission_stop_code or self.follow_up or interrupted():
                break
            now = time.monotonic()
            if now >= deadline:
                self.follow_up = True
                break
            sid = moves.choose(pending, now, fallback) if pending else None
            if recovery() and (sid is None or moves.urgency(sid) > 1):
                # Yield low-priority work at a safe boundary. Keep active tickets.
                self.follow_up = True
                break
            if sid is not None:
                pending.remove(sid)
                if not stale(sid):
                    self._post_move(sid, routes[sid], moves, lambda: stale(sid))
                    peak = max(peak, len(rollout.active))
                continue
            if not rollout.active:
                if pending:
                    logging.info("DEFER capacity_or_backoff=%s", sorted(pending))
                    self.follow_up = any(rollout.retry_after.get(k, 0) > now for k in pending)
                break
            if should_interrupt():
                break
            reason = moves.blocked_by if pending else 'confirm_only'
            self._await_probe(rollout, moves, inherited, deadline, should_interrupt)
            waits[reason] = waits.get(reason, 0.) + time.monotonic() - now
        logging.info("ROLLOUT_END peak_inflight=%d slots=%d outstanding=%d pending=%d wait_s=%s",
                     peak, rollout.window, len(rollout.active), len(pending),
                     {k: round(v, 3) for k, v in waits.items()})
        if inherited.difference(rollout.active):
            self.follow_up = True
        if should_interrupt():
            logging.info("PREEMPT unsent=%d outstanding=%d", len(pending), len(rollout.active))
            self.follow_up = True

    @classmethod
    def run(cls, state, client: JsonTransport | None = None, should_stop=lambda: False,
            should_interrupt=lambda: False, blocks=None, initial: bool = False,
            rollout=None, emergency=None, recovery=lambda: False) -> dict:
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
            if emergency is None:
                emergency = should_interrupt if blocks is None else lambda: False
            submitter._schedule(state, rollout or Rollout(), should_stop, should_interrupt,
                                blocks, emergency, recovery)
            for entry in submitter.changes.values():
                if 'switch' in entry:
                    info = entry['switch']
                    info['age'] = max(0., time.monotonic() - info.pop('confirmed_at'))
            receipts = submitter.receipts
            logging.info("BATCH active=%d planned=%d attempted_services=%d installed=%d interrupted=%s stop=%s",
                         sum(s.status for s in state['services'].values()), len(state.get("all_routes", {})),
                         len(submitter.request_ids), len(receipts), should_interrupt(), submitter.submission_stop_code)
            for sid, reason in state['fallback_result'].solver_info.get("skipped_services", {}).items():
                logging.warning("SKIP service=%s reason=%s", sid, reason)
            if submitter.impacts:
                for sid in state["planning_result"].rejected:
                    logging.info("DEFER service=%s reason=full_replan", sid)
            return {'modified_service_ids': list(receipts),
                    'confirmed_changes': submitter.changes,
                    'follow_up': submitter.follow_up,
                    'submission_stop_code': submitter.submission_stop_code,
                    'submission_receipts': receipts,
                    'submission_request_ids': dict(submitter.request_ids)}
        finally:
            if owned:
                client.close()
