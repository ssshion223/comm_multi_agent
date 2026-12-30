import asyncio
import logging
import os
import time
from uuid import uuid4
from http_utility.config import metrics

from a2a_utility import AgentClient
from .state import OrchestrateGraphState


class ResctlDispatcher:
    def __init__(self, resctl_client: AgentClient, ops_dispatcher):
        self.resctl_client = resctl_client
        self.ops = ops_dispatcher
        self.replan = asyncio.Event()
        self.active = False
        self.refreshing = False
        self.retry_affected = set()
        self.retry_events = {}
        self.repairs = {}
        self.is_switching = lambda: False
        # Microseconds fit the exact integer range of A2A protobuf numbers.
        self.sequence = time.time_ns() // 1000

    async def notify(self, changes):
        metrics.emit("notify", active=self.active, seq=self.sequence,
                     links=changes.get("links", []), nodes=changes.get("nodes", []))
        self.replan.set()
        if not self.active or not any(changes.values()):
            return
        # Events arriving during a sync can be newer than the snapshot being built.
        seq = self.sequence + int(self.refreshing)
        try:
            reply = await self.resctl_client.call({
                "type": "HOLD_AFFECTED",
                "payload": {"sequence": seq, "generation": os.getenv("AGENT_GENERATION", ""),
                            **{k: changes.get(k, []) for k in ("links", "nodes", "services")}}
            }, timeout=3)
            if not reply or reply.get("status") != "accept":
                logging.warning("Affected-route notification was not acknowledged")
        except Exception:
            logging.exception("Could not deliver affected routes; resyncing OPS")

    def _start(self, state):
        self.sequence += 1
        snapshot = state["ops_snapshot"]
        if snapshot.get("metrics_run"):
            metrics.start("orchestrator", snapshot["metrics_run"])
        if self.retry_events:
            snapshot = {**snapshot, "metrics_events": {**self.retry_events, **snapshot.get("metrics_events", {})}}
            self.retry_events.clear()
        services = snapshot.get("services", {})
        self.repairs = {sid: links for sid, links in self.repairs.items()
                        if services.get(sid, {}).get("qos_meet") is False
                        and services[sid]["status"] and services[sid]["paths"] == links}
        for sid in snapshot.get("qos_repair_ids", ()):
            if sid in services and services[sid]["qos_meet"] is False:
                self.repairs[sid] = services[sid]["paths"]
        snapshot = {**snapshot, "qos_repair_ids": sorted(self.repairs),
                    "qos_only": state.get("qos_only", False)}
        if self.retry_affected:
            snapshot = {**snapshot, "affected_service_ids": sorted(
                self.retry_affected.union(snapshot.get("affected_service_ids", ())))}
            self.retry_affected.clear()
        metrics.emit("dispatch", seq=self.sequence, events=list(snapshot.get("metrics_events", {})),
                     repairs=snapshot["qos_repair_ids"])
        return asyncio.create_task(self.resctl_client.call({
            "type": "PLAN_PATH",
            "payload": {"opsSnapshot": snapshot, "batch": uuid4().hex,
                        "sequence": self.sequence, "eventReplan": not state["initialization"],
                        "generation": os.getenv("AGENT_GENERATION", "")}
        }, timeout=86400))

    async def _refresh(self):
        self.replan.clear()
        self.refreshing = True
        try:
            reply = await self.ops.dispatch({"ops_message_type": "OPS_SYNC_NET_STATE"})
            if not reply or reply.get("status") != "success":
                raise RuntimeError("OPS synchronization failed")
            return reply["payload"]["snapshot"]
        finally:
            self.refreshing = False

    async def _resolve_timeout(self, result):
        payload = result["payload"]
        logging.warning("Installation unconfirmed for %s; checking before replanning", payload["service_id"])
        self.retry_affected.update(payload.get("affected_service_ids", ()))
        delay = 1
        while not self.is_switching():
            try:
                reply = await self.resctl_client.call({
                    "type": "CHECK_INSTALLATION",
                    "payload": {"generation": os.getenv("AGENT_GENERATION", "")}
                }, timeout=6)
                if reply and reply["status"] == "installation_unconfirmed":
                    for sid in reply["payload"].get("confirmed", ()):
                        if sid not in payload["assigned_services"]:
                            payload["assigned_services"].append(sid)
                if reply and reply["status"] == "resolved":
                    checked = reply["payload"]
                    if checked.get("code") == 0 and checked["service_id"] not in payload["assigned_services"]:
                        payload["assigned_services"].append(checked["service_id"])
                    # The outer scheduler obtains a new OPS snapshot before any further POST.
                    self.replan.set()
                    return {"status": "interrupted", "payload": payload}
                if reply and reply["status"] == "batch_stopped":
                    payload["code"] = reply["payload"].get("code")
                    return {"status": "batch_stopped", "payload": payload}
            except Exception:
                logging.exception("Installation check failed; retrying read only")
            await asyncio.sleep(delay)
            delay = min(5, delay * 2)
        return {"status": "interrupted", "payload": payload}

    async def dispatch(self, state: OrchestrateGraphState):
        if state.get("resctl_message_type") != "PLAN_PATH":
            return
        snapshot = state["ops_snapshot"]
        qos_only = state.get("qos_only", False) and not (
            snapshot.get("affected_service_ids") or snapshot.get("affected_link_list"))
        if qos_only and not snapshot.get("qos_repair_ids"):
            return {"status": "success", "qos_only": True, "payload": {"assigned_services": []}}
        if self.replan.is_set():
            # OPS consumed this snapshot's events already. Carry their identities
            # forward even when a newer event overtakes the dispatch.
            self.retry_affected.update((state.get("ops_snapshot") or {}).get("affected_service_ids", ()))
            self.retry_events.update(snapshot.get("metrics_events", {}))
            for sid in snapshot.get("qos_repair_ids", ()):
                self.repairs[sid] = snapshot["services"][sid]["paths"]
            return {"status": "interrupted", "qos_only": qos_only, "payload": {"assigned_services": []}}
        self.active = True
        plan = self._start({**state, "qos_only": qos_only})
        try:
            while True:
                wake = asyncio.create_task(self.replan.wait())
                try:
                    await asyncio.wait((plan, wake), return_when=asyncio.FIRST_COMPLETED)
                finally:
                    wake.cancel()
                    await asyncio.gather(wake, return_exceptions=True)
                if plan.done():
                    result = await plan
                    if result and result.get("status") == "installation_unconfirmed":
                        result = await self._resolve_timeout(result)
                    if not self.replan.is_set():
                        self.repairs.clear()
                    return {**result, "qos_only": qos_only}
                try:
                    snapshot = await self._refresh()
                except Exception:
                    logging.exception("Retrying OPS sync while valid submissions continue")
                    self.replan.set()
                    await asyncio.sleep(1)
                    continue
                previous = plan
                plan = self._start({"ops_snapshot": snapshot, "initialization": False})
                await asyncio.wait((previous, plan), return_when=asyncio.FIRST_COMPLETED)
                if not previous.done():
                    try:
                        reply = plan.result()
                        if not reply or reply.get("status") == "failed":
                            raise RuntimeError((reply or {}).get("error", "No replacement plan"))
                    except Exception:
                        logging.exception("Replacement failed; keeping previous submissions active")
                        self.retry_affected.update(snapshot.get("affected_service_ids", ()))
                        self.retry_events.update(snapshot.get("metrics_events", {}))
                        plan = previous
                        self.replan.set()
                        await asyncio.sleep(1)
                        continue
                # Only the replacement reaching submission retires the previous batch.
                # Report actual confirmations in the same order as OPS snapshots.
                previous_qos, qos_only = qos_only, False
                try:
                    result = await previous
                    if result["status"] == "installation_unconfirmed":
                        self.retry_affected.update(result["payload"].get("affected_service_ids", ()))
                    if result["status"] in ("success", "interrupted", "installation_unconfirmed"):
                        if not previous_qos:
                            await self.ops.dispatch({"ops_message_type": "OPS_REPORT_CONTEXT",
                                                     "assigned_services": result["payload"]["assigned_services"]})
                    else:
                        logging.warning("Previous batch ended with %s", result["status"])
                except Exception:
                    logging.exception("Could not report previous batch")
        finally:
            self.active = False
            plan.cancel()
            await asyncio.gather(plan, return_exceptions=True)
