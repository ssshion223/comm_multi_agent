import logging
from .impact import path_echo
import time
import queue
from http_utility import SimClient
from threading import Thread
from requests.exceptions import HTTPError


def classify_events(events, known):
    """Return (wake orchestrator, invalidations) without preempting on self echoes."""
    wake, changes = False, set()
    for event in events:
        if path_echo(event, known):
            continue
        wake = True
        payload = event["payload"]
        if (payload.get("event") == "link_down" or payload.get("state") == "offline"
                or event["type"] == "service_state_changed"):
            # A full yield supersedes any individual stale-link markers.
            return True, {"*"}
        if payload.get("event") == "link_up" or payload.get("state") == "online":
            changes.add("@recovery")
        if payload.get("event") == "param_change":
            changes.add(payload["linkId"])
    return wake, changes


class NetworkSensor:
    def __init__(self):
        self.client = SimClient()
        self.initial_data = None
        self.started_at = None
        self._thread: Thread | None = None
        self._cursor = 0
        self.known = lambda: ()
        self._recent = {}
        self._last_state = {}
        self._last_check = time.monotonic()
        self.event_queue = queue.Queue()
        self._notifier = None
        self.on_simulation_ended = None

    def bind_notifier(self, notifier):
        self._notifier = notifier

    def initial_acquire(self) -> bool:
        topo_path = "/topology"
        links_path = "/links"
        services_path = "/services"
        try:
            topo_res = self.client.get_json(path=topo_path)
            if int(topo_res["code"]) != 0:
                raise RuntimeError(
                    f"topology acquisition failed: "
                    f"code={topo_res['code']}, msg={topo_res.get('msg')}"
                )
            # Use only timestamps exposed by the public simulator API. Anchor
            # the fallback before the expensive per-service acquisition.
            if self.started_at is None:
                self.started_at = time.monotonic()
            link_res = self.client.get_json(path=links_path)
            service_res = self.client.get_json(path=services_path)
            if any(
                int(response["code"]) != 0
                for response in (topo_res, link_res, service_res)
            ):
                raise RuntimeError("Links or services unavailable")
            for reply in (topo_res, link_res, service_res):
                t0 = reply["data"].get("t0TsUs") or reply.get("t0TsUs")
                stamp = reply.get("tsUs")
                if t0 and stamp and 0 < int(t0) <= int(stamp):
                    self.started_at = time.monotonic() - (int(stamp) - int(t0)) / 1e6
                    logging.info("Startup clock source=simulator")
                    break
            else:
                logging.info("Startup clock source=first_ready_topology")
            self._cursor = int(topo_res["tsUs"])
            service_ids: list[str] = [service["serviceId"] for service in service_res["data"]["services"]]
            service_details = self.client.get_json_many(path="/services", ids=service_ids)
            self._last_state = {
                ("node", n["nodeId"]): (n["status"], n.get("position"))
                for n in topo_res["data"]["nodes"]
            }
            for link in link_res["data"]["links"]:
                self._last_state["link", link["linkId"]] = link["status"]
                self._last_state["params", link["linkId"]] = dict(link["params"])
            for sid, entry in service_details.items():
                self._last_state["service", sid] = (entry.get("data") or {}).get("status")
            self.initial_data = (topo_res["data"], link_res["data"], service_details)
            logging.info("OPS_READY services=%d links=%d", len(service_ids), len(link_res["data"]["links"]))
            return True
        except Exception as error:
            raise RuntimeError(
                f"initial acquisition failed: {error}"
            ) from error

    def changed(self, item):
        # Compare to the previous *observed* value, not to the live model
        # being updated on another thread. A -> B -> A must survive a burst.
        p, t = item.get("payload") or {}, item["type"]
        if t == "node_state_changed":
            k = ("node", p["nodeId"])
            old = self._last_state.get(k, (None, None))
            value = (p.get("state", old[0]), p.get("position", old[1]))
        elif t == "link_state_changed":
            lid = p["linkId"]
            if p["event"] == "param_change":
                k = ("params", lid)
                value = {**self._last_state.get(k, {}), **p["params"]}
                p["params"] = value
            elif p["event"] in ("link_up", "link_down"):
                k, value = ("link", lid), p["event"][5:]
            else:
                return False
        elif t == "service_state_changed":
            k, value = ("service", p["serviceId"]), p["status"]
            if p.get("pathChanged"):
                self._last_state[k] = value
                return True
        else:
            return False
        changed = self._last_state.get(k) != value
        self._last_state[k] = value
        return changed

    def reconcile(self):
        # Same reader as /events. Run only after draining the current page.
        # Rebuild missing deltas from live GETs, never from scenario files.
        changes = []
        for path, key in (("/services", "services"), ("/links", "links"), ("/topology", "nodes")):
            try:
                reply = self.client.get_json(path=path, timeout=2)
                if reply.get("code") != 0:
                    continue
                for item in reply["data"][key]:
                    if key == "services":
                        if "status" not in item:
                            continue
                        payload = dict(serviceId=item["serviceId"], status=item["status"], pathChanged=False)
                        changes.append(dict(type="service_state_changed", payload=payload))
                    elif key == "links":
                        lid = item["linkId"]
                        if item.get("status") in ("up", "down"):
                            changes.append(dict(type="link_state_changed",
                                                payload=dict(event="link_"+item["status"], linkId=lid)))
                        if item.get("params"):
                            changes.append(dict(type="link_state_changed", payload=dict(
                                linkId=lid, event="param_change", params=item["params"])))
                    elif item.get("status") in ("online", "offline"):
                        changes.append(dict(type="node_state_changed",
                                            payload=dict(nodeId=item["nodeId"], state=item["status"])))
            except Exception:
                logging.warning("Periodic reconciliation failed for %s", path, exc_info=True)
        return [e for e in changes if self.changed(e)]

    def start_event_poll(self):
        self._thread = Thread(
            target=self.__run_event_loop,
            name="topo_net_sensor",
            daemon=True
        )
        self._thread.start()

    def __run_event_loop(self):
        consecutive_stops = polls = 0
        while True:
            try:
                try:
                    reply = self.client.get_json(
                        path="/events",
                        params={"sinceTsUs": self._cursor, "limit": 1000}
                    )
                except HTTPError as error:
                    if error.response is None:
                        raise
                    reply = error.response.json()
                consecutive_stops = consecutive_stops + 1 if reply["code"] == 2001 else 0
                if consecutive_stops >= 3 and self.on_simulation_ended is not None:
                    self.on_simulation_ended()
                    return
                if reply["code"] != 0:
                    if polls % 100 == 0:
                        logging.warning("Simulator unavailable; polling will retry")
                    polls += 1
                    if consecutive_stops in (1, 10):
                        logging.warning("GET /events code=%s", reply["code"])
                    time.sleep(0.2)
                    continue
                response = reply["data"]
                events = []
                for item in response["events"]:
                    key = (item.get("eventId"), item.get("tsUs"))
                    if all(key) and key in self._recent:
                        continue
                    if all(key):
                        self._recent[key] = None
                        if len(self._recent) > 4096:
                            self._recent.pop(next(iter(self._recent)))
                    if self.changed(item):
                        events.append(item)
                if not response["events"] and time.monotonic() - self._last_check >= 45:
                    self._last_check = time.monotonic()
                    recovered = self.reconcile()
                    if recovered:
                        logging.info("Reconciled %d missed changes", len(recovered))
                        events.extend(recovered)
                polls += 1
                if polls == 1 or polls % 100 == 0:
                    logging.info("EVENT_POLL count=%d raw=%d changed=%d", polls, len(response["events"]), len(events))
                if events:
                    self.event_queue.put(events)
                    self._notifier(*classify_events(events, self.known()))
                self._cursor = int(response["nextSinceTsUs"])
            except Exception:
                logging.warning("Event poll failed", exc_info=True)
                consecutive_stops = 0
            time.sleep(0.2)
    def drain_events(self) -> list[dict]:
        events: list[dict] = []
        while True:
            try:
                batch = self.event_queue.get_nowait()
            except queue.Empty:
                return events
            events.extend(batch)
