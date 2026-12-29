import json
import time
import queue
from http_utility import SimClient
from pathlib import Path
from threading import Thread, Lock
from requests.exceptions import HTTPError
# from ..data_class import Event, QoS, Service
class NetworkSensor:
    def __init__(self):
        self.client = SimClient()
        self.ws = Path(__file__).resolve().parent.parent.parent
        self._thread: Thread | None = None
        self._cursor = 0
        self._batch_lock = Lock()
        self.initial_us = self._watermark = 0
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
            link_res = self.client.get_json(path=links_path)
            service_res = self.client.get_json(path=services_path)
            if any(
                int(response["code"]) != 0
                for response in (topo_res, link_res, service_res)
            ):
                return False
            self._cursor = int(topo_res["tsUs"])
            with open(f"{self.ws}/json/topology.json", "w", encoding="utf-8") as f:
                json.dump(topo_res["data"], f, ensure_ascii=False, indent=4)
            with open(f"{self.ws}/json/links.json", "w", encoding="utf-8") as f:
                json.dump(link_res["data"], f, ensure_ascii=False, indent=4)
            # with open(f"{self.ws}/json/services_rough.json", "w", encoding="utf-8") as f:
            #     json.dump(service_res["data"], f, ensure_ascii=False, indent=4)
            service_ids: list[str] = [service["serviceId"] for service in service_res["data"]["services"]]
            service_details = self.client.get_json_many(path="/services", ids=service_ids)
            # Only count time after the initial composite snapshot is available.
            with self._batch_lock:
                self.event_queue = queue.Queue()
                self.initial_us = self._watermark = max(
                    int(r.get("tsUs") or 0) for r in
                    (topo_res, link_res, service_res, *service_details.values()))
            with open(f"{self.ws}/json/services.json", "w", encoding="utf-8") as f:
                json.dump(service_details, f, ensure_ascii=False, indent=4)
            return True
        except Exception as error:
            raise RuntimeError(
                f"initial acquisition failed: {error}"
            ) from error

    def start_event_poll(self):
        self._thread = Thread(
            target=self.__run_event_loop,
            name="topo_net_sensor",
            daemon=True
        )
        self._thread.start()

    def __run_event_loop(self):
        consecutive_stops = 0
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
                    time.sleep(0.2)
                    continue
                response = reply["data"]
                events = response["events"]
                self._publish(events, reply.get("tsUs"))
                if events:
                    needs_orchestrator = any(
                        not (
                            event["type"] == "service_state_changed"
                            and event["payload"]["pathChanged"] is True
                        )
                        for event in events
                    )
                    self._notifier(needs_orchestrator)
                self._cursor = int(response["nextSinceTsUs"])
            except Exception:
                consecutive_stops = 0
            time.sleep(0.2)

    def _publish(self, events, server_us):
        # A full page can leave earlier events on the server. Do not advance
        # beyond the last delivered event until the backlog has been drained.
        stamp = max((int(e.get("tsUs") or 0) for e in events), default=0)
        if len(events) < 1000:
            stamp = max(stamp, int(server_us or 0))
        with self._batch_lock:
            if events:
                self.event_queue.put(events)
            self._watermark = max(self._watermark, stamp)

    def drain_timed_events(self):
        events = []
        with self._batch_lock:
            while True:
                try:
                    events.extend(self.event_queue.get_nowait())
                except queue.Empty:
                    return events, self._watermark

    def drain_events(self) -> list[dict]:
        return self.drain_timed_events()[0]
