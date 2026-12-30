import json
import logging
import queue
import threading
from http_utility import SimClient
from http_utility.sim_client import (
    SERVICE_DETAIL_TIMEOUT,
    SERVICE_REFRESH_TIMEOUT,
)
from pathlib import Path
from threading import Thread
from requests.exceptions import HTTPError
# from ..data_class import Event, QoS, Service


EVENT_POLL_INTERVAL = 0.2
EVENT_RETRY_INTERVAL = 0.5
EVENT_FAILURE_LIMIT = 3


class NetworkSensor:
    def __init__(self, client: SimClient | None = None):
        self.client = client or SimClient()
        self._owns_client = client is None
        self.ws = Path(__file__).resolve().parent.parent.parent
        self._thread: Thread | None = None
        self._stop = threading.Event()
        self._cursor = 0
        self.missing_service_ids: set[str] = set()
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
            topo_res = self.client.get_json(
                path=topo_path,
                timeout=SERVICE_REFRESH_TIMEOUT,
            )
            if int(topo_res["code"]) != 0:
                raise RuntimeError(
                    f"topology acquisition failed: "
                    f"code={topo_res['code']}, msg={topo_res.get('msg')}"
                )
            link_res = self.client.get_json(
                path=links_path,
                timeout=SERVICE_REFRESH_TIMEOUT,
            )
            service_res = self.client.get_json(
                path=services_path,
                timeout=SERVICE_REFRESH_TIMEOUT,
            )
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
            service_details: dict[str, dict] = {}
            if service_ids:
                services = service_res["data"]["services"]
                running_tests = [
                    service["serviceId"] for service in services
                    if service["serviceId"].startswith("TSV")
                    and service.get("status") == "running"
                ]
                all_tests = [
                    service["serviceId"] for service in services
                    if service["serviceId"].startswith("TSV")
                ]
                running_services = [
                    service["serviceId"] for service in services
                    if service.get("status") == "running"
                ]
                probe_ids = (
                    running_tests + running_services + all_tests + service_ids
                )
                # Resctl starts the single probe when its first routing
                # batch begins. Initial Ops reads happen before that probe.
                self.client.seed_service_probe(probe_ids)

                fetched, _errors = self.client.get_service_details_many_partial(
                    service_ids,
                    timeout=SERVICE_DETAIL_TIMEOUT,
                    wait_timeout=SERVICE_REFRESH_TIMEOUT,
                )
                for sid, response in fetched.items():
                    if response.get("code") == 0:
                        service_details[sid] = response

            # Initial service reads are deliberately outside the runtime
            # probe window. Start bootstrap confirmation only after all
            # initial details have been acquired.
            self.client.finish_service_initialization()

            self.missing_service_ids = set(service_ids) - set(service_details)
            if self.missing_service_ids:
                logging.warning(
                    "Initial service details incomplete: missing=%d sample=%s",
                    len(self.missing_service_ids),
                    sorted(self.missing_service_ids)[:10],
                )
            with open(f"{self.ws}/json/services.json", "w", encoding="utf-8") as f:
                json.dump(service_details, f, ensure_ascii=False, indent=4)
            return True
        except Exception as error:
            raise RuntimeError(
                f"initial acquisition failed: {error}"
            ) from error

    def start_event_poll(self):
        attach = getattr(self.client, "attach_event_stream", None)
        if attach is not None:
            attach()
        self._stop.clear()
        self._thread = Thread(
            target=self.__run_event_loop,
            name="topo_net_sensor",
            daemon=True
        )
        self._thread.start()

    def stop(self):
        self._stop.set()
        detach = getattr(self.client, "detach_event_stream", None)
        if detach is not None:
            detach()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2.0)
        if self._owns_client:
            self.client.close()

    def __run_event_loop(self):
        consecutive_stops = 0
        consecutive_failures = 0
        while not self._stop.is_set():
            try:
                try:
                    reply = self.client.get_json(
                        path="/events",
                        params={"sinceTsUs": self._cursor, "limit": 1000},
                        timeout=SERVICE_DETAIL_TIMEOUT,
                    )
                except HTTPError as error:
                    if error.response is None:
                        raise
                    reply = error.response.json()
                if reply["code"] != 0:
                    if reply["code"] == 2001:
                        consecutive_stops += 1
                        consecutive_failures += 1
                        if (
                                consecutive_stops >= EVENT_FAILURE_LIMIT
                                and self._signal_simulation_ended(
                                    "simulation returned 2001"
                                )
                        ):
                            return
                    else:
                        consecutive_stops = 0
                        consecutive_failures = 0
                    self._stop.wait(EVENT_POLL_INTERVAL)
                    continue
                consecutive_stops = 0
                consecutive_failures = 0
                response = reply["data"]
                events = response["events"]
                if events:
                    note_events = getattr(self.client, "note_events", None)
                    if note_events is not None:
                        note_events(events)
                    self.event_queue.put(events)
                    needs_orchestrator = any(
                        not (
                            event["type"] == "service_state_changed"
                            and event["payload"]["pathChanged"] is True
                        )
                        for event in events
                    )
                    self._notifier(needs_orchestrator)
                self._cursor = int(response["nextSinceTsUs"])
            except Exception as error:
                consecutive_stops = 0
                consecutive_failures += 1
                if (
                        consecutive_failures >= EVENT_FAILURE_LIMIT
                        and self._signal_simulation_ended(
                            f"event polling failed: {type(error).__name__}"
                        )
                ):
                    return
                self._stop.wait(EVENT_RETRY_INTERVAL)
                continue
            self._stop.wait(EVENT_POLL_INTERVAL)

    def _signal_simulation_ended(self, reason):
        callback = self.on_simulation_ended
        if callback is None:
            return False
        logging.warning(
            "Simulator connection unavailable (%s); requesting generation reset",
            reason,
        )
        callback()
        return True

    def drain_events(self) -> list[dict]:
        events: list[dict] = []
        while True:
            try:
                batch = self.event_queue.get_nowait()
            except queue.Empty:
                return events
            events.extend(batch)
