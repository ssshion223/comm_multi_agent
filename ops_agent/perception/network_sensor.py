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
                if getattr(
                        self.client,
                        "uses_operation_scheduler",
                        False,
                ):
                    # Resctl starts the single probe when its first routing
                    # batch begins. Initial Ops reads happen before that probe.
                    self.client.seed_service_probe(probe_ids)
                else:
                    self.client.start_service_probe(probe_ids)
                    if not self.client.wait_service_cache_ready(
                            SERVICE_REFRESH_TIMEOUT,
                    ):
                        raise RuntimeError(
                            "service cache probe did not become ready"
                        )

                fetched, _errors = self.client.get_service_details_many_partial(
                    service_ids,
                    timeout=SERVICE_DETAIL_TIMEOUT,
                    wait_timeout=SERVICE_REFRESH_TIMEOUT,
                )
                for sid, response in fetched.items():
                    if response.get("code") == 0:
                        service_details[sid] = response

            if getattr(
                    self.client,
                    "uses_operation_scheduler",
                    False,
            ):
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
        self._stop.clear()
        self._thread = Thread(
            target=self.__run_event_loop,
            name="topo_net_sensor",
            daemon=True
        )
        self._thread.start()

    def stop(self):
        self._stop.set()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2.0)
        if self._owns_client:
            self.client.close()

    def __run_event_loop(self):
        consecutive_stops = 0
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
                consecutive_stops = consecutive_stops + 1 if reply["code"] == 2001 else 0
                if consecutive_stops >= 3 and self.on_simulation_ended is not None:
                    self.on_simulation_ended()
                    return
                if reply["code"] != 0:
                    self._stop.wait(0.2)
                    continue
                response = reply["data"]
                events = response["events"]
                if events:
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
            except Exception:
                consecutive_stops = 0
            self._stop.wait(0.2)
    def drain_events(self) -> list[dict]:
        events: list[dict] = []
        while True:
            try:
                batch = self.event_queue.get_nowait()
            except queue.Empty:
                return events
            events.extend(batch)
