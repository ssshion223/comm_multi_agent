import json
import time
import queue
import logging
from http_utility import SimClient
from pathlib import Path
from threading import Thread
# from ..data_class import Event, QoS, Service
class NetworkSensor:
    def __init__(self):
        self.client = SimClient()
        self.ws = Path(__file__).resolve().parent.parent.parent
        self._thread: Thread | None = None
        self._cursor = 0
        self.event_queue = queue.Queue()

    def initial_acquire(self) -> bool:
        topo_path = "/topology"
        links_path = "/links"
        services_path = "/services"
        try:
            topo_res = self.client.get_json(path=topo_path)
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
            # Retry failed responses only; missing QoS fields use per-type means downstream.
            for attempt in range(2):
                incomplete = [sid for sid, value in service_details.items()
                              if value.get("code") != 0]
                if not incomplete:
                    break
                logging.warning("Retrying incomplete service details: %s", incomplete)
                time.sleep(1)
                service_details.update(self.client.get_json_many(path="/services", ids=incomplete))
            invalid = [sid for sid, value in service_details.items() if value.get("code") != 0]
            if invalid:
                raise RuntimeError(f"Invalid service responses after retry: {invalid}")
            with open(f"{self.ws}/json/services.json", "w", encoding="utf-8") as f:
                json.dump(service_details, f, ensure_ascii=False, indent=4)
            return True
        except Exception:
            logging.exception("Initial remote acquisition failed")
            raise RuntimeError("initial acquisition failed")

    def start_event_poll(self):
        self._thread = Thread(
            target=self.__run_event_loop,
            name="topo_net_sensor",
            daemon=True
        )
        self._thread.start()

    def __run_event_loop(self):
        while True:
            try:
                response = self.client.get_json(
                    path="/events",
                    params={"sinceTsUs": self._cursor, "limit": 1000}
                )["data"]
                events = response["events"]
                if events:
                    self.event_queue.put(events)
                self._cursor = int(response["nextSinceTsUs"])
            except:
                pass
            time.sleep(0.2)
    def drain_events(self) -> list[dict]:
        events: list[dict] = []
        while True:
            try:
                batch = self.event_queue.get_nowait()
            except queue.Empty:
                return events
            events.extend(batch)
