import requests
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from config.configuration import (
    sim_base_url,
    sim_token,
    sim_agent_id
)
from .service_operation_scheduler import (
    ServiceCacheRefreshing,
    ServiceOperationScheduler,
)

SERVICE_DETAIL_TIMEOUT = 1.0
SERVICE_BACKGROUND_RETRY_TIMEOUT = 2.0
SERVICE_REFRESH_TIMEOUT = 20.0


class SimClient:
    def __init__(
            self,
            base_url: str = sim_base_url,
            token: str = sim_token,
            agent_id: str = sim_agent_id,
            timeout: float = 30,
            max_workers: int = 8,
            max_queries_persec: float = 100,
            ):
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout
        self._headers = {
            "X-Open-Token": token,
            "X-Agent-Id": agent_id
        }
        self._local = threading.local()
        self._sessions: list[requests.Session] = []
        self._sessions_lock = threading.Lock()
        self._query_interval = 1.0 / max_queries_persec
        self._query_lock = threading.Lock()
        self._next_query_at = 0.0
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="sim_read"
        )
        self._operation_scheduler = ServiceOperationScheduler(self)
        self._path_change_condition = threading.Condition()
        self._path_change_events: dict[str, list[dict]] = {}
        self._event_stream_attached = False

    def stop_service_operations(self):
        self._operation_scheduler.stop()

    def close(self):
        self.stop_service_operations()
        self._executor.shutdown(wait=True, cancel_futures=False)
        with self._sessions_lock:
            sessions = self._sessions
            self._sessions = []
        for session in sessions:
            session.close()

    def get_json(
            self,
            path: str,
            params: dict | None = None,
            *,
            timeout: float | None = None,
            _service_gate: bool = True,
    ):
        if _service_gate and _is_service_query_path(path):
            started = time.monotonic()
            with self._operation_scheduler.service_read_batch():
                response = self._get_json_unlocked(
                    path,
                    params,
                    timeout=timeout,
                )
                if (
                        _is_services_list_path(path)
                        and isinstance(response, dict)
                        and response.get("code") == 0
                ):
                    self._operation_scheduler.note_service_read(
                        time.monotonic() - started
                    )
            return response
        return self._get_json_unlocked(path, params, timeout=timeout)

    def _get_json_unlocked(
            self,
            path: str,
            params: dict | None = None,
            *,
            timeout: float | None = None,
    ):
        self._wait_query_slot()
        url = self._base_url + "/" + path.lstrip("/")
        session = self._get_session()
        response = session.get(
            url=url,
            params=params,
            timeout=self._timeout if timeout is None else timeout
        )
        response.raise_for_status()
        return response.json()
    
    def post_json(self,
                  path: str,
                  body: dict
                  ):
        url = self._base_url + "/" + path.lstrip("/")
        session = self._get_session()
        response = session.post(
            url=url,
            json=body,
            timeout=self._timeout
        )
        response.raise_for_status()
        return response.json()

    def get_json_many_partial(
            self,
            path: str,
            ids: list[str],
            *,
            timeout: float | None = None,
    ) -> tuple[dict[str, dict], dict[str, Exception]]:
        """Fetch details concurrently and return successful results plus failures."""
        futures = {
            self._executor.submit(
                self.get_json,
                f"{path.lstrip('/')}/{_id}",
                timeout=timeout,
            ): _id
            for _id in dict.fromkeys(ids)
        }
        results: dict[str, dict] = {}
        errors: dict[str, Exception] = {}
        for future in as_completed(futures):
            _id = futures[future]
            try:
                results[_id] = future.result()
            except Exception as error:
                errors[_id] = error
        return results, errors

    def get_json_many(
            self,
            path: str,
            ids: list[str],
            *,
            timeout: float | None = None,
    ) -> dict[str, dict]:
        results, errors = self.get_json_many_partial(
            path,
            ids,
            timeout=timeout,
        )
        if errors:
            raise next(iter(errors.values()))
        return results

    def start_service_probe(self, service_ids):
        self._operation_scheduler.start(service_ids)

    def seed_service_probe(self, service_ids):
        self._operation_scheduler.seed_candidates(service_ids)

    def finish_service_initialization(self):
        self._operation_scheduler.finish_initialization()

    def attach_event_stream(self):
        with self._path_change_condition:
            self._event_stream_attached = True
            self._path_change_condition.notify_all()

    def detach_event_stream(self):
        with self._path_change_condition:
            self._event_stream_attached = False
            self._path_change_condition.notify_all()

    @property
    def event_stream_attached(self):
        with self._path_change_condition:
            return self._event_stream_attached

    def note_events(self, events):
        """Record path-change events received by the shared Ops event reader."""
        path_changes = [
            event for event in events
            if event.get("type") == "service_state_changed"
            and (event.get("payload") or {}).get("pathChanged") is True
        ]
        if not path_changes:
            return
        with self._path_change_condition:
            for event in path_changes:
                payload = event.get("payload") or {}
                service_id = payload.get("serviceId")
                ts_us = int(event.get("tsUs") or 0)
                if not service_id or ts_us <= 0:
                    continue
                history = self._path_change_events.setdefault(service_id, [])
                if history and history[-1].get("tsUs") == ts_us:
                    continue
                history.append(event)
                del history[:-128]
            self._path_change_condition.notify_all()

    def wait_path_changed(self, service_id: str, after_ts_us: int,
                          timeout: float):
        """Wait for the next pathChanged event for a service after a timestamp."""
        deadline = time.monotonic() + max(0.0, timeout)
        with self._path_change_condition:
            while True:
                for event in self._path_change_events.get(service_id, ()):
                    if int(event.get("tsUs") or 0) > after_ts_us:
                        return event
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                self._path_change_condition.wait(min(remaining, 0.25))

    def post_operation(self, should_stop=lambda: False,
                       should_interrupt=lambda: False):
        return self._operation_scheduler.post_operation(
            should_stop=should_stop,
            should_interrupt=should_interrupt,
        )

    def get_service_detail(
            self,
            service_id: str,
            *,
            timeout: float | None = None,
    ):
        with self._operation_scheduler.service_read_batch():
            return self._get_service_detail_unlocked(
                service_id,
                timeout=timeout,
            )

    def _get_service_detail_unlocked(
            self,
            service_id: str,
            *,
            timeout: float | None = None,
    ):
        response = self.get_json(
            path=f"/services/{service_id}",
            timeout=self._timeout if timeout is None else timeout,
            _service_gate=False,
        )
        if (
                response.get("code") == 0
                and (response.get("data") or {}).get("status") != "running"
        ):
            self._operation_scheduler.rotate_probe(service_id)
        return response

    def get_service_details_many_partial(
            self,
            service_ids: list[str],
            *,
            timeout: float | None = None,
            wait_timeout: float | None = SERVICE_REFRESH_TIMEOUT,
    ) -> tuple[dict[str, dict], dict[str, Exception]]:
        unique_ids = list(dict.fromkeys(service_ids))
        try:
            with self._operation_scheduler.service_read_batch(
                    timeout=wait_timeout,
            ):
                futures = {
                    self._executor.submit(
                        self._get_service_detail_unlocked,
                        _id,
                        timeout=timeout,
                    ): _id
                    for _id in unique_ids
                }
                results: dict[str, dict] = {}
                errors: dict[str, Exception] = {}
                for future in as_completed(futures):
                    _id = futures[future]
                    try:
                        results[_id] = future.result()
                    except Exception as error:
                        errors[_id] = error
                return results, errors
        except ServiceCacheRefreshing as error:
            return {}, {sid: error for sid in unique_ids}
    
    def _get_session(self) -> requests.Session:
        session = getattr(self._local, "session", None)
        if session is None:
            session = requests.Session()
            session.headers.update(self._headers)
            self._local.session = session
            with self._sessions_lock:
                self._sessions.append(session)
        return session

    def _wait_query_slot(self):
        with self._query_lock:
            now = time.monotonic()
            delay = max(0.0, self._next_query_at - now)
            self._next_query_at = max(now, self._next_query_at) + self._query_interval
        if delay:
            time.sleep(delay)


def _is_service_query_path(path: str) -> bool:
    clean = path.split("?", 1)[0].split("#", 1)[0].strip("/")
    parts = clean.split("/")
    return parts == ["services"] or (
        len(parts) == 2 and parts[0] == "services"
    )


def _is_services_list_path(path: str) -> bool:
    clean = path.split("?", 1)[0].split("#", 1)[0].strip("/")
    return clean == "services"
