import requests
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from requests.exceptions import RequestException, Timeout
from config.configuration import (
    sim_base_url,
    sim_token,
    sim_agent_id
)
from .service_cache_gate import ServiceCacheGate, ServiceCacheRefreshing
from .service_operation_scheduler import ServiceOperationScheduler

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
            use_operation_scheduler: bool = False,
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
        self._operation_scheduler = (
            ServiceOperationScheduler(self)
            if use_operation_scheduler
            else None
        )
        self._service_cache_gate = (
            None
            if self._operation_scheduler is not None
            else ServiceCacheGate(self)
        )

    def stop_service_operations(self):
        if self._operation_scheduler is not None:
            self._operation_scheduler.stop()
        elif self._service_cache_gate is not None:
            self._service_cache_gate.stop()

    def close(self):
        self.stop_service_operations()
        self._executor.shutdown(wait=True, cancel_futures=False)
        with self._sessions_lock:
            sessions = self._sessions
            self._sessions = []
        for session in sessions:
            session.close()

    @property
    def uses_operation_scheduler(self):
        return self._operation_scheduler is not None

    def get_json(
            self,
            path: str,
            params: dict | None = None,
            *,
            timeout: float | None = None,
            _service_gate: bool = True,
    ):
        if (
                self._operation_scheduler is not None
                and _service_gate
                and _is_service_query_path(path)
        ):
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
        if self._operation_scheduler is not None:
            self._operation_scheduler.start(service_ids)
        else:
            self._service_cache_gate.start(service_ids)

    def seed_service_probe(self, service_ids):
        if self._operation_scheduler is not None:
            self._operation_scheduler.seed_candidates(service_ids)
        else:
            self._service_cache_gate.start(service_ids)

    def finish_service_initialization(self):
        if self._operation_scheduler is not None:
            self._operation_scheduler.finish_initialization()

    def wait_service_cache_ready(self, timeout=None):
        if self._operation_scheduler is not None:
            return self._operation_scheduler.wait_post_window(timeout)
        return self._service_cache_gate.wait_ready(timeout)

    def post_operation(self, should_stop=lambda: False,
                       should_interrupt=lambda: False):
        if self._operation_scheduler is None:
            raise RuntimeError(
                "post_operation is only available in single-process mode"
            )
        return self._operation_scheduler.post_operation(
            should_stop=should_stop,
            should_interrupt=should_interrupt,
        )

    def get_service_detail(
            self,
            service_id: str,
            *,
            timeout: float | None = None,
            wait: bool = False,
            wait_timeout: float | None = 0,
    ):
        if self._operation_scheduler is not None:
            with self._operation_scheduler.service_read_batch():
                return self._get_service_detail_unlocked(
                    service_id,
                    timeout=timeout,
                )

        gate = self._service_cache_gate
        ready = gate.wait_ready(wait_timeout) if wait else gate.wait_ready(0)
        if not ready:
            raise ServiceCacheRefreshing(
                f"service cache refreshing before /services/{service_id}"
            )
        try:
            response = self.get_json(
                path=f"/services/{service_id}",
                timeout=self._timeout if timeout is None else timeout,
            )
        except (Timeout, RequestException) as error:
            gate.mark_refresh(type(error).__name__)
            raise
        if response.get("code") in (2001, 2002):
            gate.mark_refresh(f"code_{response.get('code')}")
        elif response.get("code") == 0:
            data = response.get("data") or {}
            if data.get("status") != "running":
                gate.rotate_probe(service_id)
        return response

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
                self._operation_scheduler is not None
                and response.get("code") == 0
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
        if self._operation_scheduler is not None:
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

        gate = self._service_cache_gate
        if not gate.wait_ready(wait_timeout):
            error = ServiceCacheRefreshing("service cache did not become ready")
            return {}, {sid: error for sid in service_ids}
        futures = {
            self._executor.submit(
                self.get_service_detail,
                _id,
                timeout=timeout,
                wait=False,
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
        if errors or any(
                response.get("code") in (2001, 2002)
                for response in results.values()
        ):
            gate.mark_refresh("detail_batch_refresh")
        return results, errors
    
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
