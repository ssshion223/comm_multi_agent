import requests
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from config.configuration import (
    sim_base_url,
    sim_token,
    sim_agent_id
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
            max_queries_persec: float = 100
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
    def close(self):
        self._executor.shutdown(wait=True, cancel_futures=False)
        with self._sessions_lock:
            sessions = self._sessions
            self._sessions = []
        for session in sessions:
            session.close()

    def get_json(self,
                 path: str,
                 params: dict | None = None,
                 *, timeout: float | None = None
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
