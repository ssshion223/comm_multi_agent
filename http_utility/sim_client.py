import requests
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from config.configuration import (
    sim_base_url,
    sim_token,
    sim_agent_id
)


class SimClient:
    def __init__(
            self,
            base_url: str = sim_base_url,
            token: str = sim_token,
            agent_id: str = sim_agent_id,
            timeout: float | None = None,
            max_workers: int | None = None,
            max_queries_persec: float | None = None
            ):
        self._base_url = base_url.rstrip("/")
        self._timeout = timeout if timeout is not None else float(os.getenv("SIM_TIMEOUT_SECONDS", "30"))
        max_workers = max_workers if max_workers is not None else int(os.getenv("SIM_MAX_WORKERS", "4"))
        max_queries_persec = max_queries_persec if max_queries_persec is not None else float(os.getenv("SIM_MAX_QUERIES_PER_SECOND", "10"))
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
                 params: dict | None = None
                 ):
        self._wait_query_slot()
        url = self._base_url + "/" + path.lstrip("/")
        session = self._get_session()
        response = session.get(
            url=url,
            params=params,
            timeout=self._timeout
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

    def get_json_many(self, path: str, ids: list[str]) -> dict[str, dict]:
        futures = {
            _id: self._executor.submit(
                self.get_json,
                f"{path.lstrip('/')}/{_id}"
            )
            for _id in dict.fromkeys(ids)
        }
        results: dict[str, dict] = {}
        for _id, future in futures.items():
            results[_id] = future.result()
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
