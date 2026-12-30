import requests
from .config import metrics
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
            timeout: float = 30,
            max_workers: int = 24,
            max_queries_persec: float = 80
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
        started = time.monotonic()
        response = result = error = None
        try:
            response = session.get(
                url=url,
                params=params,
                timeout=self._timeout if timeout is None else timeout
            )
            response.raise_for_status()
            result = response.json()
            return result
        except Exception as exc:
            error = type(exc).__name__
            raise
        finally:
            self._record_http("GET", path, started, response, result, error)
    
    def post_json(self,
                  path: str,
                  body: dict
                  ):
        url = self._base_url + "/" + path.lstrip("/")
        session = self._get_session()
        started = time.monotonic()
        response = result = error = None
        try:
            response = session.post(
                url=url,
                json=body,
                timeout=self._timeout
            )
            response.raise_for_status()
            result = response.json()
            return result
        except Exception as exc:
            error = type(exc).__name__
            raise
        finally:
            self._record_http("POST", path, started, response, result, error, body)

    @staticmethod
    def _record_http(method, path, started, response, result, error, body=None):
        try:
            if method == "GET" and path == "/topology" and not metrics.run_id:
                metrics.start("ops")
            if result is None and response is not None and error:
                try:
                    result = response.json()
                except ValueError:
                    pass
            code = result.get("code") if isinstance(result, dict) else None
            parts = path.split("?")[0].strip("/").split("/")
            sid = parts[1] if len(parts) > 1 and parts[0] == "services" else None
            if sid:
                parts[1] = "{id}"
            metrics.emit("http", method=method, endpoint="/" + "/".join(parts), sid=sid,
                         purpose=metrics.purpose() or ("submit" if method == "POST" else "read"),
                         request=(body or {}).get("requestId"),
                         http=getattr(response, "status_code", None), code=code, error=error,
                         ms=round((time.monotonic()-started)*1000, 3))
        except Exception:
            # Diagnostics must never change the HTTP result.
            return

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
