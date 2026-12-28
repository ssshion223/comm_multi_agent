"""Single-flight probe for the simulator's shared service-cache refresh."""

import logging
import threading
import time


PROBE_TIMEOUT = 0.3
PROBE_SLOW_MS = 150.0
PROBE_PAIR_GAP = 0.05
READY_PROBE_INTERVAL = 0.5
HEALTHY_CYCLES_TO_READY = 2
REFRESHING_BACKOFFS = (0.5, 1.0, 2.0)


class ServiceCacheRefreshing(RuntimeError):
    """Raised when a detail read is attempted while the cache is refreshing."""


class ServiceCacheGate:
    """Detect shared-cache refresh windows with a debounced one-service probe."""

    def __init__(self, client):
        self._client = client
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._thread = None
        self._candidates = []
        self._index = 0
        self._state = "UNKNOWN"
        self._epoch = 0
        self._healthy = 0
        self._backoff_index = 0

    @property
    def state(self):
        with self._lock:
            return self._state

    @property
    def epoch(self):
        with self._lock:
            return self._epoch

    @property
    def probe_service_id(self):
        with self._lock:
            if not self._candidates:
                return None
            return self._candidates[self._index % len(self._candidates)]

    def start(self, candidates):
        ids = list(dict.fromkeys(
            str(service_id) for service_id in candidates if service_id
        ))
        with self._lock:
            if (
                ids == self._candidates
                and self._thread is not None
                and self._thread.is_alive()
            ):
                return
            self._candidates = ids
            self._index = 0
            self._state = "UNKNOWN"
            self._healthy = 0
            self._backoff_index = 0
            self._ready.clear()
            if self._thread is None or not self._thread.is_alive():
                self._stop.clear()
                self._thread = threading.Thread(
                    target=self._run,
                    name="service_cache_probe",
                    daemon=True,
                )
                self._thread.start()

    def stop(self):
        self._stop.set()
        self._ready.set()
        with self._lock:
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2.0)

    def is_ready(self):
        return self._ready.is_set()

    def wait_ready(self, timeout=None):
        with self._lock:
            configured = bool(self._candidates)
        if not configured:
            return True
        return self._ready.wait(timeout)

    def mark_refresh(self, reason="request_slow"):
        with self._lock:
            was_ready = self._state == "READY" or self._ready.is_set()
            self._state = "REFRESHING"
            self._ready.clear()
            self._healthy = 0
            self._backoff_index = 0
            probe = self._candidates[self._index % len(self._candidates)] \
                if self._candidates else "none"
        if was_ready:
            logging.info(
                "Service cache state=REFRESHING reason=%s probe=%s",
                reason,
                probe,
            )

    def rotate_probe(self, service_id):
        with self._lock:
            if not self._candidates:
                return
            current = self._candidates[self._index % len(self._candidates)]
            if service_id != current or len(self._candidates) == 1:
                return
            self._index = (self._index + 1) % len(self._candidates)
            self._healthy = 0

    def _probe_once(self):
        with self._lock:
            if not self._candidates:
                return "unavailable"
            service_id = self._candidates[self._index % len(self._candidates)]
        started = time.perf_counter()
        try:
            response = self._client.get_json(
                path=f"/services/{service_id}",
                timeout=PROBE_TIMEOUT,
            )
        except Exception:
            return "refresh"
        elapsed_ms = (time.perf_counter() - started) * 1000
        code = response.get("code")
        data = response.get("data") or {}
        if code in (2001, 2002):
            return "refresh"
        if code == 1003 or data.get("status") != "running":
            self.rotate_probe(service_id)
            return "rotate"
        if code != 0:
            return "refresh"
        if elapsed_ms >= PROBE_SLOW_MS:
            return "slow"
        return "fast"

    def _probe_pair(self):
        first = self._probe_once()
        if first != "fast":
            return first
        if self._stop.wait(PROBE_PAIR_GAP):
            return "stop"
        second = self._probe_once()
        return "healthy" if second == "fast" else second

    def _wait_for_next_probe(self):
        with self._lock:
            state = self._state
            backoff_index = self._backoff_index
        if state == "READY":
            self._stop.wait(READY_PROBE_INTERVAL)
        elif state == "UNKNOWN":
            return
        else:
            delay = REFRESHING_BACKOFFS[
                min(backoff_index, len(REFRESHING_BACKOFFS) - 1)
            ]
            self._stop.wait(delay)

    def _run(self):
        while not self._stop.is_set():
            self._wait_for_next_probe()
            if self._stop.is_set():
                return
            result = self._probe_pair()
            if result == "stop":
                return
            if result == "healthy":
                epoch = None
                probe = None
                with self._lock:
                    self._healthy += 1
                    self._backoff_index = 0
                    if self._healthy >= HEALTHY_CYCLES_TO_READY:
                        become_ready = self._state != "READY"
                        self._state = "READY"
                        self._healthy = HEALTHY_CYCLES_TO_READY
                        self._ready.set()
                        if become_ready:
                            self._epoch += 1
                            epoch = self._epoch
                            probe = self._candidates[
                                self._index % len(self._candidates)
                            ]
                if epoch is not None:
                    logging.info(
                        "Service cache state=READY epoch=%d probe=%s",
                        epoch,
                        probe,
                    )
                continue

            if result != "rotate":
                with self._lock:
                    was_ready = self._state == "READY" or self._ready.is_set()
                    self._state = "REFRESHING"
                    self._ready.clear()
                    self._healthy = 0
                    self._backoff_index = min(
                        self._backoff_index + 1,
                        len(REFRESHING_BACKOFFS) - 1,
                    )
                    probe = self._candidates[
                        self._index % len(self._candidates)
                    ] if self._candidates else "none"
                if was_ready:
                    logging.info(
                        "Service cache state=REFRESHING reason=%s probe=%s",
                        result,
                        probe,
                    )
