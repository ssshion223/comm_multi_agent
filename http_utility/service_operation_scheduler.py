"""Coordinate service reads, cache probes, and path submissions in one process."""

from contextlib import contextmanager
import logging
import threading
import time

PROBE_HTTP_TIMEOUT = 100.0
PROBE_SLOW_SECONDS = 0.8
POST_WINDOW_SECONDS = 4.0
POST_COOLDOWN_SECONDS = 1.2
FAST_PROBE_RETRY_DELAY = 0.05
REFRESH_BACKOFFS = (0.5, 1.0, 2.0)

UNKNOWN = "UNKNOWN"
PROBING = "PROBING"
POST_WINDOW = "POST_WINDOW"
COOLDOWN = "COOLDOWN"
WAITING_POST = "WAITING_POST"
SERVICE_READ = "SERVICE_READ"
BACKOFF = "BACKOFF"


class ServiceCacheRefreshing(RuntimeError):
    """Raised when a service read cannot acquire the scheduler slot in time."""


class ServiceOperationScheduler:
    """Single-flight scheduler for the single-process deployment.

    Only one operation group is allowed at a time:

    * a service-cache probe through GET /services, or
    * an Ops service-detail read batch (its existing internal concurrency is
      retained), or
    * one Resctl path submission (including installation confirmation).

    Only a successful GET that actually waited at least 0.8s confirms a
    refresh. The first accepted GET during initialization and later probes may
    provide that confirmation. A confirmed refresh opens a four-second
    path-submission window, followed by a 1.2-second cooldown before the next
    probe. If a path installation outlives the window, the next probe waits
    for it to finish.
    """

    def __init__(self, client):
        self._client = client
        self._condition = threading.Condition()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._candidates: list[str] = []
        self._index = 0
        self._state = UNKNOWN
        self._active_post = False
        self._active_service_read = False
        self._pending_service_reads = 0
        self._post_window_until = 0.0
        self._probe_resume_at = 0.0
        self._refresh_confirmed_at: float | None = None
        self._runtime_started = False
        self._backoff_index = 0
        self._last_probe_elapsed = None

    @property
    def state(self):
        with self._condition:
            return self._state

    @property
    def last_probe_elapsed(self):
        with self._condition:
            return self._last_probe_elapsed

    def seed_candidates(self, service_ids):
        ids = list(dict.fromkeys(
            str(service_id) for service_id in service_ids if service_id
        ))
        with self._condition:
            if ids:
                self._candidates = ids
                if self._index >= len(ids):
                    self._index = 0

    def start(self, service_ids=()):
        ids = list(dict.fromkeys(
            str(service_id) for service_id in service_ids if service_id
        ))
        with self._condition:
            if ids:
                self._candidates = ids
                if self._index >= len(ids):
                    self._index = 0
            self._runtime_started = True
            if self._thread is not None and self._thread.is_alive():
                self._apply_confirmed_timeline_locked()
                self._condition.notify_all()
                return
            self._stop.clear()
            self._apply_confirmed_timeline_locked()
            self._thread = threading.Thread(
                target=self._run,
                name="service_operation_probe",
                daemon=True,
            )
            self._thread.start()

    def finish_initialization(self):
        """Enable the runtime timeline after Ops has finished initial reads."""
        with self._condition:
            self._runtime_started = True
            self._apply_confirmed_timeline_locked()
            if self._thread is None or not self._thread.is_alive():
                self._stop.clear()
                self._thread = threading.Thread(
                    target=self._run,
                    name="service_operation_probe",
                    daemon=True,
                )
                self._thread.start()
            self._condition.notify_all()

    def note_service_read(self, elapsed):
        """Use a slow, successful Ops /services read as a refresh anchor."""
        if elapsed is None or elapsed < PROBE_SLOW_SECONDS:
            return
        with self._condition:
            now = time.monotonic()
            self._refresh_confirmed_at = now
            self._post_window_until = now + POST_WINDOW_SECONDS
            self._probe_resume_at = (
                self._post_window_until + POST_COOLDOWN_SECONDS
            )
            if self._runtime_started and not self._active_post:
                self._apply_confirmed_timeline_locked()
            self._condition.notify_all()

    def _apply_confirmed_timeline_locked(self):
        """Apply a shared refresh anchor without issuing another probe."""
        anchor = self._refresh_confirmed_at
        if anchor is None:
            return False
        now = time.monotonic()
        if now < self._post_window_until:
            self._state = POST_WINDOW
            return True
        if now < self._probe_resume_at:
            self._state = COOLDOWN
            return True
        self._refresh_confirmed_at = None
        return False

    def stop(self):
        self._stop.set()
        with self._condition:
            self._condition.notify_all()
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2.0)

    def rotate_probe(self, service_id):
        with self._condition:
            if not self._candidates:
                return
            current = self._candidates[self._index % len(self._candidates)]
            if current != service_id or len(self._candidates) == 1:
                return
            self._index = (self._index + 1) % len(self._candidates)
            self._condition.notify_all()

    def wait_post_window(self, timeout=None):
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._condition:
            while not self._stop.is_set():
                now = time.monotonic()
                if (
                        self._state == POST_WINDOW
                        and now < self._post_window_until
                        and not self._active_post
                        and not self._active_service_read
                ):
                    return True
                wait_for = 0.05
                if deadline is not None:
                    remaining = deadline - now
                    if remaining <= 0:
                        return False
                    wait_for = min(wait_for, remaining)
                self._condition.wait(wait_for)
            return False

    @contextmanager
    def post_operation(self, should_stop=lambda: False,
                       should_interrupt=lambda: False):
        acquired = False
        with self._condition:
            while not self._stop.is_set():
                if should_stop() or should_interrupt():
                    break
                now = time.monotonic()
                if (
                        self._state == POST_WINDOW
                        and now < self._post_window_until
                        and not self._active_post
                        and not self._active_service_read
                ):
                    self._active_post = True
                    acquired = True
                    break
                self._condition.wait(0.05)
        try:
            yield acquired
        finally:
            if acquired:
                with self._condition:
                    self._active_post = False
                    self._condition.notify_all()

    @contextmanager
    def service_read_batch(self, timeout=None):
        """Hold the service read slot for a single request or a batch."""
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._condition:
            self._pending_service_reads += 1
            acquired = False
            try:
                while not self._stop.is_set():
                    if (
                            deadline is not None
                            and time.monotonic() >= deadline
                    ):
                        raise ServiceCacheRefreshing(
                            "service read slot did not become available"
                        )
                    if (
                            self._state in (UNKNOWN, SERVICE_READ)
                            and not self._active_post
                            and not self._active_service_read
                    ):
                        self._pending_service_reads -= 1
                        acquired = True
                        self._active_service_read = True
                        self._state = SERVICE_READ
                        break
                    self._condition.wait(0.05)
                if not acquired:
                    raise ServiceCacheRefreshing(
                        "service operation scheduler stopped"
                    )
            finally:
                if not acquired:
                    self._pending_service_reads -= 1
        try:
            yield
        finally:
            with self._condition:
                self._active_service_read = False
                if self._state == SERVICE_READ:
                    self._state = UNKNOWN
                self._condition.notify_all()

    def _probe_once(self):
        started = time.monotonic()
        try:
            response = self._client._get_json_unlocked(
                path="/services",
                timeout=PROBE_HTTP_TIMEOUT,
            )
        except Exception:
            return "refresh", None
        elapsed = time.monotonic() - started
        if not isinstance(response, dict):
            return "refresh", elapsed
        code = response.get("code")
        data = response.get("data") or {}
        if code in (2001, 2002):
            return "refresh", elapsed
        if code != 0:
            return "refresh", elapsed
        services = data.get("services")
        if not isinstance(services, list) or not services:
            return "refresh", elapsed
        if not any(item.get("status") == "running" for item in services):
            return "rotate", elapsed
        return "ready", elapsed

    def _run(self):
        while not self._stop.is_set():
            with self._condition:
                while not self._stop.is_set():
                    if self._active_post:
                        self._state = WAITING_POST
                        self._condition.notify_all()
                        self._condition.wait(0.05)
                        continue
                    if self._active_service_read or self._pending_service_reads:
                        # Let an Ops read finish before starting a probe.
                        if not self._active_service_read:
                            self._state = UNKNOWN
                            self._condition.notify_all()
                        self._condition.wait(0.05)
                        continue
                    now = time.monotonic()
                    if self._apply_confirmed_timeline_locked():
                        self._condition.notify_all()
                        deadline = (
                            self._post_window_until
                            if self._state == POST_WINDOW
                            else self._probe_resume_at
                        )
                        self._condition.wait(min(
                            max(0.0, deadline - now),
                            0.25,
                        ))
                        continue
                    self._state = PROBING
                    self._condition.notify_all()
                    break
                if self._stop.is_set():
                    return

            result, elapsed = self._probe_once()
            sleep_for = None
            with self._condition:
                self._last_probe_elapsed = elapsed
                if self._stop.is_set():
                    return
                if result == "ready":
                    if (
                            elapsed is None
                            or elapsed < PROBE_SLOW_SECONDS
                    ):
                        # A fast GET can be either a cache hit or the stale
                        # response returned after it starts a background
                        # refresh. Only a request that actually waited for a
                        # busy refresh may open a POST window.
                        self._backoff_index = 0
                        self._state = PROBING
                        self._condition.notify_all()
                        sleep_for = FAST_PROBE_RETRY_DELAY
                    else:
                        self._backoff_index = 0
                        now = time.monotonic()
                        self._refresh_confirmed_at = now
                        self._post_window_until = now + POST_WINDOW_SECONDS
                        self._probe_resume_at = (
                            self._post_window_until + POST_COOLDOWN_SECONDS
                        )
                        self._state = POST_WINDOW
                        self._condition.notify_all()
                        logging.info(
                            "Service cache probe waited %.3fs; open %.1fs "
                            "POST window",
                            elapsed,
                            POST_WINDOW_SECONDS,
                        )
                elif result == "rotate":
                    self._state = UNKNOWN
                    self._condition.notify_all()
                    sleep_for = 0.1
                else:
                    delay = REFRESH_BACKOFFS[
                        min(self._backoff_index, len(REFRESH_BACKOFFS) - 1)
                    ]
                    self._backoff_index += 1
                    self._state = BACKOFF
                    self._condition.notify_all()
                    sleep_for = delay
            if sleep_for is not None:
                self._stop.wait(sleep_for)
