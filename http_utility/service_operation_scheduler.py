"""Coordinate service reads and single-step path submissions in one process."""

from contextlib import contextmanager
import threading
import time


class ServiceCacheRefreshing(RuntimeError):
    """Raised when a service read cannot acquire the scheduler slot in time."""


class ServiceOperationScheduler:
    """Serialize Ops service reads and Resctl route submissions.

    There is deliberately no background cache probe. A path submission is
    allowed as soon as no Ops service read is active; the post slot stays held
    until the route submitter finishes installation confirmation, so only one
    POST can be in progress at a time.
    """

    def __init__(self, client):
        self._client = client
        self._condition = threading.Condition()
        self._stop = threading.Event()
        self._active_post = False
        self._active_service_read = False
        self._pending_posts = 0
        self._pending_service_reads = 0

    def stop(self):
        self._stop.set()
        with self._condition:
            self._condition.notify_all()

    @contextmanager
    def post_operation(self, should_stop=lambda: False,
                       should_interrupt=lambda: False):
        acquired = False
        with self._condition:
            self._pending_posts += 1
            try:
                while not self._stop.is_set():
                    if should_stop() or should_interrupt():
                        break
                    if not self._active_post and not self._active_service_read:
                        self._active_post = True
                        acquired = True
                        break
                    self._condition.wait(0.05)
            finally:
                self._pending_posts -= 1
        try:
            yield acquired
        finally:
            if acquired:
                with self._condition:
                    self._active_post = False
                    self._condition.notify_all()

    @contextmanager
    def service_read_batch(self, timeout=None):
        """Hold one service read slot while a request or batch is in flight."""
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
                            not self._active_post
                            and not self._active_service_read
                            and not self._pending_posts
                    ):
                        self._pending_service_reads -= 1
                        self._active_service_read = True
                        acquired = True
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
                self._condition.notify_all()
