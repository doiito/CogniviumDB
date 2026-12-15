"""Request-local deadlines and bounded interruption of blocking network setup."""

from __future__ import annotations

import socket
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, field
from time import monotonic

import httpcore

MAX_CONNECTIONS = 100


@dataclass(eq=False)
class NetworkDeadline:
    at: float
    watchdog: DeadlineWatchdog
    active: bool = True
    expired: bool = False
    sockets: set[socket.socket] = field(default_factory=set)

    def remaining(self, timeout: float | None, error: type[httpcore.TimeoutException]) -> float:
        remaining = self.at - monotonic()
        if not self.active or self.expired or remaining <= 0:
            raise error("request deadline expired")
        return remaining if timeout is None else min(timeout, remaining)

    def watch(self, stream: httpcore.NetworkStream) -> None:
        sock = stream.get_extra_info("socket")
        if sock is not None:
            self.watchdog.watch(self, sock)

    def release(self) -> None:
        self.watchdog.release(self)


current_deadline: ContextVar[NetworkDeadline | None] = ContextVar(
    "cognivium_sync_network_deadline", default=None
)


@contextmanager
def network_deadline(at: float, watchdog: DeadlineWatchdog) -> Iterator[NetworkDeadline]:
    scope = NetworkDeadline(at, watchdog)
    token = current_deadline.set(scope)
    try:
        yield scope
    finally:
        scope.release()
        current_deadline.reset(token)


class DeadlineWatchdog:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._scopes: set[NetworkDeadline] = set()
        self._closed = False
        self._thread: threading.Thread | None = None
        self._wake_at: float | None = None
        self._capacity_waiters = 0

    def watch(self, scope: NetworkDeadline, sock: socket.socket) -> None:
        with self._condition:
            while scope not in self._scopes and len(self._scopes) >= MAX_CONNECTIONS:
                self._capacity_waiters += 1
                try:
                    self._condition.wait(scope.remaining(None, httpcore.ReadTimeout))
                finally:
                    self._capacity_waiters -= 1
            if self._closed:
                raise httpcore.ConnectError("HTTP transport is closed")
            scope.remaining(None, httpcore.ReadTimeout)
            if scope in self._scopes and sock in scope.sockets:
                return
            scope.sockets.add(sock)
            self._scopes.add(scope)
            if self._thread is None:
                thread = threading.Thread(
                    target=self._run, name="cognivium-http-deadline", daemon=True
                )
                try:
                    thread.start()
                except RuntimeError as error:
                    self._scopes.remove(scope)
                    scope.sockets.clear()
                    raise httpcore.ConnectError("network monitor unavailable") from error
                self._thread = thread
            if self._wake_at is None or scope.at < self._wake_at:
                self._condition.notify_all()

    def release(self, scope: NetworkDeadline) -> None:
        if not scope.active:
            return
        with self._condition:
            scope.active = False
            self._scopes.discard(scope)
            scope.sockets.clear()
            if self._capacity_waiters:
                self._condition.notify_all()

    def _expire(self, scope: NetworkDeadline) -> None:
        # Hold the condition through shutdown, so release cannot return and
        # let the pool reuse this socket before the interruption finishes.
        scope.expired = True
        for sock in scope.sockets:
            with suppress(OSError):
                sock.shutdown(socket.SHUT_RDWR)
        self._scopes.discard(scope)

    def _run(self) -> None:
        with self._condition:
            while not self._closed:
                if not self._scopes:
                    self._wake_at = None
                    self._condition.wait()
                    continue
                scope = min(self._scopes, key=lambda item: item.at)
                remaining = scope.at - monotonic()
                if remaining > 0:
                    self._wake_at = scope.at
                    self._condition.wait(remaining)
                else:
                    self._expire(scope)
                    self._condition.notify_all()

    def close(self) -> None:
        with self._condition:
            self._closed = True
            for scope in tuple(self._scopes):
                self._expire(scope)
            self._condition.notify_all()
        if self._thread is not None:
            self._thread.join()


@dataclass(eq=False)
class _SetupJob:
    done: bool = False
    abandoned: bool = False
    stream: httpcore.NetworkStream | None = None
    error: BaseException | None = None


class SetupPool:
    """Cap actual outstanding setup calls, including timed-out DNS operations."""

    def __init__(self, capacity: int = MAX_CONNECTIONS) -> None:
        if capacity < 1:
            raise ValueError("setup capacity must be positive")
        self._capacity = capacity
        self._condition = threading.Condition()
        self._jobs: set[_SetupJob] = set()
        self._closed = False

    def run(
        self, operation: Callable[[], httpcore.NetworkStream], deadline: float
    ) -> httpcore.NetworkStream:
        with self._condition:
            while len(self._jobs) >= self._capacity and not self._closed:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise httpcore.ConnectTimeout("network setup capacity deadline expired")
                self._condition.wait(remaining)
            if self._closed:
                raise httpcore.ConnectError("HTTP transport is closed")
            if deadline <= monotonic():
                raise httpcore.ConnectTimeout("network setup deadline expired")
            job = _SetupJob()
            self._jobs.add(job)
            thread = threading.Thread(
                target=self._work,
                args=(job, operation),
                name="cognivium-http-setup",
                daemon=True,
            )
            try:
                thread.start()
            except RuntimeError as error:
                self._jobs.remove(job)
                self._condition.notify_all()
                raise httpcore.ConnectError("network setup worker unavailable") from error
            try:
                while not job.done and not self._closed:
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        raise httpcore.ConnectTimeout("network setup deadline expired")
                    self._condition.wait(remaining)
                if self._closed:
                    raise httpcore.ConnectError("HTTP transport is closed")
                if deadline <= monotonic():
                    raise httpcore.ConnectTimeout("network setup deadline expired")
                if job.error is not None:
                    raise job.error
                assert job.stream is not None
                return job.stream
            except BaseException:
                job.abandoned = True
                if job.stream is not None:
                    with suppress(OSError):
                        job.stream.close()
                    job.stream = None
                raise

    def _work(self, job: _SetupJob, operation: Callable[[], httpcore.NetworkStream]) -> None:
        stream = None
        error = None
        try:
            stream = operation()
        except BaseException as caught:
            error = caught
        with self._condition:
            abandoned = job.abandoned or self._closed
            job.done = True
            if not abandoned:
                job.stream, job.error = stream, error
            self._jobs.remove(job)
            self._condition.notify_all()
        if abandoned and stream is not None:
            stream.close()

    def close(self) -> None:
        with self._condition:
            self._closed = True
            for job in self._jobs:
                job.abandoned = True
            self._condition.notify_all()
