from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpcore
import pytest
from test_sync_network_deadline import HeaderDrip

from cogniviumdb._sync_deadline import (
    MAX_CONNECTIONS,
    DeadlineWatchdog,
    NetworkDeadline,
    SetupPool,
    network_deadline,
)


class TrackedStream(HeaderDrip):
    def __init__(self) -> None:
        super().__init__()
        self.disposed = threading.Event()

    def close(self) -> None:
        super().close()
        self.disposed.set()


def test_timed_out_setup_still_occupies_capacity_until_actual_operation_ends() -> None:
    pool = SetupPool(capacity=2)
    release = threading.Event()
    lock = threading.Lock()
    streams: list[TrackedStream] = []

    def blocked() -> httpcore.NetworkStream:
        stream = TrackedStream()
        with lock:
            streams.append(stream)
        assert release.wait(1)
        return stream

    try:
        with ThreadPoolExecutor(2) as callers:
            results = [callers.submit(pool.run, blocked, time.monotonic() + 0.06) for _ in range(2)]
            for result in results:
                with pytest.raises(httpcore.ConnectTimeout):
                    result.result(0.5)
        assert len(streams) == 2
        with pytest.raises(httpcore.ConnectTimeout):
            pool.run(blocked, time.monotonic() + 0.02)
        assert len(streams) == 2, "abandoned DNS calls must keep their real capacity charges"
    finally:
        pool.close()
        release.set()
    assert all(stream.disposed.wait(1) for stream in streams)


def test_close_unblocks_setup_caller_and_disposes_late_stream_without_joining_dns() -> None:
    pool = SetupPool(capacity=1)
    entered, release = threading.Event(), threading.Event()
    stream = TrackedStream()

    def blocked() -> httpcore.NetworkStream:
        entered.set()
        assert release.wait(1)
        return stream

    try:
        with ThreadPoolExecutor(1) as caller:
            pending = caller.submit(pool.run, blocked, time.monotonic() + 2)
            assert entered.wait(0.5)
            started = time.monotonic()
            pool.close()
            with pytest.raises(httpcore.ConnectError):
                pending.result(0.2)
            assert time.monotonic() - started < 0.2
            assert not stream.disposed.is_set()
        with pytest.raises(httpcore.ConnectError):
            pool.run(blocked, time.monotonic() + 1)
    finally:
        release.set()
        pool.close()
    assert stream.disposed.wait(1)


def test_setup_worker_exception_and_creation_failure_both_refund_capacity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = SetupPool(capacity=1)

    def failure() -> httpcore.NetworkStream:
        raise ValueError("controlled setup failure")

    with pytest.raises(ValueError, match="controlled setup failure"):
        pool.run(failure, time.monotonic() + 1)

    def unavailable(self: threading.Thread) -> None:
        raise RuntimeError("controlled thread capacity refusal")

    with monkeypatch.context() as scoped:
        scoped.setattr(threading.Thread, "start", unavailable)
        with pytest.raises(httpcore.ConnectError):
            pool.run(failure, time.monotonic() + 1)
    stream = TrackedStream()
    try:
        assert pool.run(lambda: stream, time.monotonic() + 1) is stream
        assert not stream.closed
    finally:
        stream.close()
        pool.close()


def test_caller_unwind_abandons_setup_and_disposes_late_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pool = SetupPool(capacity=1)
    entered, release = threading.Event(), threading.Event()
    stream = TrackedStream()

    def blocked() -> httpcore.NetworkStream:
        entered.set()
        assert release.wait(1)
        return stream

    def interrupted(timeout: float | None = None) -> bool:
        assert entered.wait(0.5)
        raise KeyboardInterrupt("controlled caller cancellation")

    try:
        with monkeypatch.context() as scoped:
            scoped.setattr(pool._condition, "wait", interrupted)
            with pytest.raises(KeyboardInterrupt):
                pool.run(blocked, time.monotonic() + 1)
    finally:
        release.set()
    assert stream.disposed.wait(1)
    following = TrackedStream()
    try:
        assert pool.run(lambda: following, time.monotonic() + 1) is following
    finally:
        following.close()
        pool.close()


class InterruptibleSocket:
    def __init__(self) -> None:
        self.interrupted = threading.Event()
        self.finish = threading.Event()

    def shutdown(self, how: int) -> None:
        self.interrupted.set()
        assert self.finish.wait(1)


class SocketStream(HeaderDrip):
    def __init__(self, sock: InterruptibleSocket) -> None:
        super().__init__()
        self.sock = sock

    def get_extra_info(self, info: str) -> Any:
        return self.sock if info == "socket" else super().get_extra_info(info)


def test_socket_is_not_returned_for_reuse_until_deadline_shutdown_finishes() -> None:
    watchdog = DeadlineWatchdog()
    sock = InterruptibleSocket()
    stream = SocketStream(sock)
    released = threading.Event()
    try:
        with network_deadline(time.monotonic() + 0.02, watchdog) as scope:
            scope.watch(stream)
            assert sock.interrupted.wait(0.5)

            def release() -> None:
                scope.release()
                released.set()

            thread = threading.Thread(target=release)
            thread.start()
            assert not released.wait(0.02)
            sock.finish.set()
            assert released.wait(0.5)
            thread.join()
            assert scope.expired
        sock.interrupted.clear()
        with network_deadline(time.monotonic() + 1, watchdog) as second:
            second.watch(stream)
            assert not sock.interrupted.wait(0.05), "old expiry interrupted a new request"
    finally:
        sock.finish.set()
        watchdog.close()


def test_successful_release_removes_old_deadline_and_close_interrupts_current_scope() -> None:
    watchdog = DeadlineWatchdog()
    sock = InterruptibleSocket()
    sock.finish.set()
    stream = SocketStream(sock)
    try:
        with network_deadline(time.monotonic() + 0.02, watchdog) as first:
            first.watch(stream)
        with network_deadline(time.monotonic() + 1, watchdog) as second:
            second.watch(stream)
            assert not sock.interrupted.wait(0.04)
            watchdog.close()
            assert sock.interrupted.is_set() and second.expired
    finally:
        watchdog.close()


def test_new_earlier_deadline_wakes_monitor_without_interrupting_later_request() -> None:
    watchdog = DeadlineWatchdog()
    early, late = InterruptibleSocket(), InterruptibleSocket()
    early.finish.set()
    late.finish.set()
    later = NetworkDeadline(time.monotonic() + 1, watchdog)
    earlier = NetworkDeadline(time.monotonic() + 0.03, watchdog)
    try:
        later.watch(SocketStream(late))
        earlier.watch(SocketStream(early))
        assert early.interrupted.wait(0.2)
        assert not late.interrupted.is_set()
    finally:
        earlier.release()
        later.release()
        watchdog.close()


def test_cancelled_earliest_deadline_does_not_delay_remaining_request() -> None:
    watchdog = DeadlineWatchdog()
    cancelled, remaining = InterruptibleSocket(), InterruptibleSocket()
    cancelled.finish.set()
    remaining.finish.set()
    first = NetworkDeadline(time.monotonic() + 0.02, watchdog)
    second = NetworkDeadline(time.monotonic() + 0.05, watchdog)
    try:
        first.watch(SocketStream(cancelled))
        second.watch(SocketStream(remaining))
        first.release()
        assert remaining.interrupted.wait(0.2)
        assert not cancelled.interrupted.is_set()
    finally:
        first.release()
        second.release()
        watchdog.close()


def test_monitor_release_wakes_capacity_waiter_at_original_hundred_connection_limit() -> None:
    watchdog = DeadlineWatchdog()
    scopes = [NetworkDeadline(time.monotonic() + 2, watchdog) for _ in range(MAX_CONNECTIONS)]
    accepted = threading.Event()
    sock = InterruptibleSocket()
    sock.finish.set()
    waiting = NetworkDeadline(time.monotonic() + 1, watchdog)
    thread: threading.Thread | None = None
    try:
        for scope in scopes:
            scope.watch(SocketStream(sock))

        def enter() -> None:
            waiting.watch(SocketStream(sock))
            accepted.set()

        thread = threading.Thread(target=enter)
        thread.start()
        assert not accepted.wait(0.02)
        scopes[0].release()
        assert accepted.wait(0.2)
    finally:
        for scope in scopes:
            scope.release()
        waiting.release()
        watchdog.close()
        if thread is not None:
            thread.join(1)
            assert not thread.is_alive()
