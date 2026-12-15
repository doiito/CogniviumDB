from __future__ import annotations

import socket
import ssl
import threading
import time
from typing import Any

import httpcore
import pytest
from test_httpx_transport import _config

from cogniviumdb import Client, RequestTimeoutError


class HeaderDrip(httpcore.NetworkStream):
    def __init__(self) -> None:
        self.chunks = iter(
            [
                b"HTTP/1.1 200 OK\r\n",
                b"Content-Type: application/json\r\n",
                b"Content-Length: 2\r\n",
                b"x-cognivium-protocol-version: 1\r\n\r\n{}",
            ]
        )
        self.closed = False

    def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        delay = 0.04
        time.sleep(min(delay, timeout) if timeout is not None else delay)
        if timeout is not None and timeout < delay:
            raise httpcore.ReadTimeout("controlled read expired")
        return next(self.chunks, b"")

    def write(self, buffer: bytes, timeout: float | None = None) -> None:
        pass

    def close(self) -> None:
        self.closed = True

    def get_extra_info(self, info: str) -> Any:
        return False if info == "is_readable" else None


def test_sync_deadline_interrupts_incomplete_response_headers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stream = HeaderDrip()
    monkeypatch.setattr(httpcore.SyncBackend, "connect_tcp", lambda *args, **kwargs: stream)
    with Client(_config()) as client:
        started = time.monotonic()
        with pytest.raises(RequestTimeoutError):
            client.query({}, timeout=0.06)
        elapsed = time.monotonic() - started
    assert stream.closed
    assert elapsed < 0.12, elapsed


def test_sync_deadline_returns_while_dns_is_still_blocked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def stalled_dns(*args: Any, **kwargs: Any) -> list[Any]:
        entered.set()
        try:
            release.wait(0.5)
            raise socket.gaierror("controlled resolver unavailable")
        finally:
            finished.set()

    monkeypatch.setattr(socket, "getaddrinfo", stalled_dns)
    try:
        with Client(_config()) as client:
            started = time.monotonic()
            with pytest.raises(RequestTimeoutError):
                client.query({}, timeout=0.06)
            elapsed = time.monotonic() - started
            assert entered.is_set() and not finished.is_set()
            assert elapsed < 0.2, elapsed
        assert not finished.is_set(), "close waited for the blocked resolver"
    finally:
        release.set()
        assert finished.wait(1)


def test_sync_deadline_interrupts_a_continuous_blocking_write(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    interrupted = threading.Event()

    class Socket:
        def shutdown(self, how: int) -> None:
            interrupted.set()

    sock = Socket()

    class WriteStream(HeaderDrip):
        def write(self, buffer: bytes, timeout: float | None = None) -> None:
            assert interrupted.wait(0.5)
            raise httpcore.WriteError("controlled socket shutdown")

        def get_extra_info(self, info: str) -> Any:
            return sock if info == "socket" else super().get_extra_info(info)

    stream = WriteStream()
    monkeypatch.setattr(httpcore.SyncBackend, "connect_tcp", lambda *args, **kwargs: stream)
    with Client(_config()) as client:
        started = time.monotonic()
        with pytest.raises(RequestTimeoutError):
            client.query({}, timeout=0.06)
        assert time.monotonic() - started < 0.2
    assert interrupted.is_set() and stream.closed


def test_sync_deadline_abandons_tls_setup_and_closes_late_result_without_http(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dataclasses import replace

    release, disposed = threading.Event(), threading.Event()
    writes: list[bytes] = []

    class TlsResult(HeaderDrip):
        def write(self, buffer: bytes, timeout: float | None = None) -> None:
            writes.append(buffer)

        def close(self) -> None:
            super().close()
            disposed.set()

    result = TlsResult()

    class TlsSetup(HeaderDrip):
        def start_tls(
            self,
            ssl_context: ssl.SSLContext,
            server_hostname: str | None = None,
            timeout: float | None = None,
        ) -> httpcore.NetworkStream:
            assert release.wait(1)
            return result

    stream = TlsSetup()
    monkeypatch.setattr(httpcore.SyncBackend, "connect_tcp", lambda *args, **kwargs: stream)
    try:
        with Client(replace(_config(), base_url="https://localhost:8443")) as client:
            started = time.monotonic()
            with pytest.raises(RequestTimeoutError):
                client.query({}, timeout=0.06)
            assert time.monotonic() - started < 0.2
        assert stream.closed and not disposed.is_set() and not writes
    finally:
        release.set()
        assert disposed.wait(1)
    assert not writes
