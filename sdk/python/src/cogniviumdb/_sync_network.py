from __future__ import annotations

import ssl
from collections.abc import Callable, Iterable
from time import monotonic
from typing import Any

import httpcore

from ._sync_deadline import SetupPool, current_deadline

SocketOption = (
    tuple[int, int, int] | tuple[int, int, bytes | bytearray] | tuple[int, int, None, int]
)


def _remaining(timeout: float | None, error: type[httpcore.TimeoutException]) -> float | None:
    scope = current_deadline.get()
    return timeout if scope is None else scope.remaining(timeout, error)


class DeadlineBackend(httpcore.NetworkBackend):
    def __init__(self, setup: SetupPool) -> None:
        self._setup = setup
        self._backend = httpcore.SyncBackend()

    def prepare(
        self, operation: Callable[[], httpcore.NetworkStream], timeout: float | None
    ) -> httpcore.NetworkStream:
        if timeout is None:
            raise httpcore.ConnectError("network setup requires a finite timeout")
        deadline = monotonic() + timeout
        scope = current_deadline.get()
        if scope is not None:
            deadline = min(deadline, scope.at)
        stream = self._setup.run(operation, deadline)
        return DeadlineStream(stream, self)

    def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.NetworkStream:
        budget = _remaining(timeout, httpcore.ConnectTimeout)
        return self.prepare(
            lambda: self._backend.connect_tcp(host, port, budget, local_address, socket_options),
            budget,
        )

    def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.NetworkStream:
        budget = _remaining(timeout, httpcore.ConnectTimeout)
        return self.prepare(
            lambda: self._backend.connect_unix_socket(path, budget, socket_options), budget
        )


class DeadlineStream(httpcore.NetworkStream):
    def __init__(self, stream: httpcore.NetworkStream, backend: DeadlineBackend) -> None:
        self._stream = stream
        self._backend = backend

    def _watch(self) -> None:
        scope = current_deadline.get()
        if scope is not None:
            scope.watch(self._stream)

    def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        self._watch()
        budget = _remaining(timeout, httpcore.ReadTimeout)
        return self._stream.read(max_bytes, budget)

    def write(self, buffer: bytes, timeout: float | None = None) -> None:
        self._watch()
        budget = _remaining(timeout, httpcore.WriteTimeout)
        self._stream.write(buffer, budget)

    def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,
    ) -> httpcore.NetworkStream:
        budget = _remaining(timeout, httpcore.ConnectTimeout)
        try:
            return self._backend.prepare(
                lambda: self._stream.start_tls(ssl_context, server_hostname, budget), budget
            )
        except BaseException:
            self._stream.close()
            raise

    def get_extra_info(self, info: str) -> Any:
        return self._stream.get_extra_info(info)

    def close(self) -> None:
        self._stream.close()
