from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from time import monotonic
from typing import Protocol

import anyio
import httpx

from ._http_proxy import environment_proxy_routes
from ._httpcore_transport import CoreTransport
from ._sync_deadline import DeadlineWatchdog, SetupPool, network_deadline
from ._sync_network import DeadlineBackend
from .config import ClientConfig
from .errors import ConfigurationError, RequestTimeoutError, ResponseTooLargeError, TransportError
from .tls import default_context


@dataclass(frozen=True, repr=False)
class TransportRequest:
    method: str
    url: str
    headers: Mapping[str, str]
    body: bytes | None
    timeout: float
    max_response_bytes: int

    def __repr__(self) -> str:
        header_names = tuple(sorted(self.headers))
        return (
            "TransportRequest("
            f"method={self.method!r}, url={self.url!r}, headers={header_names!r}, "
            f"body_bytes={None if self.body is None else len(self.body)!r}, "
            f"timeout={self.timeout!r}, max_response_bytes={self.max_response_bytes!r})"
        )


@dataclass(frozen=True, repr=False)
class TransportResponse:
    status: int
    headers: Mapping[str, str]
    body: bytes

    def __repr__(self) -> str:
        return (
            "TransportResponse("
            f"status={self.status!r}, headers={tuple(sorted(self.headers))!r}, "
            f"body_bytes={len(self.body)!r})"
        )


class SyncTransport(Protocol):
    def execute(self, request: TransportRequest) -> TransportResponse: ...

    def close(self) -> None: ...


class AsyncTransport(Protocol):
    async def execute(self, request: TransportRequest) -> TransportResponse: ...

    async def aclose(self) -> None: ...


class HttpxSyncTransport:
    def __init__(
        self,
        config: ClientConfig,
        *,
        network_transport: httpx.BaseTransport | None = None,
    ) -> None:
        if network_transport is not None and config.tls_configured:
            raise ConfigurationError(
                "built-in TLS material cannot be combined with a custom network transport"
            )
        self._connect_timeout = config.connect_timeout
        timeout = httpx.Timeout(config.request_timeout, connect=config.connect_timeout)
        self._watchdog = DeadlineWatchdog()
        self._setup = SetupPool()
        context = config._tls_context or default_context()
        mounts: dict[str, httpx.BaseTransport | None] = {}
        if network_transport is None:
            backend = DeadlineBackend(self._setup)
            network_transport = CoreTransport(context, backend)
            if config.trust_env:
                mounts = {
                    pattern: None
                    if proxy is None
                    else CoreTransport(context, backend, httpx.Proxy(proxy))
                    for pattern, proxy in environment_proxy_routes().items()
                }
        self._client = httpx.Client(
            timeout=timeout,
            follow_redirects=False,
            verify=context,
            trust_env=config.trust_env,
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=16),
            transport=network_transport,
            mounts=mounts,
        )

    def execute(self, request: TransportRequest) -> TransportResponse:
        deadline = monotonic() + request.timeout
        with network_deadline(deadline, self._watchdog) as scope:
            try:
                with self._client.stream(
                    request.method,
                    request.url,
                    headers=request.headers,
                    content=request.body,
                    timeout=httpx.Timeout(
                        request.timeout, connect=min(request.timeout, self._connect_timeout)
                    ),
                ) as response:
                    try:
                        body = _read_sync(response, request.max_response_bytes, deadline)
                        result = TransportResponse(
                            status=response.status_code,
                            headers={key.lower(): value for key, value in response.headers.items()},
                            body=body,
                        )
                        _check_deadline(deadline)
                    finally:
                        # Stop watching before response.close returns the socket
                        # to the pool for another request.
                        scope.release()
                _check_deadline(deadline)
                return result
            except httpx.TimeoutException as error:
                raise RequestTimeoutError("request deadline expired") from error
            except httpx.RequestError as error:
                if scope.expired or monotonic() >= deadline:
                    raise RequestTimeoutError("request deadline expired") from error
                raise TransportError(f"HTTP transport failed: {type(error).__name__}") from error

    def close(self) -> None:
        self._setup.close()
        self._watchdog.close()
        self._client.close()


class HttpxAsyncTransport:
    def __init__(
        self,
        config: ClientConfig,
        *,
        network_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if network_transport is not None and config.tls_configured:
            raise ConfigurationError(
                "built-in TLS material cannot be combined with a custom network transport"
            )
        self._connect_timeout = config.connect_timeout
        timeout = httpx.Timeout(config.request_timeout, connect=config.connect_timeout)
        self._client = httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=False,
            verify=config._tls_context or default_context(),
            trust_env=config.trust_env,
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=16),
            transport=network_transport,
        )

    async def execute(self, request: TransportRequest) -> TransportResponse:
        deadline = monotonic() + request.timeout
        try:
            with anyio.move_on_after(request.timeout) as scope:
                async with self._client.stream(
                    request.method,
                    request.url,
                    headers=request.headers,
                    content=request.body,
                    timeout=httpx.Timeout(
                        request.timeout, connect=min(request.timeout, self._connect_timeout)
                    ),
                ) as response:
                    body = await _read_async(response, request.max_response_bytes, deadline)
                    result = TransportResponse(
                        status=response.status_code,
                        headers={key.lower(): value for key, value in response.headers.items()},
                        body=body,
                    )
            if scope.cancel_called:
                raise RequestTimeoutError("request deadline expired")
            _check_deadline(deadline)
            return result
        except httpx.TimeoutException as error:
            raise RequestTimeoutError("request deadline expired") from error
        except httpx.RequestError as error:
            raise TransportError(f"HTTP transport failed: {type(error).__name__}") from error

    async def aclose(self) -> None:
        await self._client.aclose()


def _content_length(response: httpx.Response, maximum: int) -> None:
    value = response.headers.get("content-length")
    if value is None:
        return
    if not value.isascii() or not value.isdecimal():
        raise TransportError("response content-length is invalid")
    length = int(value, 10)
    if length > maximum:
        raise ResponseTooLargeError(maximum)


def _check_deadline(deadline: float) -> None:
    if monotonic() >= deadline:
        raise RequestTimeoutError("request deadline expired")


def _read_sync(response: httpx.Response, maximum: int, deadline: float) -> bytes:
    _check_deadline(deadline)
    _content_length(response, maximum)
    body = bytearray()
    for chunk in response.iter_bytes():
        _check_deadline(deadline)
        if len(chunk) > maximum - len(body):
            raise ResponseTooLargeError(maximum)
        body.extend(chunk)
    return bytes(body)


async def _read_async(response: httpx.Response, maximum: int, deadline: float) -> bytes:
    _check_deadline(deadline)
    _content_length(response, maximum)
    body = bytearray()
    async for chunk in response.aiter_bytes():
        _check_deadline(deadline)
        if len(chunk) > maximum - len(body):
            raise ResponseTooLargeError(maximum)
        body.extend(chunk)
    return bytes(body)
