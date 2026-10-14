from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

import httpx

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
        timeout = httpx.Timeout(config.request_timeout, connect=config.connect_timeout)
        self._client = httpx.Client(
            timeout=timeout,
            follow_redirects=False,
            verify=config._tls_context or default_context(),
            trust_env=config.trust_env,
            limits=httpx.Limits(max_connections=100, max_keepalive_connections=16),
            transport=network_transport,
        )

    def execute(self, request: TransportRequest) -> TransportResponse:
        try:
            with self._client.stream(
                request.method,
                request.url,
                headers=request.headers,
                content=request.body,
                timeout=request.timeout,
            ) as response:
                body = _read_sync(response, request.max_response_bytes)
                return TransportResponse(
                    status=response.status_code,
                    headers={key.lower(): value for key, value in response.headers.items()},
                    body=body,
                )
        except httpx.TimeoutException as error:
            raise RequestTimeoutError("request deadline expired") from error
        except httpx.RequestError as error:
            raise TransportError(f"HTTP transport failed: {type(error).__name__}") from error

    def close(self) -> None:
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
        try:
            async with self._client.stream(
                request.method,
                request.url,
                headers=request.headers,
                content=request.body,
                timeout=request.timeout,
            ) as response:
                body = await _read_async(response, request.max_response_bytes)
                return TransportResponse(
                    status=response.status_code,
                    headers={key.lower(): value for key, value in response.headers.items()},
                    body=body,
                )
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


def _read_sync(response: httpx.Response, maximum: int) -> bytes:
    _content_length(response, maximum)
    body = bytearray()
    for chunk in response.iter_bytes():
        if len(chunk) > maximum - len(body):
            raise ResponseTooLargeError(maximum)
        body.extend(chunk)
    return bytes(body)


async def _read_async(response: httpx.Response, maximum: int) -> bytes:
    _content_length(response, maximum)
    body = bytearray()
    async for chunk in response.aiter_bytes():
        if len(chunk) > maximum - len(body):
            raise ResponseTooLargeError(maximum)
        body.extend(chunk)
    return bytes(body)
