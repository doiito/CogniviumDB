"""HTTPX public transport adapter for the SDK's bounded synchronous backend."""

from __future__ import annotations

import ssl
from collections.abc import Iterator
from contextlib import contextmanager

import httpcore
import httpx

from ._sync_deadline import current_deadline


@contextmanager
def _transport_errors() -> Iterator[None]:
    try:
        yield
    except Exception as error:
        # Walk the MRO so a precise network/timeout class wins over its base.
        for kind in type(error).__mro__:
            if kind.__module__ == "httpcore":
                mapped = getattr(httpx, kind.__name__, None)
                if isinstance(mapped, type) and issubclass(mapped, httpx.TransportError):
                    raise mapped(str(error)) from error
        raise


class _ResponseStream(httpx.SyncByteStream):
    def __init__(self, response: httpcore.Response) -> None:
        self._response = response

    def __iter__(self) -> Iterator[bytes]:
        with _transport_errors():
            yield from self._response.iter_stream()

    def close(self) -> None:
        scope = current_deadline.get()
        if scope is not None:
            scope.release()
        with _transport_errors():
            self._response.close()


class CoreTransport(httpx.BaseTransport):
    def __init__(
        self,
        ssl_context: ssl.SSLContext,
        backend: httpcore.NetworkBackend,
        proxy: httpx.Proxy | None = None,
    ) -> None:
        core_proxy = None
        if proxy is not None:
            core_proxy = httpcore.Proxy(
                url=httpcore.URL(
                    scheme=proxy.url.raw_scheme,
                    host=proxy.url.raw_host,
                    port=proxy.url.port,
                    target=proxy.url.raw_path,
                ),
                auth=proxy.raw_auth,
                headers=proxy.headers.raw,
                ssl_context=proxy.ssl_context,
            )
        self._pool = httpcore.ConnectionPool(
            ssl_context=ssl_context,
            proxy=core_proxy,
            max_connections=100,
            max_keepalive_connections=16,
            keepalive_expiry=5.0,
            http1=True,
            http2=False,
            retries=0,
            network_backend=backend,
        )

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        if not isinstance(request.stream, httpx.SyncByteStream):
            raise httpx.LocalProtocolError("synchronous transport requires a synchronous body")
        core_request = httpcore.Request(
            method=request.method,
            url=httpcore.URL(
                scheme=request.url.raw_scheme,
                host=request.url.raw_host,
                port=request.url.port,
                target=request.url.raw_path,
            ),
            headers=request.headers.raw,
            content=request.stream,
            extensions=request.extensions,
        )
        with _transport_errors():
            response = self._pool.handle_request(core_request)
        return httpx.Response(
            response.status,
            headers=response.headers,
            stream=_ResponseStream(response),
            extensions=response.extensions,
        )

    def close(self) -> None:
        with _transport_errors():
            self._pool.close()
