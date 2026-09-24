from __future__ import annotations

import asyncio
import json

import httpx
import pytest

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    RequestTimeoutError,
    ResponseTooLargeError,
    ServerError,
    TransportError,
)
from cogniviumdb.transport import HttpxAsyncTransport, HttpxSyncTransport


def _config(*, max_response_bytes: int = 4096) -> ClientConfig:
    return ClientConfig(
        "http://127.0.0.1:8080",
        "secret-token",
        allow_insecure_loopback=True,
        max_response_bytes=max_response_bytes,
    )


def _headers() -> dict[str, str]:
    return {
        "content-type": "application/json",
        "x-cognivium-protocol-version": "1",
    }


def test_httpx_sync_transport_does_not_follow_redirects() -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        body = {
            "code": "REDIRECT_REJECTED",
            "retryable": False,
            "message": "redirects are disabled",
            "trace_id": "transport-test",
            "details": {},
        }
        return httpx.Response(
            302,
            headers={**_headers(), "location": "https://untrusted.example/"},
            content=json.dumps(body).encode(),
        )

    transport = HttpxSyncTransport(_config(), network_transport=httpx.MockTransport(handler))
    with Client(_config(), transport=transport) as client, pytest.raises(ServerError) as caught:
        client.query({"cypher": "RETURN 1"})
    assert caught.value.code == "REDIRECT_REJECTED"
    assert len(requests) == 1


def test_httpx_sync_transport_bounds_unknown_length_and_rejects_bad_length() -> None:
    def oversized(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers=_headers(),
            stream=httpx.ByteStream(b"0123456789"),
        )

    config = _config(max_response_bytes=8)
    transport = HttpxSyncTransport(config, network_transport=httpx.MockTransport(oversized))
    with Client(config, transport=transport) as client, pytest.raises(ResponseTooLargeError):
        client.query({"cypher": "RETURN 1"})

    def malformed(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={**_headers(), "content-length": "+1"},
            stream=httpx.ByteStream(b"{}"),
        )

    transport = HttpxSyncTransport(config, network_transport=httpx.MockTransport(malformed))
    with Client(config, transport=transport) as client, pytest.raises(TransportError):
        client.query({"cypher": "RETURN 1"})


def test_httpx_timeout_classification_and_async_cancellation_propagation() -> None:
    def timeout(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow peer", request=request)

    config = _config()
    transport = HttpxSyncTransport(config, network_transport=httpx.MockTransport(timeout))
    with Client(config, transport=transport) as client, pytest.raises(RequestTimeoutError):
        client.query({"cypher": "RETURN 1"})

    async def scenario() -> None:
        async def cancelled(_: httpx.Request) -> httpx.Response:
            raise asyncio.CancelledError

        transport = HttpxAsyncTransport(
            config,
            network_transport=httpx.MockTransport(cancelled),
        )
        async with AsyncClient(config, transport=transport) as client:
            with pytest.raises(asyncio.CancelledError):
                await client.query({"cypher": "RETURN 1"})

    asyncio.run(scenario())
