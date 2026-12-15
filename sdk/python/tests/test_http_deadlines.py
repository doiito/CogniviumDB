from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import replace

import httpx
import pytest
from test_client import FakeAsyncTransport, FakeSyncTransport, _config, _json_response

from cogniviumdb import AsyncClient, Client, RequestTimeoutError
from cogniviumdb.transport import HttpxAsyncTransport, HttpxSyncTransport

HEADERS = {"content-type": "application/json", "x-cognivium-protocol-version": "1"}


@pytest.mark.parametrize("budget", [0.5, 2.0])
def test_request_timeout_preserves_connect_cap(budget: float) -> None:
    config = replace(_config(), connect_timeout=1.0, request_timeout=3.0)
    calls: list[dict[str, float]] = []

    def reply(request: httpx.Request) -> httpx.Response:
        calls.append(request.extensions["timeout"])
        return httpx.Response(200, headers=HEADERS, content=b"{}")

    wire = httpx.MockTransport(reply)
    with Client(config, transport=HttpxSyncTransport(config, network_transport=wire)) as sync:
        sync.query({}, timeout=budget)

    async def run() -> None:
        transport = HttpxAsyncTransport(config, network_transport=wire)
        async with AsyncClient(config, transport=transport) as client:
            await client.query({}, timeout=budget)

    asyncio.run(run())
    assert (
        calls
        == [{"connect": min(1.0, budget), "pool": budget, "read": budget, "write": budget}] * 2
    )


def test_sync_slow_response_expires_and_closes_before_retry() -> None:
    class Stream(httpx.SyncByteStream):
        closed = False
        yielded = 0

        def __iter__(self) -> Iterator[bytes]:
            for chunk in [b"{", b" ", b"}"]:
                time.sleep(0.04)
                self.yielded += 1
                yield chunk

        def close(self) -> None:
            self.closed = True

    stream = Stream()
    requests = 0

    def reply(_: httpx.Request) -> httpx.Response:
        nonlocal requests
        requests += 1
        if requests == 1:
            return httpx.Response(200, headers=HEADERS, stream=stream)
        return httpx.Response(200, headers=HEADERS, content=b"{}")

    transport = HttpxSyncTransport(_config(), network_transport=httpx.MockTransport(reply))
    with Client(_config(), transport=transport) as client:
        with pytest.raises(RequestTimeoutError):
            client.query({}, timeout=0.06)
        assert stream.closed and stream.yielded < 3 and requests == 1
        assert client.query({}) == {}
    assert requests == 2


def test_async_total_deadline_cancels_stream_and_releases_it() -> None:
    class Stream(httpx.AsyncByteStream):
        closed = False
        finished = False

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b"{"
            await asyncio.sleep(0.3)
            self.finished = True
            yield b"}"

        async def aclose(self) -> None:
            self.closed = True

    stream = Stream()

    async def run() -> None:
        wire = httpx.MockTransport(lambda _: httpx.Response(200, headers=HEADERS, stream=stream))
        transport = HttpxAsyncTransport(_config(), network_transport=wire)
        async with AsyncClient(_config(), transport=transport) as client:
            with pytest.raises(RequestTimeoutError):
                await client.query({}, timeout=0.05)
        assert stream.closed and not stream.finished

    asyncio.run(run())


def test_sync_iterator_expires_between_rows_of_last_page() -> None:
    wire = FakeSyncTransport(
        [_json_response({"rows": [1, 2], "continuation": None, "complete": True})]
    )
    with Client(_config(), transport=wire) as client:
        rows = client.iter_query_rows({}, total_timeout=0.1)
        assert next(rows) == 1
        time.sleep(0.12)
        with pytest.raises(RequestTimeoutError):
            next(rows)
    assert len(wire.requests) == 1


def test_async_iterator_expires_between_rows_of_last_page() -> None:
    async def run() -> None:
        wire = FakeAsyncTransport(
            [_json_response({"rows": [1, 2], "continuation": None, "complete": True})]
        )
        async with AsyncClient(_config(), transport=wire) as client:
            rows = client.iter_query_rows({}, total_timeout=0.1)
            assert await anext(rows) == 1
            await asyncio.sleep(0.12)
            with pytest.raises(RequestTimeoutError):
                await anext(rows)
        assert len(wire.requests) == 1

    asyncio.run(run())
