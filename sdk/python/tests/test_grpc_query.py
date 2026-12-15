from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Iterator, Sequence
from typing import Any, cast

import grpc
import pytest

from cognivium.query.v1 import query_pb2
from cogniviumdb import ClientConfig
from cogniviumdb.errors import GrpcServerError, ResponseTooLargeError
from cogniviumdb.grpc_query import AsyncGrpcQueryClient, GrpcQueryClient


def _page(rows: list[object], *, complete: bool, continuation: str | None) -> query_pb2.QueryPage:
    return query_pb2.QueryPage(
        page_json=json.dumps(
            {"rows": rows, "complete": complete, "continuation": continuation},
            separators=(",", ":"),
        ).encode("utf-8")
    )


class _SyncCall(Iterator[query_pb2.QueryPage]):
    def __init__(self, pages: Sequence[query_pb2.QueryPage]) -> None:
        self._pages = iter(pages)
        self.cancelled = False

    def __iter__(self) -> _SyncCall:
        return self

    def __next__(self) -> query_pb2.QueryPage:
        return next(self._pages)

    def cancel(self) -> bool:
        self.cancelled = True
        return True


class _SyncUnary:
    def __init__(self, call: _SyncCall) -> None:
        self.call = call
        self.request: query_pb2.StreamPagesRequest | None = None
        self.metadata: Sequence[tuple[str, str]] = ()
        self.timeout = 0.0

    def __call__(
        self,
        request: query_pb2.StreamPagesRequest,
        *,
        timeout: float,
        metadata: Sequence[tuple[str, str]],
        wait_for_ready: bool,
        compression: grpc.Compression,
    ) -> _SyncCall:
        assert not wait_for_ready
        assert compression is grpc.Compression.NoCompression
        self.request = request
        self.metadata = metadata
        self.timeout = timeout
        return self.call


class _SyncChannel:
    def __init__(self, unary: _SyncUnary) -> None:
        self.unary = unary
        self.closed = False

    def unary_stream(self, *_args: object, **_kwargs: object) -> _SyncUnary:
        return self.unary

    def close(self) -> None:
        self.closed = True


class _AsyncCall(AsyncIterator[query_pb2.QueryPage]):
    def __init__(self, pages: Sequence[query_pb2.QueryPage]) -> None:
        self._pages = iter(pages)
        self.cancelled = False

    def __aiter__(self) -> _AsyncCall:
        return self

    async def __anext__(self) -> query_pb2.QueryPage:
        try:
            return next(self._pages)
        except StopIteration:
            raise StopAsyncIteration from None

    def cancel(self) -> bool:
        self.cancelled = True
        return True


class _AsyncCallWithSeparateIterator:
    def __init__(self, pages: Sequence[query_pb2.QueryPage]) -> None:
        self.iterator = _AsyncCall(pages)
        self.cancelled = False

    def __aiter__(self) -> AsyncIterator[query_pb2.QueryPage]:
        return self.iterator

    def cancel(self) -> bool:
        self.cancelled = True
        return True


class _AsyncUnary:
    def __init__(self, call: _AsyncCall | _AsyncCallWithSeparateIterator) -> None:
        self.call = call

    def __call__(
        self, *_args: object, **_kwargs: object
    ) -> _AsyncCall | _AsyncCallWithSeparateIterator:
        return self.call


class _AsyncChannel:
    def __init__(self, unary: _AsyncUnary) -> None:
        self.unary = unary
        self.closed = False

    def unary_stream(self, *_args: object, **_kwargs: object) -> _AsyncUnary:
        return self.unary

    async def close(self, grace: float | None = None) -> None:
        assert grace == 0.0
        self.closed = True


class _ResourceError:
    def code(self) -> grpc.StatusCode:
        return grpc.StatusCode.RESOURCE_EXHAUSTED

    def details(self) -> str:
        return "QUERY_WIRE_MEMORY"

    def debug_error_string(self) -> str:
        return "bearer-secret private-key-secret"


def _config() -> ClientConfig:
    return ClientConfig(base_url="https://localhost:8443", bearer_token="reader-key")


def test_sync_grpc_stream_uses_fixed_metadata_and_bounded_pages(monkeypatch: Any) -> None:
    call = _SyncCall(
        [
            _page([{"id": "resource-a"}], complete=False, continuation="next"),
            _page([{"id": "resource-b"}], complete=True, continuation=None),
        ]
    )
    unary = _SyncUnary(call)
    channel = _SyncChannel(unary)
    captured: dict[str, object] = {}

    def secure_channel(
        target: str,
        _credentials: grpc.ChannelCredentials,
        *,
        options: Sequence[tuple[str, int]],
        compression: grpc.Compression,
    ) -> _SyncChannel:
        captured.update(target=target, options=options, compression=compression)
        return channel

    monkeypatch.setattr(grpc, "secure_channel", secure_channel)
    client = GrpcQueryClient(_config())
    with client.stream_pages(
        {"cypher": "MATCH (r:Resource) RETURN r.id", "deadline_ms": 1000},
        purpose="research",
        workspace="space-a",
        page_rows=1,
        execution="materialized",
    ) as stream:
        pages = list(stream)
    client.close()

    assert captured["target"] == "localhost:8443"
    assert captured["compression"] is grpc.Compression.NoCompression
    options = cast(Sequence[tuple[str, int]], captured["options"])
    assert ("grpc.enable_retries", 0) in options
    assert unary.request is not None
    assert unary.request.page_rows == 1
    assert unary.request.execution == query_pb2.StreamPagesRequest.MATERIALIZED
    assert json.loads(unary.request.query_json) == {
        "cypher": "MATCH (r:Resource) RETURN r.id",
        "deadline_ms": 1000,
    }
    assert unary.metadata == (
        ("authorization", "Bearer reader-key"),
        ("x-cognivium-purpose", "research"),
        ("x-cognivium-workspace", "space-a"),
    )
    assert [page.rows for page in pages] == [
        [{"id": "resource-a"}],
        [{"id": "resource-b"}],
    ]
    assert channel.closed
    assert "reader-key" not in repr(client)


def test_sync_grpc_stream_cancels_before_reporting_cumulative_limit(monkeypatch: Any) -> None:
    call = _SyncCall([_page([{"id": "resource-a"}], complete=True, continuation=None)])
    channel = _SyncChannel(_SyncUnary(call))
    monkeypatch.setattr(grpc, "secure_channel", lambda *_args, **_kwargs: channel)
    client = GrpcQueryClient(_config())
    stream = client.stream_pages(
        {"cypher": "MATCH (r:Resource) RETURN r.id", "deadline_ms": 1000},
        max_stream_bytes=1,
    )
    with pytest.raises(ResponseTooLargeError):
        next(stream)
    assert call.cancelled
    client.close()


def test_grpc_server_error_is_low_cardinality_and_redacted() -> None:
    error = GrpcServerError.from_rpc_error(_ResourceError())
    assert error.status == "RESOURCE_EXHAUSTED"
    assert error.resource_code == "QUERY_WIRE_MEMORY"
    assert error.retryable
    assert "bearer-secret" not in repr(error)
    assert "private-key-secret" not in str(error)


def test_async_grpc_stream_explicit_close_propagates_cancel(monkeypatch: Any) -> None:
    async def run() -> None:
        call = _AsyncCallWithSeparateIterator(
            [
                _page([{"id": "resource-a"}], complete=False, continuation="next"),
                _page([{"id": "resource-b"}], complete=True, continuation=None),
            ]
        )
        channel = _AsyncChannel(_AsyncUnary(call))
        monkeypatch.setattr(grpc.aio, "secure_channel", lambda *_args, **_kwargs: channel)
        client = AsyncGrpcQueryClient(_config())
        stream = client.stream_pages(
            {"cypher": "MATCH (r:Resource) RETURN r.id", "deadline_ms": 1000},
            purpose="research",
            workspace="space-a",
            page_rows=1,
            execution="auto",
        )
        first = await stream.__anext__()
        assert first.rows == [{"id": "resource-a"}]
        await stream.aclose()
        assert call.cancelled
        await client.aclose()
        assert channel.closed

    asyncio.run(run())
