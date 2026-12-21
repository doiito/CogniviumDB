from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import grpc
import pytest

from cogniviumdb import (
    ClientConfig,
    GrpcServerError,
    InvalidRequestError,
    ProtocolError,
    RequestCancelledError,
    RequestTooLargeError,
    ResponseTooLargeError,
    TransportError,
)
from cogniviumdb.grpc_query import AsyncGrpcQueryClient, GrpcQueryClient

SAMPLE = json.loads(
    (Path(__file__).resolve().parents[2] / "contract/v1-sql.json").read_text(encoding="utf-8")
)


class Channel:
    def __init__(self, asynchronous: bool) -> None:
        self.asynchronous = asynchronous
        self.calls = 0
        self.error: grpc.RpcError | None = None
        self.payload = json.dumps(
            SAMPLE["response"], ensure_ascii=False, separators=(",", ":")
        ).encode()
        self.original = self.payload

    def unary_stream(self, *_args: Any, **_kwargs: Any) -> object:
        return object()

    def unary_unary(self, path: str, **kwargs: Any) -> Any:
        assert path == SAMPLE["rpc"]

        def execute(message: Any, **options: Any) -> Any:
            self.calls += 1
            assert json.loads(message.request_json) == SAMPLE["request"]
            assert kwargs["request_serializer"](message) == message.SerializeToString()
            assert message.SerializeToString().hex() == SAMPLE["request_proto_hex"]
            assert options["timeout"] == 1.0
            assert options["wait_for_ready"] is False
            assert options["compression"] == grpc.Compression.NoCompression
            assert options["metadata"] == (
                ("authorization", "Bearer reader-key"),
                ("x-cognivium-purpose", "research"),
                ("x-cognivium-workspace", "space-a"),
            )
            if self.error:
                raise self.error
            from cognivium.query.v1 import sql_pb2

            encoded = sql_pb2.SqlResult(result_json=self.payload).SerializeToString()
            if self.payload == self.original:
                assert encoded.hex() == SAMPLE["response_proto_hex"]
            return kwargs["response_deserializer"](encoded)

        async def later(message: Any, **options: Any) -> Any:
            return execute(message, **options)

        return later if self.asynchronous else execute

    def close(self, **kwargs: Any) -> Any:
        if self.asynchronous:
            return asyncio.sleep(0)
        return None


def test_grpc_sql_matches_the_http_contract(monkeypatch: Any) -> None:
    sync, other = Channel(False), Channel(True)
    monkeypatch.setattr(grpc, "secure_channel", lambda *a, **kw: sync)
    monkeypatch.setattr(grpc.aio, "secure_channel", lambda *a, **kw: other)
    config = ClientConfig("https://localhost:8443", "reader-key")
    options: dict[str, Any] = {"timeout": 1.0, "purpose": "research", "workspace": "space-a"}
    with GrpcQueryClient(config) as client:
        assert client.query_sql(SAMPLE["request"], **options) == SAMPLE["response"]
        for invalid in [0, -1.0, float("inf"), True]:
            with pytest.raises(InvalidRequestError):
                client.query_sql(SAMPLE["request"], timeout=invalid)
        bad_inputs: list[dict[str, object]] = [
            {"snapshot_seq": -1},
            {"valid_time": True},
            {"max_rows": 10001},
            {"max_rows": False},
            {"sql": float("nan")},
        ]
        for changes in bad_inputs:
            with pytest.raises(InvalidRequestError):
                client.query_sql({**SAMPLE["request"], **changes})
        with pytest.raises(InvalidRequestError):
            client.query_sql(SAMPLE["request"], purpose="secret\r\n")
        assert sync.calls == 1
        for response in [
            b'{"columns":[],"columns":[]}',
            b"\xff",
            b"NaN",
            json.dumps(dict(SAMPLE["response"], snapshot_seq=38)).encode(),
            json.dumps(dict(SAMPLE["response"], valid_time=0)).encode(),
            json.dumps(dict(SAMPLE["response"], retrieval={})).encode(),
            json.dumps(dict(SAMPLE["response"], rows=[[[], 1, 2]])).encode(),
            json.dumps(dict(SAMPLE["response"], rows=[[0]])).encode(),
            json.dumps(dict(SAMPLE["response"], rows=SAMPLE["response"]["rows"] * 2)).encode(),
            json.dumps(dict(SAMPLE["response"], snapshot_seq=False)).encode(),
        ]:
            sync.payload = response
            with pytest.raises(ProtocolError):
                client.query_sql(SAMPLE["request"], **options)

    async def run() -> None:
        async with AsyncGrpcQueryClient(config) as client:
            assert await client.query_sql(SAMPLE["request"], **options) == SAMPLE["response"]

    asyncio.run(run())
    assert other.calls == 1


def test_sql_local_limits_and_transport_errors(monkeypatch: Any) -> None:
    channel = Channel(False)
    monkeypatch.setattr(grpc, "secure_channel", lambda *a, **kw: channel)
    args = ("https://localhost:8443", "reader-key")
    options: dict[str, Any] = {"timeout": 1.0, "purpose": "research", "workspace": "space-a"}
    with (
        GrpcQueryClient(ClientConfig(*args, max_request_bytes=32)) as client,
        pytest.raises(RequestTooLargeError),
    ):
        client.query_sql(SAMPLE["request"], **options)
    with pytest.raises(TransportError):
        client.query_sql(SAMPLE["request"], **options)
    assert channel.calls == 0

    with GrpcQueryClient(ClientConfig(*args, max_response_bytes=32)) as client:
        with pytest.raises(ResponseTooLargeError):
            client.query_sql(SAMPLE["request"], **options)
        channel.error = grpc.RpcError()
        monkeypatch.setattr(channel.error, "code", lambda: grpc.StatusCode.CANCELLED, raising=False)
        with pytest.raises(RequestCancelledError):
            client.query_sql(SAMPLE["request"], **options)
        monkeypatch.setattr(channel.error, "code", lambda: grpc.StatusCode.RESOURCE_EXHAUSTED)
        monkeypatch.setattr(channel.error, "details", lambda: "reader-key SELECT", raising=False)
        with pytest.raises(GrpcServerError) as error:
            client.query_sql(SAMPLE["request"], **options)
        assert "reader-key" not in str(error.value) and "SELECT" not in repr(error.value)
        assert channel.calls == 3
