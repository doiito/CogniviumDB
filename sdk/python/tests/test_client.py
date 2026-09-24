from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pytest

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    InvalidRequestError,
    ProtocolError,
    RequestOptions,
    RequestTooLargeError,
    SemanticExport,
    ServerError,
    TransportRequest,
    TransportResponse,
)
from cogniviumdb.endpoint import QUERY


def _json_response(value: object, *, status: int = 200) -> TransportResponse:
    return TransportResponse(
        status=status,
        headers={
            "content-type": "application/json; charset=utf-8",
            "x-cognivium-protocol-version": "1",
            "x-request-id": "request-1",
        },
        body=json.dumps(value, ensure_ascii=False).encode(),
    )


class FakeSyncTransport:
    def __init__(self, responses: list[TransportResponse]) -> None:
        self.responses = responses
        self.requests: list[TransportRequest] = []
        self.closed = False

    def execute(self, request: TransportRequest) -> TransportResponse:
        self.requests.append(request)
        return self.responses.pop(0)

    def close(self) -> None:
        self.closed = True


class FakeAsyncTransport:
    def __init__(self, responses: list[TransportResponse]) -> None:
        self.responses = responses
        self.requests: list[TransportRequest] = []
        self.closed = False

    async def execute(self, request: TransportRequest) -> TransportResponse:
        self.requests.append(request)
        return self.responses.pop(0)

    async def aclose(self) -> None:
        self.closed = True


def _config(**values: Any) -> ClientConfig:
    return ClientConfig(
        "http://127.0.0.1:8080",
        "secret-token",
        allow_insecure_loopback=True,
        **values,
    )


def test_sync_client_headers_bounds_close_and_redaction() -> None:
    transport = FakeSyncTransport([_json_response({"commit_seq": 1})])
    client = Client(_config(), transport=transport)
    result = client.ingest({"subject": "entity:a"}, idempotency_key="ingest-1", timeout=1.0)
    assert result == {"commit_seq": 1}
    request = transport.requests[0]
    assert request.method == "POST"
    assert request.headers["authorization"] == "Bearer secret-token"
    assert request.headers["idempotency-key"] == "ingest-1"
    assert request.headers["x-cognivium-protocol-version"] == "1"
    assert "secret-token" not in repr(request)
    assert "secret-token" not in repr(client)
    client.close()
    assert transport.closed
    with pytest.raises(InvalidRequestError):
        client.query({"cypher": "RETURN 1"})

    small = Client(_config(max_request_bytes=8), transport=FakeSyncTransport([]))
    with pytest.raises(RequestTooLargeError):
        small.query({"cypher": "RETURN 1"})
    with pytest.raises(InvalidRequestError):
        Client(_config(), transport=FakeSyncTransport([])).execute(QUERY)
    with pytest.raises(InvalidRequestError):
        Client(_config(), transport=FakeSyncTransport([])).query({"value": float("nan")})


def test_server_error_preserves_unknown_fields_without_rendering_message() -> None:
    golden_path = Path(__file__).resolve().parents[2] / "contract" / "v1-golden.json"
    golden: Mapping[str, Any] = json.loads(golden_path.read_text(encoding="utf-8"))
    failure = golden["server_error"]
    transport = FakeSyncTransport([_json_response(failure["body"], status=failure["status"])])
    client = Client(_config(), transport=transport)
    with pytest.raises(ServerError) as caught:
        client.query({"cypher": "RETURN 1"})
    error = caught.value
    assert error.code == "STORAGE_BACKPRESSURE"
    assert error.retryable
    assert error.details == {"class": "interactive"}
    assert error.raw["future_field"] == "must be preserved in raw body"
    assert "设备繁忙" not in str(error)
    assert "future_field" not in repr(error)


def test_protocol_and_binary_export_proofs_are_fail_closed() -> None:
    missing_version = TransportResponse(200, {"content-type": "application/json"}, b"{}")
    with pytest.raises(ProtocolError):
        Client(_config(), transport=FakeSyncTransport([missing_version])).query(
            {"cypher": "RETURN 1"}
        )

    body = b"<urn:a> <urn:b> <urn:c> .\n"
    headers = {
        "content-type": "application/n-quads",
        "content-length": str(len(body)),
        "x-cognivium-protocol-version": "1",
        "x-cognivium-export-profile": "safe-v1",
        "x-cognivium-dataset-digest": "blake3:dataset",
        "x-cognivium-content-digest": "blake3:content",
        "x-cognivium-context-hash": "blake3:context",
        "x-cognivium-document-version": "2",
        "x-cognivium-snapshot-seq": "7",
        "x-cognivium-context-generation": "3",
    }
    transport = FakeSyncTransport([TransportResponse(200, headers, body)])
    export = Client(_config(), transport=transport).semantic_export("document/a", format="n_quads")
    assert isinstance(export, SemanticExport)
    assert export.content == body
    assert export.snapshot_seq == 7
    assert "document%2Fa" in transport.requests[0].url

    damaged = dict(headers)
    damaged["content-length"] = str(len(body) + 1)
    with pytest.raises(ProtocolError):
        Client(
            _config(), transport=FakeSyncTransport([TransportResponse(200, damaged, body)])
        ).semantic_export("document/a", format="n_quads")


def test_sync_query_iterator_is_bounded_and_uses_opaque_continuation() -> None:
    continuation = "00000000-0000-0000-0000-000000000001"
    transport = FakeSyncTransport(
        [
            _json_response(
                {"rows": [{"id": "a"}], "continuation": continuation, "complete": False}
            ),
            _json_response({"rows": [{"id": "b"}], "continuation": None, "complete": True}),
        ]
    )
    client = Client(_config(), transport=transport)
    rows = list(
        client.iter_query_rows(
            {"cypher": "MATCH (c:Claim) RETURN c.id LIMIT 2"},
            page_rows=1,
            max_pages=2,
            max_rows=2,
        )
    )
    assert rows == [{"id": "a"}, {"id": "b"}]
    first = json.loads((transport.requests[0].body or b"").decode())
    second = json.loads((transport.requests[1].body or b"").decode())
    assert first["page_rows"] == 1
    assert second == {"continuation": continuation}

    repeated = FakeSyncTransport(
        [
            _json_response({"rows": [], "continuation": continuation, "complete": False}),
            _json_response({"rows": [], "continuation": continuation, "complete": False}),
        ]
    )
    with pytest.raises(ProtocolError):
        list(
            Client(_config(), transport=repeated).iter_query_rows(
                {"cypher": "RETURN 1"}, max_pages=2
            )
        )

    with pytest.raises(InvalidRequestError):
        list(
            Client(_config(), transport=FakeSyncTransport([])).iter_query_rows({}, total_timeout=0)
        )


def test_async_client_uses_the_same_contract_and_closes() -> None:
    async def scenario() -> None:
        transport = FakeAsyncTransport([_json_response({"facts": []})])
        async with AsyncClient(_config(), transport=transport) as client:
            value = await client.graph_rag(
                query="disk pressure", max_candidates=25, mode="best_effort"
            )
            assert value == {"facts": []}
            request_body = json.loads((transport.requests[0].body or b"").decode())
            assert request_body["mode"] == "best_effort"
            assert request_body["max_candidates"] == 25
        assert transport.closed

        continuation = "00000000-0000-0000-0000-000000000002"
        pages = FakeAsyncTransport(
            [
                _json_response({"rows": [1], "continuation": continuation, "complete": False}),
                _json_response({"rows": [2], "continuation": None, "complete": True}),
            ]
        )
        async with AsyncClient(_config(), transport=pages) as client:
            rows = [
                row
                async for row in client.iter_query_rows(
                    {"cypher": "RETURN 1"}, page_rows=1, max_pages=2, max_rows=2
                )
            ]
            assert rows == [1, 2]

    asyncio.run(scenario())


def test_request_options_redacts_approval_credential() -> None:
    options = RequestOptions(approval_bearer_token="approval-secret")
    assert "approval-secret" not in repr(options)
    assert "[REDACTED]" in repr(options)
