from __future__ import annotations

import asyncio
import copy
import json
from dataclasses import replace
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from test_client import FakeAsyncTransport, FakeSyncTransport, _config, _json_response

from cogniviumdb import (
    AsyncClient,
    Client,
    InvalidRequestError,
    ProtocolError,
    QueryAuditReadRequest,
    ResponseTooLargeError,
    TransportResponse,
)
from cogniviumdb._exact_json import load_exact_json

MAX_U64 = (1 << 64) - 1


def _valid_page() -> dict[str, Any]:
    digest = [0] * 32
    digest[0] = 1
    return {
        "through_seq": 11,
        "entries": [
            {
                "audit": {
                    "id": "query-audit:0123456789abcdef0123456789abcdef:0",
                    "tenant_id": "tenant-a",
                    "action": "query_page_prepared",
                    "subject": "reader",
                    "object_ids": [],
                    "outcome": "committed",
                    "timestamp": -100,
                    "commit_seq": 11,
                },
                "page": {
                    "execution_id": "0123456789abcdef0123456789abcdef",
                    "page_ordinal": 0,
                    "identity_digest": digest,
                    "rule_stamp": {"generation": 1, "digest": digest},
                    "authorization_digest": digest,
                    "plan_digest": digest,
                    "snapshot_seq": 9,
                    "request_digest": digest,
                    "publication": "materialized_page",
                    "row_count": 1,
                    "result_digest": digest,
                },
            }
        ],
        "next_after_seq": 11,
    }


def _request() -> QueryAuditReadRequest:
    return QueryAuditReadRequest(
        through_seq=11, after_seq=10, max_rows=2, max_materialized_bytes=65536
    )


def _raw_response(body: bytes) -> TransportResponse:
    return TransportResponse(
        status=200,
        headers={"content-type": "application/json", "x-cognivium-protocol-version": "1"},
        body=body,
    )


def test_sync_audit_read_is_authenticated_bounded_get_and_empty_terminal() -> None:
    transport = FakeSyncTransport(
        [
            _json_response(_valid_page()),
            _json_response(
                {
                    "through_seq": 11,
                    "entries": [],
                    "next_after_seq": None,
                }
            ),
        ]
    )
    with Client(_config(), transport=transport) as client:
        first = client.query_audit_history(_request(), "tenant-a")
        assert first.through_seq == first.next_after_seq == 11
        assert first.entries[0].audit.timestamp == -100
        assert first.entries[0].page.rule_stamp.generation == 1
        terminal = client.query_audit_history(replace(_request(), after_seq=11), "tenant-a")
        assert terminal.entries == () and terminal.next_after_seq is None
    sent = transport.requests[0]
    assert sent.method == "GET" and sent.body is None
    assert sent.headers["authorization"] == "Bearer secret-token"
    assert "idempotency-key" not in sent.headers and "content-type" not in sent.headers
    assert sent.max_response_bytes == _config().max_response_bytes
    assert urlsplit(sent.url).path == "/v1/audit/query-pages"
    assert parse_qs(urlsplit(sent.url).query) == {
        "after_seq": ["10"],
        "max_rows": ["2"],
        "max_materialized_bytes": ["65536"],
        "deadline_ms": ["30000"],
        "through_seq": ["11"],
    }


def test_async_audit_read_shares_the_same_validation() -> None:
    async def run() -> None:
        transport = FakeAsyncTransport([_json_response(_valid_page())])
        async with AsyncClient(_config(), transport=transport) as client:
            page = await client.query_audit_history(_request(), "tenant-a")
            assert page.entries[0].audit.commit_seq == 11
        assert len(transport.requests) == 1 and transport.closed

    asyncio.run(run())


@pytest.mark.parametrize(
    "change",
    [
        {"max_rows": 0},
        {"max_rows": 257},
        {"max_rows": True},
        {"max_materialized_bytes": 0},
        {"max_materialized_bytes": 16 * 1024 * 1024 + 1},
        {"deadline_ms": 0},
        {"deadline_ms": 30001},
        {"after_seq": 12},
        {"after_seq": -1},
        {"after_seq": 1.0},
        {"through_seq": MAX_U64 + 1},
    ],
)
def test_bad_audit_request_never_uses_transport(change: dict[str, Any]) -> None:
    transport = FakeSyncTransport([])
    with Client(_config(), transport=transport) as client:
        with pytest.raises(InvalidRequestError):
            client.query_audit_history(replace(_request(), **change), "tenant-a")
        with pytest.raises(InvalidRequestError):
            client.query_audit_history(_request(), "")
    assert transport.requests == []


def test_ambiguous_or_forged_audit_responses_fail_closed() -> None:
    valid = _valid_page()
    encoded = json.dumps(valid, separators=(",", ":")).encode()
    cases: dict[str, bytes] = {
        "duplicate key": encoded.replace(b'"through_seq":11', b'"through_seq":11,"through_seq":11'),
        "unknown key": encoded.replace(b'"through_seq":11', b'"through_seq":11,"unknown":1'),
        "float": encoded.replace(b'"commit_seq":11', b'"commit_seq":11.0'),
        "overflow": encoded.replace(b'"commit_seq":11', b'"commit_seq":18446744073709551616'),
        "truncated": encoded[:-1],
        "surrogate": encoded.replace(b'"subject":"reader"', b'"subject":"\\ud800"'),
    }

    def changed(name: str, edit: Any) -> None:
        body = copy.deepcopy(valid)
        edit(body)
        cases[name] = json.dumps(body).encode()

    changed("wrong head", lambda body: body.__setitem__("through_seq", 12))
    changed(
        "wrong tenant",
        lambda body: body["entries"][0]["audit"].__setitem__("tenant_id", "tenant-b"),
    )
    changed("wrong id", lambda body: body["entries"][0]["audit"].__setitem__("id", "forged"))
    changed("hook", lambda body: body["entries"][0]["audit"].__setitem__("hook", {}))
    changed("bad digest", lambda body: body["entries"][0]["page"].__setitem__("result_digest", [1]))
    changed("snapshot", lambda body: body["entries"][0]["page"].__setitem__("snapshot_seq", 11))
    changed("cursor", lambda body: body.__setitem__("next_after_seq", 10))
    changed("duplicate row", lambda body: body["entries"].append(body["entries"][0]))
    for name, raw in cases.items():
        transport = FakeSyncTransport([_raw_response(raw)])
        with Client(_config(), transport=transport) as client, pytest.raises(ProtocolError):
            client.query_audit_history(_request(), "tenant-a")
        assert len(transport.requests) == 1, name


def test_exact_u64_and_response_cap() -> None:
    body = _valid_page()
    body["through_seq"] = body["next_after_seq"] = MAX_U64
    body["entries"][0]["audit"]["commit_seq"] = MAX_U64
    request = replace(_request(), through_seq=MAX_U64, after_seq=MAX_U64 - 1)
    transport = FakeSyncTransport([_json_response(body)])
    with Client(_config(), transport=transport) as client:
        page = client.query_audit_history(request, "tenant-a")
        assert page.entries[0].audit.commit_seq == MAX_U64
    with pytest.raises(ProtocolError):
        load_exact_json(b'{"timestamp":-1}')
    small = FakeSyncTransport([_json_response(_valid_page())])
    with (
        Client(_config(max_response_bytes=256), transport=small) as client,
        pytest.raises(ResponseTooLargeError),
    ):
        client.query_audit_history(_request(), "tenant-a")
