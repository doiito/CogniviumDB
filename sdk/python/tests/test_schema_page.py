from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from test_client import FakeAsyncTransport, FakeSyncTransport, _config

from cogniviumdb import (
    AsyncClient,
    Client,
    InvalidRequestError,
    ProtocolError,
    SchemaPageRequest,
    TransportResponse,
)


def _contract() -> dict[str, Any]:
    path = Path(__file__).resolve().parents[2] / "contract" / "v1-schema-pages.json"
    value: Any = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(value, dict)
    return value


def _response(body: str) -> TransportResponse:
    return TransportResponse(
        status=200,
        headers={
            "content-type": "application/json",
            "x-cognivium-protocol-version": "1",
        },
        body=body.encode(),
    )


def _request(contract: dict[str, Any]) -> SchemaPageRequest:
    valid = contract["valid_context"]
    return SchemaPageRequest(
        continuation=valid["continuation"],
        limit=valid["limit"],
        maximum_output_bytes=valid["maximum_output_bytes"],
        deadline_ms=valid["deadline_ms"],
    )


def test_sync_schema_page_is_single_bounded_authenticated_get() -> None:
    contract = _contract()
    request = _request(contract)
    transport = FakeSyncTransport([_response(contract["valid_context"]["body"])])
    with Client(_config(), transport=transport) as client:
        page = client.context_page(request)
    assert page.revision == (1 << 64) - 1
    assert page.rows[0]["future"]["large"] == 9_007_199_254_740_993
    assert page.rows[0]["future"]["ratio"] == 1.25
    assert page.continuation == "Ab_-09"
    assert len(transport.requests) == 1
    sent = transport.requests[0]
    assert sent.method == "GET" and sent.body is None
    assert sent.url.endswith(contract["valid_context"]["path_and_query"])
    assert sent.max_response_bytes == request.maximum_output_bytes
    assert "idempotency-key" not in sent.headers and "content-type" not in sent.headers


def test_async_schema_page_uses_the_same_contract() -> None:
    async def run() -> None:
        contract = _contract()
        transport = FakeAsyncTransport([_response(contract["valid_context"]["body"])])
        async with AsyncClient(_config(), transport=transport) as client:
            page = await client.schema_page("context", _request(contract))
        assert page.examined == 2
        assert len(transport.requests) == 1 and transport.closed

    asyncio.run(run())


def test_four_catalog_convenience_methods_validate_their_native_identity() -> None:
    cases = (
        ("context_page", "content_hash", ""),
        ("shape_set_page", "shape_set_id", ',"generation":1'),
        ("ontology_page", "ontology_id", ',"generation":1'),
        ("projection_set_page", "projection_set_id", ',"generation":1'),
    )
    for method, field, generation in cases:
        body = (
            f'{{"rows":[{{"{field}":"a"{generation}}}],'
            '"revision":1,"examined":1,"continuation":null}'
        )
        transport = FakeSyncTransport([_response(body)])
        with Client(_config(), transport=transport) as client:
            page = getattr(client, method)(SchemaPageRequest(maximum_output_bytes=2048))
        assert page.rows[0][field] == "a"


def test_client_response_cap_can_tighten_the_schema_page_cap() -> None:
    contract = _contract()
    transport = FakeSyncTransport([_response(contract["valid_context"]["body"])])
    with Client(_config(max_response_bytes=2048), transport=transport) as client:
        client.context_page(_request(contract))
    assert transport.requests[0].max_response_bytes == 2048


@pytest.mark.parametrize(
    "change",
    [
        {"continuation": ""},
        {"continuation": "not+padded="},
        {"limit": 0},
        {"limit": 65},
        {"limit": True},
        {"maximum_output_bytes": 2047},
        {"maximum_output_bytes": 16 * 1024 * 1024 + 1},
        {"deadline_ms": 0},
        {"deadline_ms": 30001},
    ],
)
def test_invalid_schema_page_request_never_uses_transport(change: dict[str, Any]) -> None:
    transport = FakeSyncTransport([])
    with Client(_config(), transport=transport) as client, pytest.raises(InvalidRequestError):
        client.context_page(replace(SchemaPageRequest(), **change))
    assert transport.requests == []


def test_unknown_kind_and_ambiguous_or_invalid_responses_fail_closed() -> None:
    contract = _contract()
    request = _request(contract)
    with (
        Client(_config(), transport=FakeSyncTransport([])) as client,
        pytest.raises(InvalidRequestError),
    ):
        client.schema_page("future", request)  # type: ignore[arg-type]
    for case in contract["invalid_responses"]:
        transport = FakeSyncTransport([_response(case["body"])])
        with Client(_config(), transport=transport) as client, pytest.raises(ProtocolError):
            client.context_page(request)
        assert len(transport.requests) == 1, case["name"]


def test_page_preserves_wide_extensions_and_unicode_keys() -> None:
    row = {"content_hash": "ctx", "future": {"扩展🙂": [0] * 65_536}}
    body = {"rows": [row], "revision": 1, "examined": 1, "continuation": None}
    transport = FakeSyncTransport([_response(json.dumps(body))])
    with Client(_config(), transport=transport) as client:
        page = client.context_page(SchemaPageRequest())
    assert page.rows == (row,)


@pytest.mark.parametrize("invalid", [chr(0xD800), chr(0xDFFF)])
def test_page_rejects_unpaired_surrogate_in_nested_key(invalid: str) -> None:
    row = {"content_hash": "ctx", "future": [{"valid": {invalid: 1}}]}
    body = {"rows": [row], "revision": 1, "examined": 1, "continuation": None}
    transport = FakeSyncTransport([_response(json.dumps(body))])
    with Client(_config(), transport=transport) as client, pytest.raises(ProtocolError):
        client.context_page(SchemaPageRequest())


def test_general_page_tree_exact_depth_and_node_limits() -> None:
    from cogniviumdb.schema_page import _load_general_json

    body = b'{"a":[0,0],"b":[]}'
    assert _load_general_json(body, max_bytes=len(body), max_nodes=5, max_depth=3) == {
        "a": [0, 0],
        "b": [],
    }
    for nodes, depth in ((4, 3), (5, 2)):
        with pytest.raises(ProtocolError):
            _load_general_json(body, max_bytes=len(body), max_nodes=nodes, max_depth=depth)
    assert _load_general_json(b"[]", max_bytes=2, max_nodes=1, max_depth=1) == []
