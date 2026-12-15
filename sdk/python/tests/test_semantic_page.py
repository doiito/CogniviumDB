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
    ProjectionRowsPageRequest,
    ProtocolError,
    SemanticDerivedPageRequest,
    TransportResponse,
)


def _contract() -> dict[str, Any]:
    path = Path(__file__).resolve().parents[2] / "contract" / "v1-semantic-pages.json"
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


def _derived(contract: dict[str, Any]) -> SemanticDerivedPageRequest:
    valid = contract["valid_derived"]
    return SemanticDerivedPageRequest(
        snapshot_seq=valid["snapshot_seq"],
        continuation=valid["continuation"],
        limit=valid["limit"],
        maximum_examined=valid["maximum_examined"],
        maximum_output_bytes=valid["maximum_output_bytes"],
        deadline_ms=valid["deadline_ms"],
    )


def _projection(contract: dict[str, Any]) -> ProjectionRowsPageRequest:
    valid = contract["valid_projection"]
    return ProjectionRowsPageRequest(
        generation=valid["generation"],
        continuation=valid["continuation"],
        limit=valid["limit"],
        maximum_examined=valid["maximum_examined"],
        maximum_output_bytes=valid["maximum_output_bytes"],
        deadline_ms=valid["deadline_ms"],
    )


def test_sync_semantic_pages_are_single_bounded_exact_gets() -> None:
    contract = _contract()
    valid = contract["valid_derived"]
    transport = FakeSyncTransport([_response(valid["body"])])
    request = _derived(contract)
    with Client(_config(), transport=transport) as client:
        page = client.semantic_derived_page(valid["document_id"], request)
    assert page.snapshot_seq == (1 << 64) - 1
    assert page.rows[0]["statement"]["future"]["large"] == 9_007_199_254_740_993
    assert page.rows[0]["statement"]["future"]["ratio"] == 1.25
    sent = transport.requests[0]
    assert sent.method == "GET" and sent.body is None
    assert sent.url.endswith(valid["path_and_query"])
    assert sent.max_response_bytes == request.maximum_output_bytes

    valid = contract["valid_projection"]
    transport = FakeSyncTransport([_response(valid["body"])])
    with Client(_config(), transport=transport) as client:
        projection = client.projection_rows_page(valid["projection_set_id"], _projection(contract))
    assert projection.snapshot_seq == (1 << 64) - 1
    assert projection.generation == (1 << 64) - 1
    assert transport.requests[0].url.endswith(valid["path_and_query"])


def test_async_semantic_pages_use_the_same_contract() -> None:
    async def run() -> None:
        contract = _contract()
        valid = contract["valid_derived"]
        transport = FakeAsyncTransport([_response(valid["body"])])
        async with AsyncClient(_config(), transport=transport) as client:
            page = await client.semantic_derived_page(valid["document_id"], _derived(contract))
        assert page.examined == 3
        assert len(transport.requests) == 1 and transport.closed

    asyncio.run(run())


@pytest.mark.parametrize(
    "change",
    [
        {"continuation": ""},
        {"continuation": "bad="},
        {"limit": 0},
        {"limit": 65},
        {"maximum_examined": 0},
        {"maximum_examined": 65_537},
        {"maximum_output_bytes": 2047},
        {"deadline_ms": 30_001},
        {"snapshot_seq": True},
    ],
)
def test_invalid_semantic_page_request_never_uses_transport(change: dict[str, Any]) -> None:
    transport = FakeSyncTransport([])
    with Client(_config(), transport=transport) as client, pytest.raises(InvalidRequestError):
        client.semantic_derived_page("document", replace(SemanticDerivedPageRequest(), **change))
    assert transport.requests == []


def test_all_shared_invalid_semantic_page_responses_fail_closed() -> None:
    contract = _contract()
    for case in contract["invalid_responses"]:
        transport = FakeSyncTransport([_response(case["body"])])
        with Client(_config(), transport=transport) as client, pytest.raises(ProtocolError):
            if case["kind"] == "derived":
                client.semantic_derived_page(
                    contract["valid_derived"]["document_id"], _derived(contract)
                )
            else:
                client.projection_rows_page(
                    contract["valid_projection"]["projection_set_id"], _projection(contract)
                )
        assert len(transport.requests) == 1, case["name"]
