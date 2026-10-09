from __future__ import annotations

import asyncio
import copy
import json
from dataclasses import FrozenInstanceError
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from test_client import FakeAsyncTransport, FakeSyncTransport, _config, _json_response

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    InvalidRequestError,
    ProtocolError,
    ResponseTooLargeError,
    RetentionGenerationsRequest,
    RetentionReadRequest,
    ServerError,
    TransportRequest,
    TransportResponse,
)
from cogniviumdb._exact_json import load_exact_json
from cogniviumdb.retention import generations_endpoint, parse_health, parse_metadata, parse_page

CORPUS = json.loads(
    (Path(__file__).resolve().parents[2] / "contract/v1-retention-read.json").read_text()
)
MAX = (1 << 64) - 1


def test_shared_metadata_health_and_paths_are_exact() -> None:
    transport = FakeSyncTransport(
        [_json_response(CORPUS["metadata"]), _json_response(CORPUS["health"])]
    )
    with Client(_config(), transport=transport) as client:
        metadata = client.retention_generation(MAX)
        assert metadata.generation == metadata.target_seq == MAX
        assert client.retention_health().provider_config_bytes == MAX
        field = "generation"
        with pytest.raises(FrozenInstanceError):
            setattr(metadata, field, 1)
    for request, expected in zip(transport.requests, CORPUS["endpoints"][1:], strict=True):
        assert (
            urlsplit(request.url).path + "?" + urlsplit(request.url).query
            == expected["path_and_query"]
        )
        assert (
            request.method == "GET" and request.body is None and request.max_response_bytes == 2048
        )
        assert "idempotency-key" not in request.headers
    assert (
        generations_endpoint(RetentionGenerationsRequest()).path_and_query
        == CORPUS["endpoints"][0]["path_and_query"]
    )


def test_async_client_uses_exact_models_and_empty_filtered_cursor() -> None:
    async def run() -> None:
        transport = FakeAsyncTransport(
            [
                _json_response(CORPUS["metadata"]),
                _json_response(CORPUS["health"]),
                _json_response(CORPUS["empty_filtered_page"]),
            ]
        )
        async with AsyncClient(_config(), transport=transport) as client:
            assert (await client.retention_generation(MAX)).generation == MAX
            assert (await client.retention_health()).catalog_revision == MAX
            page = await client.retention_generations(RetentionGenerationsRequest(state="retired"))
            assert page.rows == () and page.continuation is not None
            assert json.loads(page.continuation)["revision"] == MAX
        assert len(transport.requests) == 3 and transport.closed

    asyncio.run(run())


def test_page_round_trip_preserves_token_and_empty_page_advances() -> None:
    request = RetentionGenerationsRequest(state="retired", maximum_examined=1)
    first = parse_page(CORPUS["empty_filtered_page"], request)
    assert first.continuation is not None
    next_request = RetentionGenerationsRequest(state="retired", continuation=first.continuation)
    query = parse_qs(urlsplit(generations_endpoint(next_request).path_and_query).query)
    assert query["continuation"] == [first.continuation]
    final = parse_page(
        {"rows": [], "revision": MAX, "examined": 0, "continuation": None}, next_request
    )
    assert final.continuation is None


@pytest.mark.parametrize(
    "field,value",
    [
        ("limit", 0),
        ("limit", 257),
        ("limit", True),
        ("limit", 1.0),
        ("maximum_examined", 0),
        ("maximum_examined", 4097),
        ("maximum_output_bytes", 2047),
        ("maximum_output_bytes", 131073),
        ("deadline_ms", 0),
        ("deadline_ms", 30001),
        ("state", "unknown"),
        ("continuation", " " * 513),
        ("continuation", "{}"),
    ],
)
def test_bad_requests_fail_before_transport(field: str, value: Any) -> None:
    transport = FakeSyncTransport([])
    client = Client(_config(), transport=transport)
    with pytest.raises(InvalidRequestError):
        client.retention_generations(RetentionGenerationsRequest(**{field: value}))
    assert transport.requests == []


@pytest.mark.parametrize("generation", [0, -1, True, 1.0, MAX + 1, None, "1"])
def test_bad_generation_and_deadline_fail_locally(generation: Any) -> None:
    client = Client(_config(), transport=FakeSyncTransport([]))
    with pytest.raises(InvalidRequestError):
        client.retention_generation(generation)
    with pytest.raises(InvalidRequestError):
        client.retention_health(RetentionReadRequest(deadline_ms=0))


@pytest.mark.parametrize(
    "raw",
    [
        b'{"a":1,"a":2}',
        b'{"a":1,"\\u0061":2}',
        b"-0",
        b"1.0",
        b"1e2",
        b"true false",
        b"18446744073709551616",
        b"NaN",
        b"01",
        b"[1,]",
        b"\xff",
        b"[" * 17 + b"0" + b"]" * 17,
        b"[" + b"0," * 16384 + b"0]",
    ],
)
def test_exact_json_rejects_ambiguous_or_unbounded_input(raw: bytes) -> None:
    with pytest.raises(ProtocolError):
        load_exact_json(raw)


@pytest.mark.parametrize(
    "field,value",
    [
        ("generation", 0),
        ("generation", True),
        ("target_seq", MAX + 1),
        ("state", None),
        ("has_failure", 1),
        ("artifact_bytes", -1),
        ("extra", "private"),
    ],
)
def test_closed_metadata_and_health_contract(field: str, value: Any) -> None:
    metadata = dict(CORPUS["metadata"], **{field: value})
    with pytest.raises(ProtocolError):
        parse_metadata(metadata)
    with pytest.raises(ProtocolError):
        parse_health(dict(CORPUS["health"], runtime_phase="unknown"))
    with pytest.raises(ProtocolError):
        parse_metadata(CORPUS["metadata"], 1)


@pytest.mark.parametrize(
    "mutation",
    [
        "revision",
        "filter",
        "version",
        "position",
        "epoch",
        "authentication",
        "zero_examined",
        "rows",
        "fields",
    ],
)
def test_cursor_and_page_invariants(mutation: str) -> None:
    page = copy.deepcopy(CORPUS["empty_filtered_page"])
    if mutation == "revision":
        page["continuation"]["revision"] -= 1
    elif mutation == "filter":
        page["continuation"]["state"] = None
    elif mutation == "version":
        page["continuation"]["version"] = 2
    elif mutation == "position":
        page["continuation"]["after_generation"] = 0
    elif mutation in ("epoch", "authentication"):
        page["continuation"]["catalog_epoch" if mutation == "epoch" else mutation] = [1]
    elif mutation == "zero_examined":
        page["examined"] = 0
    elif mutation == "rows":
        page["rows"] = [CORPUS["metadata"]]
    else:
        page["private"] = True
    with pytest.raises(ProtocolError):
        parse_page(page, RetentionGenerationsRequest(state="retired"))


def test_order_work_revision_and_epoch_cannot_change() -> None:
    metadata = dict(CORPUS["metadata"], generation=1)
    for rows, examined in (([metadata, metadata], 2), ([metadata], 0), ([metadata], 257)):
        with pytest.raises(ProtocolError):
            parse_page(
                {"rows": rows, "examined": examined, "revision": MAX, "continuation": None},
                RetentionGenerationsRequest(),
            )
    first = parse_page(CORPUS["empty_filtered_page"], RetentionGenerationsRequest(state="retired"))
    request = RetentionGenerationsRequest(state="retired", continuation=first.continuation)
    for variant in ("epoch", "revision", "position"):
        page = copy.deepcopy(CORPUS["empty_filtered_page"])
        page["continuation"]["after_generation"] = 8
        if variant == "epoch":
            page["continuation"]["catalog_epoch"][0] = 2
        elif variant == "revision":
            page["revision"] = page["continuation"]["revision"] = MAX - 1
        else:
            page["continuation"]["after_generation"] = 7
        with pytest.raises(ProtocolError):
            parse_page(page, request)


def test_limits_enforced_before_protocol_decode_for_custom_transport() -> None:
    for status in (200, 409):
        transport = FakeSyncTransport([TransportResponse(status, {}, b"x" * 2049)])
        client = Client(_config(), transport=transport)
        with pytest.raises(ResponseTooLargeError):
            client.retention_health()
        assert transport.requests[0].max_response_bytes == 2048
    config = ClientConfig(
        base_url="http://127.0.0.1:8080",
        bearer_token="secret-token",
        allow_insecure_loopback=True,
        max_response_bytes=32,
    )
    transport = FakeSyncTransport([_json_response(CORPUS["health"])])
    with pytest.raises(ResponseTooLargeError):
        Client(config, transport=transport).retention_health()
    assert transport.requests[0].max_response_bytes == 32


def test_server_cursor_error_is_not_retried_and_closed_client_rejects() -> None:
    transport = FakeSyncTransport([_json_response(CORPUS["cursor_error"], status=409)])
    client = Client(_config(), transport=transport)
    with pytest.raises(ServerError) as raised:
        client.retention_health()
    assert raised.value.code == "RETENTION_CATALOG_CURSOR" and not raised.value.retryable
    assert len(transport.requests) == 1
    client.close()
    with pytest.raises(InvalidRequestError):
        client.retention_health()


def test_async_cancellation_propagates_without_retry() -> None:
    class Blocked(FakeAsyncTransport):
        async def execute(self, request: TransportRequest) -> TransportResponse:
            self.requests.append(request)
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    async def run() -> None:
        transport = Blocked([])
        client = AsyncClient(_config(), transport=transport)
        task = asyncio.create_task(client.retention_health())
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert len(transport.requests) == 1
        await client.aclose()

    asyncio.run(run())


def test_full_budget_page_and_async_response_bound() -> None:
    rows = [dict(CORPUS["metadata"], generation=i) for i in range(1, 257)]
    value = {"rows": rows, "revision": MAX, "examined": 4096, "continuation": None}
    transport = FakeSyncTransport([_json_response(value)])
    page = Client(_config(), transport=transport).retention_generations(
        RetentionGenerationsRequest(limit=256, maximum_examined=4096, maximum_output_bytes=131072)
    )
    assert len(page.rows) == 256 and page.rows[-1].target_seq == MAX
    assert transport.requests[0].max_response_bytes == 131072

    async def run() -> None:
        transport = FakeAsyncTransport([TransportResponse(200, {}, b"x" * 2049)])
        async with AsyncClient(_config(), transport=transport) as client:
            with pytest.raises(ResponseTooLargeError):
                await client.retention_health()
        assert transport.requests[0].max_response_bytes == 2048

    asyncio.run(run())
