from __future__ import annotations

import asyncio
import json
from dataclasses import FrozenInstanceError, asdict, fields, replace
from functools import partial
from pathlib import Path
from typing import Any, cast

import pytest
from test_client import FakeAsyncTransport, FakeSyncTransport, _config, _json_response
from test_retention_write import invoke

import cogniviumdb
from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    InvalidRequestError,
    ProtocolError,
    RequestTimeoutError,
    RequestTooLargeError,
    ResponseTooLargeError,
    RetentionInspectionLimits,
    RetentionScrubRequest,
    ServerError,
    TransportRequest,
    TransportResponse,
)
from cogniviumdb.retention_scrub import scrub_command

MAX = (1 << 64) - 1
CORPUS = json.loads(
    (Path(__file__).resolve().parents[2] / "contract/v1-retention-scrub.json").read_text()
)


def call(sdk: Any, generation: Any = MAX, request: Any = None, timeout: Any = None) -> Any:
    return sdk.scrub_retention_generation(generation, request, timeout=timeout)


def forbidden(sdk: Any, extra: dict[str, str]) -> Any:
    return sdk.scrub_retention_generation(MAX, **extra)


@pytest.mark.parametrize("client", [cogniviumdb.Client, cogniviumdb.AsyncClient])
def test_scrub_public_surface(client: type) -> None:
    assert hasattr(client, "scrub_retention_generation")
    assert hasattr(cogniviumdb, "RetentionInspectionLimits")
    assert hasattr(cogniviumdb, "RetentionScrubRequest")
    assert hasattr(cogniviumdb, "RetentionScrubResponse")


@pytest.mark.parametrize("async_mode", [False, True])
def test_exact_default_wire_single_fresh_call_and_frozen_proof(async_mode: bool) -> None:
    for state in ("ready", "active", "retired"):
        receipt, requests = invoke(
            async_mode, [_json_response(dict(CORPUS["response"], state=state))], call
        )
        assert receipt.generation == receipt.base_seq == receipt.catalog_revision == MAX
        assert receipt.state == state and receipt.scope == "base_artifact" and receipt.full_artifact
        assert receipt.device_write_bytes == 0
        assert len(requests) == 1
        sent = requests[0]
        assert sent.url.endswith(f"/v1/retention/generations/{MAX}/scrub")
        assert sent.method == "POST" and "?" not in sent.url
        assert "idempotency-key" not in sent.headers
        assert "x-cognivium-approval-authorization" not in sent.headers
        assert sent.timeout == 30 and sent.max_response_bytes == 4096
        assert json.loads(sent.body or b"") == CORPUS["request"]
        assert "secret-token" not in repr(sent)
        with pytest.raises(FrozenInstanceError):
            receipt.full_artifact = False
    body = RetentionScrubRequest()
    assert asdict(body) == CORPUS["request"]
    for item, name in ((body, "limits"), (body.limits, "deadline_ms")):
        with pytest.raises(FrozenInstanceError):
            setattr(item, name, 0)


@pytest.mark.parametrize("async_mode", [False, True])
def test_each_invocation_reaches_transport_and_tightened_timeout_keeps_deadline(
    async_mode: bool,
) -> None:
    transport: Any = (FakeAsyncTransport if async_mode else FakeSyncTransport)(
        [_json_response(CORPUS["response"]), _json_response(CORPUS["response"])]
    )
    sdk: Any = (AsyncClient if async_mode else Client)(_config(), transport=transport)
    try:
        for _ in range(2):
            result = call(sdk, timeout=1)
            if async_mode:
                asyncio.run(result)
        assert len(transport.requests) == 2
        for sent in transport.requests:
            assert sent.timeout == 1 and json.loads(sent.body)["limits"]["deadline_ms"] == 30000
    finally:
        asyncio.run(sdk.aclose()) if async_mode else sdk.close()


@pytest.mark.parametrize("async_mode", [False, True])
def test_invalid_typed_identity_limits_timeout_have_zero_network(async_mode: bool) -> None:
    for value in (0, -1, MAX + 1, True, 1.0, "1", None):
        with pytest.raises(InvalidRequestError):
            invoke(async_mode, [], partial(call, generation=value))
    invalid_bodies: tuple[Any, ...] = ({}, {"limits": {}}, RetentionScrubRequest(cast(Any, None)))
    for body in invalid_bodies:
        with pytest.raises(InvalidRequestError):
            invoke(async_mode, [], partial(call, request=body))
    for field in fields(RetentionInspectionLimits):
        maximum = 604800000 if field.name == "deadline_ms" else MAX
        for value in (0, -1, maximum + 1, True, 1.0, "1", None):
            body = RetentionScrubRequest(
                replace(RetentionInspectionLimits(), **{field.name: cast(Any, value)})
            )
            with pytest.raises(InvalidRequestError):
                invoke(async_mode, [], partial(call, request=body))
    for timeout in (0, -1, True, "1", float("nan"), float("inf"), 10**1000, 31):
        with pytest.raises(InvalidRequestError):
            invoke(async_mode, [], partial(call, timeout=timeout))
    for kw in ({"idempotency_key": "key"}, {"approval_bearer_token": "token"}, {"tenant": "a"}):
        with pytest.raises(TypeError):
            invoke(async_mode, [], partial(forbidden, extra=kw))


@pytest.mark.parametrize("async_mode", [False, True])
def test_full_u64_resources_and_original_success_budget_limits(async_mode: bool) -> None:
    body = RetentionScrubRequest(RetentionInspectionLimits(604800000, MAX, MAX, MAX, MAX))
    _, requests = invoke(
        async_mode, [_json_response(CORPUS["response"])], lambda sdk: call(sdk, request=body)
    )
    assert json.loads(requests[0].body or b"") == asdict(body)
    for response_field, limit_field in (
        ("examined_candidates", "maximum_candidates"),
        ("logical_io_bytes", "maximum_logical_io_bytes"),
        ("device_read_bytes", "maximum_device_io_bytes"),
        ("device_metadata_operations", "maximum_metadata_operations"),
    ):
        limit = CORPUS["response"][response_field] - 1
        bounded = RetentionScrubRequest(
            replace(RetentionInspectionLimits(), **{limit_field: limit})
        )
        with pytest.raises(ProtocolError):
            invoke(
                async_mode,
                [_json_response(CORPUS["response"])],
                partial(call, request=bounded),
            )
    endpoint, _, _ = scrub_command(MAX, RetentionScrubRequest())
    assert not endpoint.requires_idempotency and endpoint.body == "required"


@pytest.mark.parametrize("async_mode", [False, True])
def test_closed_exact_full_base_proof_rejects_forgery_duplicates_and_missing(
    async_mode: bool,
) -> None:
    for field, value in (
        ("generation", 1),
        ("generation", 0),
        ("base_seq", MAX + 1),
        ("catalog_revision", "1"),
        ("checked_pages", True),
        ("checked_bytes", -1),
        ("checked_dependencies", 1.0),
        ("state", "building"),
        ("state", "failed"),
        ("scope", "overlay"),
        ("full_artifact", False),
        ("full_artifact", 1),
        ("checked_artifacts", 0),
        ("device_write_bytes", 1),
        ("extra", 1),
    ):
        with pytest.raises(ProtocolError):
            invoke(async_mode, [_json_response(dict(CORPUS["response"], **{field: value}))], call)
    for missing in CORPUS["response"]:
        body = dict(CORPUS["response"])
        del body[missing]
        with pytest.raises(ProtocolError):
            invoke(async_mode, [_json_response(body)], call)
    for raw_body in (
        b'{"generation":1,"generation":2}',
        b'{"generation":1,"generat\\u0069on":2}',
        b"null",
        b"\xff",
        b'{"x":NaN}',
        b"{} trailing",
    ):
        with pytest.raises(ProtocolError):
            invoke(async_mode, [TransportResponse(200, _json_response({}).headers, raw_body)], call)


@pytest.mark.parametrize("async_mode", [False, True])
def test_success_error_request_and_smaller_caps_are_independent(async_mode: bool) -> None:
    encoded = json.dumps(CORPUS["response"]).encode()
    exact = encoded + b" " * (2048 - len(encoded))
    invoke(async_mode, [TransportResponse(200, _json_response({}).headers, exact)], call)
    with pytest.raises(ProtocolError):
        invoke(async_mode, [TransportResponse(200, _json_response({}).headers, exact + b" ")], call)
    for status in (200, 503):
        with pytest.raises(ResponseTooLargeError):
            invoke(async_mode, [TransportResponse(status, {}, b"x" * 4097)], call)
    with pytest.raises(ResponseTooLargeError):
        invoke(
            async_mode,
            [_json_response(CORPUS["response"])],
            call,
            ClientConfig("https://db.example", "secret-token", max_response_bytes=32),
        )
    with pytest.raises(RequestTooLargeError):
        invoke(
            async_mode,
            [],
            call,
            ClientConfig("https://db.example", "secret-token", max_request_bytes=1),
        )


@pytest.mark.parametrize("async_mode", [False, True])
def test_original_retryable_error_is_not_proof_or_implicit_retry(async_mode: bool) -> None:
    for status, code in (
        (408, "DEADLINE_EXCEEDED"),
        (503, "RESOURCE_EXHAUSTED"),
        (500, "RETENTION_ARTIFACT_INVALID"),
    ):
        body = {
            "code": code,
            "retryable": True,
            "trace_id": "scrub-trace",
            "message": "credential/path/private",
            "details": {"native": "private"},
        }
        original = _json_response(body, status=status)
        with pytest.raises(ServerError) as caught:
            invoke(async_mode, [original], call)
        error = caught.value
        assert error.status == status and error.code == code and error.retryable
        assert error.raw_body == original.body and error.details == body["details"]
        assert error.retention_build_progress() is None
        assert "credential/path/private" not in str(error)


@pytest.mark.parametrize("async_mode", [False, True])
def test_timeout_and_closed_client_are_one_attempt_without_cache(async_mode: bool) -> None:
    observed: list[TransportRequest] = []

    class SyncTimeout:
        def execute(self, request: TransportRequest) -> TransportResponse:
            observed.append(request)
            raise RequestTimeoutError("unknown outcome")

        def close(self) -> None:
            pass

    class AsyncTimeout:
        async def execute(self, request: TransportRequest) -> TransportResponse:
            observed.append(request)
            raise RequestTimeoutError("unknown outcome")

        async def aclose(self) -> None:
            pass

    sdk: Any = (
        AsyncClient(_config(), transport=AsyncTimeout())
        if async_mode
        else Client(_config(), transport=SyncTimeout())
    )
    with pytest.raises(RequestTimeoutError):
        result = call(sdk)
        if async_mode:
            asyncio.run(result)
    asyncio.run(sdk.aclose()) if async_mode else sdk.close()
    with pytest.raises(InvalidRequestError):
        result = call(sdk)
        if async_mode:
            asyncio.run(result)
    assert len(observed) == 1
