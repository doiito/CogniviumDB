from __future__ import annotations

import asyncio
import copy
import json
from dataclasses import FrozenInstanceError, fields, replace
from functools import partial
from pathlib import Path
from typing import Any, cast

import pytest
from test_client import _config, _json_response
from test_retention_write import invoke

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    InvalidRequestError,
    ProtocolError,
    RequestTimeoutError,
    RequestTooLargeError,
    ResponseTooLargeError,
    RetentionDiscardFailedRequest,
    RetentionInspectionLimits,
    RetentionReclaimRequest,
    RetentionReclamationPlanRequest,
    ServerError,
    TransportRequest,
    TransportResponse,
    decode_retention_discard_failed_request,
    decode_retention_reclaim_request,
    encode_retention_discard_failed_request,
    encode_retention_reclaim_request,
)

MAX = (1 << 64) - 1
CORPUS: Any = json.loads(
    (Path(__file__).resolve().parents[2] / "contract/v1-retention-reclamation.json").read_text()
)
PLAN = RetentionReclamationPlanRequest("reclaim_retired")


def call(sdk: Any, operation: str, request: Any = None, **kwargs: Any) -> Any:
    if operation == "plan":
        return sdk.plan_retention_reclamation(PLAN if request is None else request, **kwargs)
    if operation == "reclaim":
        return sdk.reclaim_retention_generations(
            RetentionReclaimRequest((1, MAX), MAX) if request is None else request,
            **dict({"idempotency_key": "original-key"}, **kwargs),
        )
    return sdk.discard_failed_retention_generations(
        RetentionDiscardFailedRequest((1, MAX), MAX) if request is None else request,
        **dict({"idempotency_key": "original-key"}, **kwargs),
    )


def continuation(after: int, head: int = MAX, revision: int = MAX) -> dict[str, Any]:
    return {
        "cursor": {
            "version": 1,
            "catalog_epoch": [1] * 16,
            "revision": revision,
            "after_generation": after,
            "state": None,
            "authentication": [2] * 32,
        },
        "observed_head": head,
    }


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["plan", "reclaim", "discard"])
def test_exact_golden_wire_u64_cap_timeout_key_and_nested_frozen(
    async_mode: bool,
    operation: str,
) -> None:
    result, requests = invoke(
        async_mode,
        [_json_response(CORPUS[f"{operation}_response"])],
        lambda sdk: call(sdk, operation, timeout=1),
    )
    assert len(requests) == 1
    sent = requests[0]
    suffix = {"plan": "reclamation-plan", "reclaim": "reclaim", "discard": "discard-failed"}[
        operation
    ]
    assert sent.method == "POST" and sent.url.endswith("/v1/retention/" + suffix)
    expected = dict(CORPUS[f"{operation}_request"])
    expected["limits"] = CORPUS["plan_request"]["limits"]
    assert json.loads(sent.body or b"") == expected
    assert sent.timeout == 1
    assert sent.max_response_bytes == (32768 if operation == "plan" else 8192)
    assert sent.headers.get("idempotency-key") == (None if operation == "plan" else "original-key")
    assert "x-cognivium-approval-authorization" not in sent.headers
    assert "secret-token" not in repr(sent)
    if operation == "plan":
        assert result.revision == result.observed_head == MAX and isinstance(result.rows, tuple)
        assert result.rows[0].artifact_bytes == MAX
        with pytest.raises(FrozenInstanceError):
            result.rows[0].generation = 2
    else:
        assert result.receipt.generations == (1, MAX) and result.receipt.commit_seq == MAX
        assert result.physical_progress.quarantined_bytes == MAX
        with pytest.raises(FrozenInstanceError):
            result.receipt.trace_id = "changed"
        with pytest.raises(FrozenInstanceError):
            result.physical_progress.quarantined = 0
    with pytest.raises(FrozenInstanceError):
        result.extra = 1


@pytest.mark.parametrize("reclaim", [False, True])
def test_complete_persisted_request_exact_roundtrip_and_closed_decode(reclaim: bool) -> None:
    encode: Any = (
        encode_retention_reclaim_request if reclaim else encode_retention_discard_failed_request
    )
    decode: Any = (
        decode_retention_reclaim_request if reclaim else decode_retention_discard_failed_request
    )
    request = (
        RetentionReclaimRequest((1, MAX), MAX, MAX)
        if reclaim
        else RetentionDiscardFailedRequest((1, MAX), MAX)
    )
    text = encode(request)
    restored = decode(text)
    assert restored == request and encode(restored) == text
    assert json.loads(text)["limits"] == CORPUS["plan_request"]["limits"]
    with pytest.raises(FrozenInstanceError):
        restored.limits.deadline_ms = 1
    wire = json.loads(text)
    variants = [
        dict(wire, extra=1),
        dict(wire, generations=[True]),
        dict(wire, generations=[]),
        dict(wire, expected_catalog_revision=0),
        dict(wire, limits={}),
    ]
    for missing in wire:
        value = dict(wire)
        del value[missing]
        variants.append(value)
    for value in variants:
        with pytest.raises(InvalidRequestError):
            decode(json.dumps(value))
    for bad in (
        None,
        "",
        " " * 8193,
        "\ud800",
        text.replace('"generations":', '"generations":[],"generations":'),
        text.replace(str(MAX), str(MAX + 1)),
        text.replace(str(MAX), "1.0"),
    ):
        with pytest.raises(InvalidRequestError):
            decode(bad)


@pytest.mark.parametrize("async_mode", [False, True])
def test_invalid_requests_limits_keys_and_timeouts_never_reach_transport(async_mode: bool) -> None:
    value: Any
    invalid: list[Any] = [{}, PLAN, RetentionReclaimRequest(cast(Any, [1]), 1)]
    for value in (
        (),
        (0,),
        (True,),
        (1.0,),
        ("1",),
        (MAX + 1,),
        (2, 1),
        (1, 1),
        tuple(range(1, 258)),
    ):
        invalid.append(RetentionReclaimRequest(cast(Any, value), MAX))
    for value in (0, -1, MAX + 1, True, 1.0, "1", None):
        invalid.extend(
            (
                RetentionReclaimRequest((1,), cast(Any, value)),
                RetentionReclaimRequest((1,), MAX, cast(Any, value)),
            )
        )
    for request in invalid:
        with pytest.raises(InvalidRequestError):
            invoke(async_mode, [], partial(call, operation="reclaim", request=request))
    for name, values in {
        "operation": ("unknown", None),
        "limit": (0, 257, True, 1.0),
        "maximum_examined": (0, 4097),
        "maximum_output_bytes": (4095, 131073),
        "minimum_retired_commits": (0, MAX + 1, True),
        "continuation": ("", "{}", "\ud800"),
    }.items():
        for value in values:
            with pytest.raises(InvalidRequestError):
                invoke(
                    async_mode,
                    [],
                    partial(call, operation="plan", request=replace(PLAN, **{name: value})),
                )
    with pytest.raises(InvalidRequestError):
        invoke(
            async_mode,
            [],
            lambda sdk: call(sdk, "plan", RetentionReclamationPlanRequest("discard_failed", 2)),
        )
    for field in fields(RetentionInspectionLimits):
        for value in (0, -1, True, 1.0, "1", MAX + 1, None):
            limits = replace(RetentionInspectionLimits(), **{field.name: cast(Any, value)})
            for operation, request in (
                ("plan", replace(PLAN, limits=limits)),
                ("reclaim", RetentionReclaimRequest((1,), MAX, limits=limits)),
                ("discard", RetentionDiscardFailedRequest((1,), MAX, limits)),
            ):
                with pytest.raises(InvalidRequestError):
                    invoke(async_mode, [], partial(call, operation=operation, request=request))
    for operation in ("plan", "reclaim", "discard"):
        for timeout in (0, -1, True, "1", float("nan"), float("inf"), 10**1000, 31):
            with pytest.raises(InvalidRequestError):
                invoke(async_mode, [], partial(call, operation=operation, timeout=timeout))
    for key in (None, "", " padded", "nonascii中", "key\n", "x" * 513):
        with pytest.raises(InvalidRequestError):
            invoke(async_mode, [], partial(call, operation="discard", idempotency_key=key))
    with pytest.raises(TypeError):
        invoke(async_mode, [], lambda sdk: call(sdk, "plan", idempotency_key="no-plan-key"))


@pytest.mark.parametrize("async_mode", [False, True])
def test_plan_page_token_shape_progress_policy_and_frozen_head(async_mode: bool) -> None:
    value: Any
    response = dict(CORPUS["plan_response"], continuation=continuation(2))
    page, _ = invoke(async_mode, [_json_response(response)], lambda sdk: call(sdk, "plan"))
    assert json.loads(page.continuation) == response["continuation"]
    request = replace(PLAN, continuation=page.continuation)
    next_page = dict(CORPUS["plan_response"], rows=[], examined=1, continuation=continuation(3))
    result, _ = invoke(
        async_mode, [_json_response(next_page)], lambda sdk: call(sdk, "plan", request)
    )
    assert result.rows == () and json.loads(result.continuation)["cursor"]["after_generation"] == 3
    variants = [
        dict(next_page, observed_head=MAX - 1),
        dict(next_page, revision=MAX - 1),
        dict(next_page, examined=0),
        dict(next_page, continuation=continuation(2)),
        dict(next_page, rows=CORPUS["plan_response"]["rows"]),
    ]
    altered = copy.deepcopy(next_page)
    altered["continuation"]["cursor"]["catalog_epoch"][0] = 9
    variants.append(altered)
    for value in variants:
        with pytest.raises(ProtocolError):
            invoke(async_mode, [_json_response(value)], lambda sdk: call(sdk, "plan", request))
    for field, value in (
        ("state", "retired"),
        ("authentication", [0] * 31),
        ("version", 2),
        ("after_generation", 0),
    ):
        altered = copy.deepcopy(response)
        altered["continuation"]["cursor"][field] = value
        with pytest.raises(ProtocolError):
            invoke(async_mode, [_json_response(altered)], lambda sdk: call(sdk, "plan"))
    for op in ("reclaim_retired", "discard_failed"):
        request = RetentionReclamationPlanRequest(cast(Any, op))
        for state, retired_at, disposition, accepted in (
            ("retired", MAX - 1, "eligible", op == "reclaim_retired"),
            ("retired", MAX, "grace_pending", op == "reclaim_retired"),
            ("retired", MAX, "eligible", False),
            ("retired", None, "busy", False),
            ("failed", None, "busy", op == "discard_failed"),
            ("active", None, "eligible", False),
            ("active", None, "incompatible_lifecycle", True),
        ):
            row = {
                "generation": 1,
                "state": state,
                "retired_at": retired_at,
                "artifact_bytes": None,
                "disposition": disposition,
            }
            value = dict(CORPUS["plan_response"], operation=op, rows=[row], examined=1)
            if accepted:
                invoke(
                    async_mode,
                    [_json_response(value)],
                    partial(call, operation="plan", request=request),
                )
            else:
                with pytest.raises(ProtocolError):
                    invoke(
                        async_mode,
                        [_json_response(value)],
                        partial(call, operation="plan", request=request),
                    )


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["reclaim", "discard"])
def test_terminal_replay_and_strict_receipt_arithmetic(async_mode: bool, operation: str) -> None:
    value: Any
    original = CORPUS[f"{operation}_response"]
    replay = {
        "receipt": dict(original["receipt"], idempotent_replay=True),
        "physical_progress": None,
    }
    result, _ = invoke(async_mode, [_json_response(replay)], lambda sdk: call(sdk, operation))
    assert result.receipt.idempotent_replay and result.physical_progress is None
    variants = [
        dict(original, physical_progress=None),
        dict(replay, physical_progress=original["physical_progress"]),
        dict(original, extra=1),
    ]
    for name, value in (
        ("generations", [MAX, 1]),
        ("generations", [1]),
        ("operation", "wrong"),
        ("state", "active"),
        ("commit_seq", 0),
        ("commit_seq", True),
        ("trace_id", " padded "),
        ("trace_id", "\u0000"),
        ("trace_id", "x" * 129),
        ("idempotent_replay", 1),
        ("extra", 1),
    ):
        variants.append(dict(original, receipt=dict(original["receipt"], **{name: value})))
    for name in original["receipt"]:
        receipt = dict(original["receipt"])
        del receipt[name]
        variants.append(dict(original, receipt=receipt))
    for progress in (
        {"quarantined": MAX, "quarantined_bytes": 1, "physical_pending": 1},
        {"quarantined": 3, "quarantined_bytes": 1, "physical_pending": 0},
        {"quarantined": 0, "quarantined_bytes": 1, "physical_pending": 2},
        {"quarantined": 0, "quarantined_bytes": 0, "physical_pending": 0},
    ):
        if operation == "discard" and not any(progress.values()):
            invoke(
                async_mode,
                [_json_response(dict(original, physical_progress=progress))],
                lambda sdk: call(sdk, operation),
            )
        else:
            variants.append(dict(original, physical_progress=progress))
    for value in variants:
        with pytest.raises(ProtocolError):
            invoke(async_mode, [_json_response(value)], lambda sdk: call(sdk, operation))


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["plan", "reclaim", "discard"])
def test_closed_integer_json_and_response_caps_precede_parsing(
    async_mode: bool, operation: str
) -> None:
    original = CORPUS[f"{operation}_response"]
    field = "revision" if operation == "plan" else "commit_seq"
    text = json.dumps(original)
    for bad in (
        text.replace(f'"{field}": {MAX}', f'"{field}": {MAX}, "{field}": 1'),
        text.replace(str(MAX), "1.0"),
        text.replace(str(MAX), str(MAX + 1)),
        text[:-1],
    ):
        with pytest.raises(ProtocolError):
            invoke(
                async_mode,
                [
                    TransportResponse(
                        200,
                        {"content-type": "application/json", "x-cognivium-protocol-version": "1"},
                        bad.encode(),
                    )
                ],
                lambda sdk: call(sdk, operation),
            )
    for status in (200, 503):
        with pytest.raises(ResponseTooLargeError):
            invoke(
                async_mode,
                [TransportResponse(status, {}, b"?" * 1025)],
                lambda sdk: call(sdk, operation),
                ClientConfig("https://db.example", "secret-token", max_response_bytes=1024),
            )
    cap = 32768 if operation == "plan" else 8192
    with pytest.raises(ResponseTooLargeError):
        invoke(
            async_mode,
            [TransportResponse(200, {}, b"?" * (cap + 1))],
            lambda sdk: call(sdk, operation),
        )


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["plan", "reclaim", "discard"])
def test_server_error_is_single_call_and_preserves_classification(
    async_mode: bool, operation: str
) -> None:
    with pytest.raises(ServerError) as captured:
        invoke(
            async_mode,
            [
                _json_response(
                    {
                        "code": "RETENTION_WRITE_BUSY",
                        "message": "busy",
                        "retryable": True,
                        "trace_id": "terminal-error-trace",
                        "details": {},
                    },
                    status=503,
                )
            ],
            lambda sdk: call(sdk, operation),
        )
    assert captured.value.status == 503 and captured.value.retryable


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["plan", "reclaim", "discard"])
def test_request_cap_timeout_and_closed_client_have_no_implicit_retry(
    async_mode: bool, operation: str
) -> None:
    with pytest.raises(RequestTooLargeError):
        invoke(
            async_mode,
            [],
            partial(call, operation=operation),
            ClientConfig("https://db.example", "secret-token", max_request_bytes=1),
        )
    observed: list[TransportRequest] = []

    class SyncTimeout:
        def execute(self, request: TransportRequest) -> TransportResponse:
            observed.append(request)
            raise RequestTimeoutError("unknown result")

        def close(self) -> None:
            pass

    class AsyncTimeout:
        async def execute(self, request: TransportRequest) -> TransportResponse:
            observed.append(request)
            raise RequestTimeoutError("unknown result")

        async def aclose(self) -> None:
            pass

    sdk: Any = (
        AsyncClient(_config(), transport=AsyncTimeout())
        if async_mode
        else Client(_config(), transport=SyncTimeout())
    )
    try:
        with pytest.raises(RequestTimeoutError):
            result = call(sdk, operation)
            if async_mode:
                asyncio.run(result)
        assert len(observed) == 1
    finally:
        asyncio.run(sdk.aclose()) if async_mode else sdk.close()
    with pytest.raises(InvalidRequestError):
        result = call(sdk, operation)
        if async_mode:
            asyncio.run(result)
    assert len(observed) == 1
