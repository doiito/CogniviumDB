from __future__ import annotations

import asyncio
import copy
import json
from dataclasses import FrozenInstanceError, asdict, replace
from functools import partial
from pathlib import Path
from typing import Any, cast

import pytest
from test_client import FakeAsyncTransport, FakeSyncTransport, _config, _json_response
from test_retention_write import invoke

from cogniviumdb import (
    AsyncClient,
    Client,
    InvalidRequestError,
    ProtocolError,
    RequestTimeoutError,
    RequestTooLargeError,
    ResponseTooLargeError,
    RetentionCatchUpRequest,
    RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionSwitchRequest,
    RetentionSwitchLimits,
    ServerError,
    TransportResponse,
)

MAX = (1 << 64) - 1
CORPUS = json.loads(
    (Path(__file__).resolve().parents[2] / "contract/v1-retention-catch-up.json").read_text()
)
TOKEN = CORPUS["session_request"]["session"]
METHODS = (
    "catch_up_retention_generation",
    "retention_catch_up_status",
    "advance_retention_catch_up_session",
    "activate_retention_catch_up_session",
    "rollback_retention_catch_up_session",
    "refresh_retention_catch_up_session",
    "cancel_retention_catch_up_session",
)


def request(action: int) -> Any:
    if action == 0:
        return RetentionCatchUpRequest(MAX)
    if action in (3, 4):
        return RetentionCatchUpSessionSwitchRequest(TOKEN, None if action == 3 else 1)
    return RetentionCatchUpSessionRequest(TOKEN)


def reply(action: int) -> Any:
    if action in (3, 4):
        return copy.deepcopy(CORPUS["write_response"])
    if action == 5:
        return dict(CORPUS["session_response"]["observation"], state="active")
    if action == 6:
        return CORPUS["cancel_response"]
    return copy.deepcopy(CORPUS["session_response"])


def call(sdk: Any, action: int, body: Any = None, **kwargs: Any) -> Any:
    if action in (3, 4) and "idempotency_key" not in kwargs:
        kwargs["idempotency_key"] = "stable-key"
    return getattr(sdk, METHODS[action])(request(action) if body is None else body, **kwargs)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("action", range(7))
def test_seven_exact_requests_single_attempt_precise_frozen_redacted_results(
    async_mode: bool, action: int
) -> None:
    value, sent = invoke(async_mode, [_json_response(reply(action))], partial(call, action=action))
    assert len(sent) == 1
    wire = sent[0]
    suffix = ("", "/status", "/advance", "/activate", "/rollback", "/refresh", "/cancel")[action]
    assert wire.method == "POST" and wire.url.endswith("/v1/retention/catch-up" + suffix)
    assert "?" not in wire.url and TOKEN not in wire.url and TOKEN not in repr(wire)
    assert wire.max_response_bytes == 4096 and wire.timeout == 30
    assert wire.headers.get("idempotency-key") == ("stable-key" if action in (3, 4) else None)
    assert "x-cognivium-approval-authorization" not in wire.headers
    assert json.loads(wire.body or b"") == asdict(request(action))
    assert TOKEN not in repr(value) and TOKEN not in repr(request(action))
    if action <= 2:
        assert value.session == TOKEN and value.observation.generation == MAX
        assert value.observation.catalog_revision == MAX
        with pytest.raises(FrozenInstanceError):
            value.observation.full_artifact = False
    elif action < 5:
        assert value.generation == value.commit_seq == MAX
    elif action == 5:
        assert value.state == "active"
    else:
        assert value.released is True
    with pytest.raises(FrozenInstanceError):
        value.__setattr__(next(iter(asdict(value))), None)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("action", range(7))
def test_invalid_requests_keys_timeout_and_extra_capabilities_are_zero_network(
    async_mode: bool, action: int
) -> None:
    transport: Any = (FakeAsyncTransport if async_mode else FakeSyncTransport)([])
    sdk: Any = (AsyncClient if async_mode else Client)(_config(), transport=transport)
    invalid: list[Any] = [{}, False, "private", []]
    if action == 0:
        invalid += [
            RetentionCatchUpRequest(cast(Any, value)) for value in (0, -1, MAX + 1, True, 1.0, "1")
        ]
        for name in asdict(RetentionSwitchLimits()):
            invalid += [
                RetentionCatchUpRequest(1, replace(RetentionSwitchLimits(), **{name: value}))
                for value in (0, True, -1, MAX + 1)
            ]
        invalid += [
            RetentionCatchUpRequest(1, replace(RetentionSwitchLimits(), maximum_tail_commits=65))
        ]
    else:
        for token in ("", "A" * 32, "a" * 31, "a" * 33, "private/path", None, 1):
            invalid.append(replace(request(action), session=token))
        if action in (3, 4):
            invalid += [
                replace(request(action), expected_active=value)
                for value in (0, -1, MAX + 1, True, 1.0, "1")
            ]
            if action == 4:
                invalid.append(replace(request(action), expected_active=None))
    try:
        for body in invalid:
            with pytest.raises(InvalidRequestError):
                result = call(sdk, action, body)
                if async_mode:
                    asyncio.run(result)
        bad_options: tuple[dict[str, Any], ...] = (
            {"timeout": 0},
            {"timeout": float("inf")},
            {"approval": "private"},
            {"limits": {}},
            {"generation": 1},
        )
        for options in bad_options:
            with pytest.raises((InvalidRequestError, TypeError)):
                result = call(sdk, action, **options)
                if async_mode:
                    asyncio.run(result)
        for key in ("", " private", "é", "\n", "x" * 513):
            with pytest.raises((InvalidRequestError, TypeError)):
                result = call(sdk, action, idempotency_key=key)
                if async_mode:
                    asyncio.run(result)
        assert transport.requests == []
    finally:
        if async_mode:
            asyncio.run(sdk.aclose())
        else:
            sdk.close()


@pytest.mark.parametrize("async_mode", [False, True])
def test_each_missing_unknown_and_invalid_observation_field_is_rejected(async_mode: bool) -> None:
    candidates = []
    original = reply(0)
    for field in original["observation"]:
        value = copy.deepcopy(original)
        del value["observation"][field]
        candidates.append(value)
    for field, wrong in (
        ("generation", 0),
        ("state", "building"),
        ("full_artifact", False),
        ("checked_artifacts", 0),
        ("device_write_bytes", 1),
        ("base_seq", MAX - 1),
        ("examined_commits", 1),
        ("applied_commits", 1),
        ("applied_mutations", 2),
        ("logical_io_bytes", MAX + 1),
        ("checked_pages", 1.0),
        ("checked_bytes", True),
    ):
        value = copy.deepcopy(original)
        value["observation"][field] = wrong
        candidates.append(value)
    candidates += [dict(original, unknown=1), dict(original, session="A" * 32)]
    extra = copy.deepcopy(original)
    extra["observation"]["unknown"] = 0
    candidates.append(extra)
    for candidate in candidates:
        with pytest.raises(ProtocolError):
            invoke(async_mode, [_json_response(candidate)], partial(call, action=0))


@pytest.mark.parametrize("async_mode", [False, True])
def test_initial_target_resource_caps_and_u64_add_overflow_fail_closed(async_mode: bool) -> None:
    for field in (
        "generation",
        "examined_candidates",
        "logical_io_bytes",
        "device_read_bytes",
        "device_metadata_operations",
    ):
        value = reply(0)
        value["observation"][field] = MAX - 1
        with pytest.raises(ProtocolError):
            invoke(async_mode, [_json_response(value)], partial(call, action=0))
    value = reply(1)
    value["observation"].update(
        base_seq=0,
        observed_head=MAX,
        examined_commits=MAX,
        applied_mutations=1,
        examined_candidates=MAX,
    )
    with pytest.raises(ProtocolError):
        invoke(async_mode, [_json_response(value)], partial(call, action=1))


@pytest.mark.parametrize("async_mode", [False, True])
def test_cumulative_commits_not_tail_cap_token_drift_refresh_cancel_and_switch(
    async_mode: bool,
) -> None:
    value = reply(0)
    value["observation"].update(
        base_seq=0, observed_head=500, examined_commits=500, examined_candidates=500
    )
    result, _ = invoke(
        async_mode,
        [_json_response(value)],
        partial(
            call,
            action=0,
            body=RetentionCatchUpRequest(MAX, RetentionSwitchLimits(maximum_tail_commits=1)),
        ),
    )
    assert result.observation.examined_commits == 500
    wrong = reply(1)
    wrong["session"] = "b" * 32
    for action, value in (
        (1, wrong),
        (2, wrong),
        (5, CORPUS["session_response"]["observation"]),
        (6, {"released": False}),
        (6, {"released": 1}),
        (3, dict(reply(3), generation=1)),
        (4, dict(reply(4), generation=1)),
    ):
        body = RetentionCatchUpSessionSwitchRequest(TOKEN, 1) if action in (3, 4) else None
        with pytest.raises(ProtocolError):
            invoke(async_mode, [_json_response(value)], partial(call, action=action, body=body))


@pytest.mark.parametrize("async_mode", [False, True])
def test_raw_duplicate_lossy_and_unknown_fields_never_become_proofs(async_mode: bool) -> None:
    raw = json.dumps(reply(1), separators=(",", ":"))
    variants = (
        raw[:-1] + ',"session":"' + TOKEN + '"}',
        raw[:-1] + ',"sess\\u0069on":"' + TOKEN + '"}',
        raw.replace('"generation":' + str(MAX), '"generation":1e1'),
        raw.replace('"checked_pages":1', '"checked_pages":1.0'),
        raw.replace('"checked_pages":1', '"checked_pages":18446744073709551616'),
    )
    for body in variants:
        response = TransportResponse(
            200,
            {"x-cognivium-protocol-version": "1", "content-type": "application/json"},
            body.encode(),
        )
        with pytest.raises(ProtocolError):
            invoke(async_mode, [response], partial(call, action=1))


@pytest.mark.parametrize("async_mode", [False, True])
def test_byte_caps_timeout_error_classification_and_single_attempt(async_mode: bool) -> None:
    raw = json.dumps(reply(1)).encode()
    for length in (4096, 4097):
        response = TransportResponse(
            200,
            {"x-cognivium-protocol-version": "1", "content-type": "application/json"},
            raw + b" " * (length - len(raw)),
        )
        if length == 4096:
            _, sent = invoke(async_mode, [response], partial(call, action=1))
            assert len(sent) == 1
        else:
            with pytest.raises(ResponseTooLargeError):
                invoke(async_mode, [response], partial(call, action=1))
    with pytest.raises(ResponseTooLargeError):
        invoke(
            async_mode,
            [_json_response(reply(1))],
            partial(call, action=1),
            config=_config(max_response_bytes=32),
        )
    with pytest.raises(RequestTooLargeError):
        invoke(async_mode, [], partial(call, action=1), config=_config(max_request_bytes=1))
    for status, code in (
        (404, "NOT_FOUND"),
        (409, "CONFLICT"),
        (503, "BUSY"),
        (408, "DEADLINE_EXCEEDED"),
        (500, "INTERNAL_ERROR"),
    ):
        error = {
            "code": code,
            "retryable": status == 503,
            "trace_id": "catch-trace",
            "message": TOKEN,
            "details": {"session": TOKEN},
        }
        with pytest.raises(ServerError) as caught:
            invoke(async_mode, [_json_response(error, status=status)], partial(call, action=1))
        assert caught.value.code == code and TOKEN not in str(caught.value)
    transport: Any = (FakeAsyncTransport if async_mode else FakeSyncTransport)([])
    sdk: Any = (AsyncClient if async_mode else Client)(_config(), transport=transport)
    attempts: list[bool] = []
    if async_mode:

        async def fail_async(_: Any) -> Any:
            attempts.append(True)
            raise RequestTimeoutError("private")

        transport.execute = fail_async
    else:

        def fail_sync(_: Any) -> Any:
            attempts.append(True)
            raise RequestTimeoutError("private")

        transport.execute = fail_sync
    with pytest.raises(RequestTimeoutError):
        result = call(sdk, 1)
        if async_mode:
            asyncio.run(result)
    assert attempts == [True]
    if async_mode:
        asyncio.run(sdk.aclose())
    else:
        sdk.close()
