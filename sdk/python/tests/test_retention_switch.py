from __future__ import annotations

import asyncio
import json
from dataclasses import FrozenInstanceError, asdict, fields, replace
from functools import partial
from pathlib import Path
from typing import Any, cast

import pytest
from test_client import _config, _json_response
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
    RetentionSwitchLimits,
    RetentionSwitchRequest,
    ServerError,
    TransportRequest,
    TransportResponse,
)
from cogniviumdb.retention_switch import switch_command

CORPUS = json.loads(
    (Path(__file__).resolve().parents[2] / "contract/v1-retention-switch.json").read_text()
)
MAX = (1 << 64) - 1
REQUEST = RetentionSwitchRequest(MAX - 1)


def call(
    sdk: Any,
    operation: str,
    generation: Any = MAX,
    request: Any = REQUEST,
    key: Any = "original-key",
    timeout: Any = None,
) -> Any:
    return getattr(sdk, f"{operation}_retention_generation")(
        generation, request, idempotency_key=key, timeout=timeout
    )


@pytest.mark.parametrize("client", [cogniviumdb.Client, cogniviumdb.AsyncClient])
def test_switch_public_surface(client: type) -> None:
    assert hasattr(cogniviumdb, "RetentionSwitchRequest")
    assert hasattr(cogniviumdb, "RetentionSwitchLimits")
    assert hasattr(client, "activate_retention_generation")
    assert hasattr(client, "rollback_retention_generation")


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["activate", "rollback"])
def test_exact_active_receipt_default_wire_fixed_route_and_original_key(
    async_mode: bool, operation: str
) -> None:
    receipt, requests = invoke(
        async_mode,
        [_json_response(CORPUS["active"])],
        lambda sdk: call(sdk, operation),
        ClientConfig("https://db.example", "secret-token"),
    )
    assert receipt.generation == receipt.commit_seq == MAX
    assert receipt.state == "active" and receipt.idempotent_replay
    assert receipt.trace_id == "original-switch-trace"
    with pytest.raises(FrozenInstanceError):
        receipt.state = "retired"
    assert len(requests) == 1
    request = requests[0]
    assert request.url == f"https://db.example/v1/retention/generations/{MAX}/{operation}"
    assert request.method == "POST" and request.headers["idempotency-key"] == "original-key"
    assert request.max_response_bytes == 4096 and request.timeout == 30
    assert json.loads(request.body or b"") == dict(CORPUS["body"], limits=CORPUS["defaults"])
    assert "secret-token" not in repr(request)


@pytest.mark.parametrize("async_mode", [False, True])
def test_explicit_null_is_only_first_activation_and_dtos_are_frozen(async_mode: bool) -> None:
    receipt, requests = invoke(
        async_mode,
        [_json_response(CORPUS["active"])],
        lambda sdk: call(sdk, "activate", request=RetentionSwitchRequest(None)),
    )
    assert receipt.state == "active"
    assert json.loads(requests[0].body or b"")["expected_active"] is None
    with pytest.raises(TypeError):
        RetentionSwitchRequest()  # type: ignore[call-arg]
    for instance, name in ((REQUEST, "expected_active"), (REQUEST.limits, "deadline_ms")):
        with pytest.raises(FrozenInstanceError):
            setattr(instance, name, 0)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["activate", "rollback"])
def test_invalid_identity_typed_cas_and_limits_cause_zero_network(
    async_mode: bool, operation: str
) -> None:
    def invalid(generation: Any = MAX, request: Any = REQUEST) -> None:
        with pytest.raises(InvalidRequestError):
            invoke(async_mode, [], lambda sdk: call(sdk, operation, generation, request))

    invalid_values: tuple[Any, ...] = (0, -1, MAX + 1, True, "1", 1.0, None)
    for value in invalid_values:
        invalid(generation=value)
        if value is not None:
            invalid(request=RetentionSwitchRequest(value))
    invalid(request=RetentionSwitchRequest(MAX))
    for request in ({"expected_active": 1}, None, RetentionSwitchRequest(1, cast(Any, None))):
        invalid(request=request)
    if operation == "rollback":
        invalid(request=RetentionSwitchRequest(None))
    for field in fields(RetentionSwitchLimits):
        maximum = 604800000 if field.name == "deadline_ms" else MAX
        if field.name == "maximum_tail_commits":
            maximum = 64
        for value in (0, -1, maximum + 1, True, "1", 1.0, None):
            invalid(
                request=replace(
                    REQUEST, limits=replace(REQUEST.limits, **{field.name: cast(Any, value)})
                )
            )


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["activate", "rollback"])
def test_key_and_transport_timeout_cannot_weaken_original_bounds(
    async_mode: bool, operation: str
) -> None:
    for key in ("", " key", "key ", "bad\n", "x" * 513, "密钥", None, 1):
        with pytest.raises(InvalidRequestError):
            invoke(async_mode, [], partial(call, operation=operation, key=key))
    for timeout in (0, -1, True, "1", float("nan"), float("inf"), 10**1000, -(10**1000), 31):
        with pytest.raises(InvalidRequestError):
            invoke(async_mode, [], partial(call, operation=operation, timeout=timeout))
    _, requests = invoke(
        async_mode, [_json_response(CORPUS["active"])], lambda sdk: call(sdk, operation, timeout=1)
    )
    assert requests[0].timeout == 1


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["activate", "rollback"])
def test_receipts_reject_current_state_precision_duplicates_unknowns_and_oversize(
    async_mode: bool, operation: str
) -> None:
    for field, value in (
        ("generation", 1),
        ("generation", 0),
        ("generation", True),
        ("generation", MAX + 1),
        ("commit_seq", 0),
        ("commit_seq", str(MAX)),
        ("commit_seq", 1.0),
        ("state", "retired"),
        ("state", "ready"),
        ("trace_id", ""),
        ("trace_id", "bad\n"),
        ("trace_id", "x" * 129),
        ("idempotent_replay", 1),
        ("extra", 1),
    ):
        with pytest.raises(ProtocolError):
            invoke(
                async_mode,
                [_json_response(dict(CORPUS["active"], **{field: value}))],
                lambda sdk: call(sdk, operation),
            )
    for body in (b'{"generation":1,"generation":2}', b"null", b"\xff", b" " * 2049):
        with pytest.raises(ProtocolError):
            invoke(
                async_mode,
                [TransportResponse(200, _json_response({}).headers, body)],
                lambda sdk: call(sdk, operation),
            )


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["activate", "rollback"])
def test_success_error_request_and_smaller_config_caps_remain_authoritative(
    async_mode: bool, operation: str
) -> None:
    for status in (200, 409):
        with pytest.raises(ResponseTooLargeError):
            invoke(
                async_mode,
                [TransportResponse(status, {}, b"x" * 4097)],
                lambda sdk: call(sdk, operation),
            )
    with pytest.raises(ResponseTooLargeError):
        invoke(
            async_mode,
            [_json_response(CORPUS["active"])],
            lambda sdk: call(sdk, operation),
            ClientConfig("https://db.example", "secret-token", max_response_bytes=32),
        )
    with pytest.raises(RequestTooLargeError):
        invoke(
            async_mode,
            [],
            lambda sdk: call(sdk, operation),
            ClientConfig("https://db.example", "secret-token", max_request_bytes=1),
        )


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["activate", "rollback"])
def test_original_server_error_is_not_replaced_by_fake_progress_or_cas_refresh(
    async_mode: bool, operation: str
) -> None:
    response = _json_response(CORPUS["error"], status=409)
    with pytest.raises(ServerError) as caught:
        invoke(async_mode, [response], lambda sdk: call(sdk, operation))
    error = caught.value
    assert error.status == 409 and error.code == "RETENTION_SWITCH_CAS"
    assert not error.retryable and error.trace_id == "switch-error-trace"
    assert error.details == CORPUS["error"]["details"] and error.raw_body == response.body
    assert error.retention_build_progress() is None
    assert "credential/path/private" not in str(error)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["activate", "rollback"])
def test_unknown_outcome_and_closed_client_never_retry_or_change_wire(
    async_mode: bool, operation: str
) -> None:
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

    if async_mode:

        async def run() -> None:
            async with AsyncClient(_config(), transport=AsyncTimeout()) as sdk:
                with pytest.raises(RequestTimeoutError):
                    await call(sdk, operation)
            with pytest.raises(InvalidRequestError):
                await call(sdk, operation)

        asyncio.run(run())
    else:
        with Client(_config(), transport=SyncTimeout()) as sdk, pytest.raises(RequestTimeoutError):
            call(sdk, operation)
        with pytest.raises(InvalidRequestError):
            call(sdk, operation)
    assert len(observed) == 1
    assert observed[0].headers["idempotency-key"] == "original-key"
    assert json.loads(observed[0].body or b"") == dict(CORPUS["body"], limits=CORPUS["defaults"])


def test_maximum_and_minimum_limits_use_exact_wire_without_product_cap_changes() -> None:
    assert asdict(RetentionSwitchLimits()) == CORPUS["defaults"]
    for maximum in (False, True):
        limits = RetentionSwitchLimits(
            **{
                field.name: (
                    604800000
                    if field.name == "deadline_ms"
                    else 64
                    if field.name == "maximum_tail_commits"
                    else MAX
                )
                if maximum
                else 1
                for field in fields(RetentionSwitchLimits)
            }
        )
        for rollback in (False, True):
            endpoint, body = switch_command(MAX, replace(REQUEST, limits=limits), rollback=rollback)
            assert endpoint.requires_idempotency and not endpoint.requires_approval
            assert json.loads(body)["limits"] == asdict(limits)


@pytest.mark.parametrize("operation", ["activate", "rollback"])
def test_async_task_cancellation_propagates_without_reissuing_switch(operation: str) -> None:
    async def run() -> None:
        entered = asyncio.Event()
        observed: list[TransportRequest] = []

        class Blocking:
            async def execute(self, request: TransportRequest) -> TransportResponse:
                observed.append(request)
                entered.set()
                await asyncio.Event().wait()
                raise AssertionError("unreachable")

            async def aclose(self) -> None:
                pass

        async with AsyncClient(_config(), transport=Blocking()) as sdk:
            pending = asyncio.create_task(call(sdk, operation))
            await entered.wait()
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
        assert len(observed) == 1 and observed[0].headers["idempotency-key"] == "original-key"

    asyncio.run(run())
