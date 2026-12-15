from __future__ import annotations

import asyncio
import copy
import json
from collections.abc import Callable
from dataclasses import FrozenInstanceError, fields
from functools import partial
from pathlib import Path
from typing import Any, cast

import pytest
from test_client import FakeAsyncTransport, FakeSyncTransport, _config, _json_response

from cogniviumdb import (
    AsyncClient,
    Client,
    ClientConfig,
    InvalidRequestError,
    ProtocolError,
    RequestTimeoutError,
    RequestTooLargeError,
    ResponseTooLargeError,
    RetentionBuildRequest,
    RetentionFailRequest,
    RetentionRegisterRequest,
    RetentionWriteResponse,
    ServerError,
    TransportRequest,
    TransportResponse,
)
from cogniviumdb.retention_write import build_command, fail_command, register_command

CORPUS = json.loads(
    (Path(__file__).resolve().parents[2] / "contract/v1-retention-write.json").read_text()
)
MAX = (1 << 64) - 1


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["register", "build", "fail"])
def test_huge_integer_timeouts_are_local_public_errors(async_mode: bool, operation: str) -> None:
    transport: Any = FakeAsyncTransport([]) if async_mode else FakeSyncTransport([])
    sdk: Any = (
        AsyncClient(_config(), transport=transport)
        if async_mode
        else Client(_config(), transport=transport)
    )
    for timeout in (10**1000, -(10**1000), float("inf"), float("-inf")):
        with pytest.raises(InvalidRequestError):
            if operation == "register":
                result = sdk.register_retention_generation(
                    RetentionRegisterRequest("retention.paged", "{}"),
                    idempotency_key="key",
                    timeout=timeout,
                )
            elif operation == "build":
                result = sdk.build_retention_generation(1, idempotency_key="key", timeout=timeout)
            else:
                result = sdk.fail_retention_generation(
                    1, RetentionFailRequest("BUILD_FAILED"), idempotency_key="key", timeout=timeout
                )
            if async_mode:
                asyncio.run(result)
    assert transport.requests == []
    if async_mode:
        asyncio.run(sdk.aclose())
    else:
        sdk.close()


def invoke(
    async_mode: bool,
    responses: list[TransportResponse],
    action: Callable[[Any], Any],
    config: ClientConfig | None = None,
) -> tuple[Any, list[TransportRequest]]:
    config = _config() if config is None else config
    if async_mode:
        transport = FakeAsyncTransport(responses)

        async def run() -> Any:
            async with AsyncClient(config, transport=transport) as sdk:
                return await action(sdk)

        value = asyncio.run(run())
        return value, transport.requests
    sync_transport = FakeSyncTransport(responses)
    with Client(config, transport=sync_transport) as sdk:
        return action(sdk), sync_transport.requests


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize(
    "operation,state", [("register", "building"), ("build", "ready"), ("fail", "failed")]
)
def test_three_commands_preserve_original_exact_receipt_and_fixed_route(
    async_mode: bool, operation: str, state: str
) -> None:
    def action(sdk: Any) -> Any:
        if operation == "register":
            return sdk.register_retention_generation(
                RetentionRegisterRequest("retention.paged", '{"version":1}'),
                idempotency_key="stable-key",
            )
        if operation == "build":
            return sdk.build_retention_generation(
                MAX,
                RetentionBuildRequest(maximum_candidates=MAX, maximum_external_scratch_bytes=0),
                idempotency_key="stable-key",
            )
        return sdk.fail_retention_generation(
            MAX, RetentionFailRequest("BUILD_FAILED"), idempotency_key="stable-key"
        )

    receipt, requests = invoke(async_mode, [_json_response(CORPUS[state])], action)
    assert isinstance(receipt, RetentionWriteResponse)
    assert receipt.generation == receipt.commit_seq == MAX and receipt.state == state
    assert receipt.idempotent_replay and receipt.trace_id == "retention-write-trace"
    field = "state"
    with pytest.raises(FrozenInstanceError):
        setattr(receipt, field, "active")
    assert len(requests) == 1
    request = requests[0]
    expected = CORPUS["endpoints"][["register", "build", "fail"].index(operation)]
    assert request.url.endswith(expected["path"]) and request.method == "POST"
    assert request.headers["idempotency-key"] == "stable-key" and request.max_response_bytes == 4096
    assert request.timeout == _config().request_timeout
    assert "secret-token" not in repr(request)
    assert request.body is not None
    if operation == "build":
        assert json.loads(request.body)["maximum_candidates"] == MAX
        assert json.loads(request.body)["deadline_ms"] == 3600000


@pytest.mark.parametrize("async_mode", [False, True])
def test_raw_options_keep_whitespace_float_large_integer_and_duplicate_fields(
    async_mode: bool,
) -> None:
    raw = '{ "version":1, "n":18446744073709551615, "n":2, "float":1.5e300 }'
    request = RetentionRegisterRequest("retention.paged", raw)
    assert raw not in repr(request)
    _, observed = invoke(
        async_mode,
        [_json_response(CORPUS["building"])],
        lambda sdk: sdk.register_retention_generation(request, idempotency_key="key", timeout=1),
    )
    assert observed[0].body is not None and raw.encode() in observed[0].body
    assert observed[0].timeout == 1


@pytest.mark.parametrize("field", [field.name for field in fields(RetentionBuildRequest)])
@pytest.mark.parametrize("value", [-1, True, 1.5, MAX + 1])
def test_all_invalid_limits_fail_before_network_in_both_clients(field: str, value: Any) -> None:
    for async_mode in (False, True):
        transport: Any = FakeAsyncTransport([]) if async_mode else FakeSyncTransport([])
        sdk: Any = (
            AsyncClient(_config(), transport=transport)
            if async_mode
            else Client(_config(), transport=transport)
        )
        with pytest.raises(InvalidRequestError):
            call = sdk.build_retention_generation(
                MAX, RetentionBuildRequest(**{field: value}), idempotency_key="key"
            )
            if async_mode:
                asyncio.run(call)
        assert transport.requests == []


@pytest.mark.parametrize("async_mode", [False, True])
def test_invalid_generation_key_deadline_type_provider_options_and_failure_code_are_local(
    async_mode: bool,
) -> None:
    transport: Any = FakeAsyncTransport([]) if async_mode else FakeSyncTransport([])
    sdk: Any = (
        AsyncClient(_config(), transport=transport)
        if async_mode
        else Client(_config(), transport=transport)
    )
    actions: list[Callable[[], Any]] = []
    for key in ("", " key", "key ", "bad\n", "x" * 513, None, 1):
        actions.append(partial(sdk.build_retention_generation, 1, idempotency_key=key))
    for value in (0, -1, True, 1.5, MAX + 1, "1", None):
        actions.append(partial(sdk.build_retention_generation, value, idempotency_key="key"))
        actions.append(
            partial(
                sdk.fail_retention_generation,
                value,
                RetentionFailRequest("BUILD_FAILED"),
                idempotency_key="key",
            )
        )
    for value in (0, 604800001):
        actions.append(
            partial(
                sdk.build_retention_generation,
                1,
                RetentionBuildRequest(deadline_ms=value),
                idempotency_key="key",
            )
        )
    for field in fields(RetentionBuildRequest):
        if field.name != "maximum_external_scratch_bytes":
            actions.append(
                partial(
                    sdk.build_retention_generation,
                    1,
                    RetentionBuildRequest(**{field.name: 0}),
                    idempotency_key="key",
                )
            )
    for raw in (
        "[]",
        "{} trailing",
        "x" * 65537,
        '{"x":NaN}',
        '{"x":"\ud800"}',
        '{"x":' + "[" * 128 + "0" + "]" * 128 + "}",
        "{",
        "",
    ):
        actions.append(
            partial(
                sdk.register_retention_generation,
                RetentionRegisterRequest("retention.paged", raw),
                idempotency_key="key",
            )
        )
    for provider in ("", "x" * 129, "../path", "中文", 1):
        actions.append(
            partial(
                sdk.register_retention_generation,
                RetentionRegisterRequest(cast(Any, provider), "{}"),
                idempotency_key="key",
            )
        )
    for code in ("", "bad", "X" * 65, "BAD\n", 1):
        actions.append(
            partial(
                sdk.fail_retention_generation,
                1,
                RetentionFailRequest(cast(Any, code)),
                idempotency_key="key",
            )
        )
    for timeout in (0, -1, float("nan"), True, "bad", _config().request_timeout + 1):
        actions.append(
            partial(sdk.build_retention_generation, 1, idempotency_key="key", timeout=timeout)
        )
    actions.append(lambda: sdk.build_retention_generation(1, {}, idempotency_key="key"))
    for action in actions:
        with pytest.raises(InvalidRequestError):
            value = action()
            if async_mode:
                asyncio.run(value)
    assert transport.requests == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("generation", 0),
        ("generation", 1),
        ("commit_seq", 0),
        ("state", "failed"),
        ("trace_id", ""),
        ("trace_id", "x" * 129),
        ("trace_id", "bad\n"),
        ("trace_id", "\ud800"),
        ("extra", 1),
        ("idempotent_replay", 1),
        ("commit_seq", MAX + 1),
        ("generation", True),
    ],
)
def test_malformed_receipts_fail_closed_for_both_clients(field: str, value: Any) -> None:
    raw = dict(CORPUS["ready"], **{field: value})
    for async_mode in (False, True):
        encoded = json.dumps(raw).encode()
        response = TransportResponse(200, _json_response({}).headers, encoded)
        with pytest.raises(ProtocolError):
            invoke(
                async_mode,
                [response],
                lambda sdk: sdk.build_retention_generation(MAX, idempotency_key="key"),
            )


@pytest.mark.parametrize(
    "raw", [b'{"generation":1,"generation":2}', b"null", b"1.0", b" " * 2049, b"\xff"]
)
def test_duplicate_bad_json_and_success_specific_byte_cap(raw: bytes) -> None:
    for async_mode in (False, True):
        with pytest.raises(ProtocolError):
            invoke(
                async_mode,
                [TransportResponse(200, _json_response({}).headers, raw)],
                lambda sdk: sdk.build_retention_generation(1, idempotency_key="key"),
            )


@pytest.mark.parametrize("async_mode", [False, True])
def test_original_response_and_request_caps_are_not_bypassed_by_encoded_port(
    async_mode: bool,
) -> None:
    for status in (200, 503):
        with pytest.raises(ResponseTooLargeError):
            invoke(
                async_mode,
                [TransportResponse(status, {}, b"x" * 4097)],
                lambda sdk: sdk.build_retention_generation(1, idempotency_key="key"),
            )
    small = ClientConfig(
        base_url="https://db.example", bearer_token="secret-token", max_response_bytes=32
    )
    with pytest.raises(ResponseTooLargeError):
        invoke(
            async_mode,
            [_json_response(CORPUS["ready"])],
            lambda sdk: sdk.build_retention_generation(MAX, idempotency_key="key"),
            small,
        )
    tiny = ClientConfig(
        base_url="https://db.example", bearer_token="secret-token", max_request_bytes=1
    )
    with pytest.raises(RequestTooLargeError):
        invoke(
            async_mode,
            [],
            lambda sdk: sdk.build_retention_generation(1, idempotency_key="key"),
            tiny,
        )


@pytest.mark.parametrize("async_mode", [False, True])
def test_original_error_retains_independent_exact_frozen_progress_and_one_attempt(
    async_mode: bool,
) -> None:
    failure = copy.deepcopy(CORPUS["build_error"])
    failure["details"]["retention_build_progress_v1"] = json.dumps(CORPUS["progress"])
    with pytest.raises(ServerError) as caught:
        invoke(
            async_mode,
            [_json_response(failure, status=503)],
            lambda sdk: sdk.build_retention_generation(1, idempotency_key="key"),
        )
    error = caught.value
    original = error.raw_body
    progress = error.retention_build_progress()
    assert (
        progress is not None
        and progress.version == 1
        and progress.recovered_publication_bytes == MAX
    )
    assert progress.io is not None and progress.io.completed_write_bytes == MAX
    assert progress.remaining_candidates == 0
    field = "metadata_operations"
    with pytest.raises(FrozenInstanceError):
        setattr(progress.io, field, 0)
    assert error.raw_body == original and error.code == "IO_OPERATION_LIMIT"


@pytest.mark.parametrize(
    "raw",
    [
        "{}",
        "null",
        '{"version":2}',
        "x" * 2049,
        json.dumps(dict(CORPUS["progress"], remaining_candidates=-1)),
        json.dumps(dict(CORPUS["progress"], io={})),
        '{"version":1,"version":1}',
    ],
)
def test_invalid_progress_does_not_replace_original_error(raw: str) -> None:
    error = ServerError(503, "IO_OPERATION_LIMIT", True, "message", "trace", {}, {}, b"original")
    assert error.retention_build_progress() is None
    error.details = {"retention_build_progress_v1": raw}
    with pytest.raises(ProtocolError):
        error.retention_build_progress()
    assert error.code == "IO_OPERATION_LIMIT" and error.raw_body == b"original"


def test_default_wire_contracts_match_shared_fixture() -> None:
    for command in (
        register_command(RetentionRegisterRequest("retention.paged", '{"version":1}')),
        build_command(MAX, RetentionBuildRequest()),
        fail_command(MAX, RetentionFailRequest("BUILD_FAILED")),
    ):
        assert command[0].requires_idempotency and not command[0].requires_approval
    assert (
        json.loads(build_command(1, RetentionBuildRequest(maximum_external_scratch_bytes=0))[1])[
            "maximum_external_scratch_bytes"
        ]
        == 0
    )


@pytest.mark.parametrize("async_mode", [False, True])
def test_timeout_unknown_outcome_and_closure_never_retry(async_mode: bool) -> None:
    observed: list[TransportRequest] = []

    class TimedSync:
        def execute(self, request: TransportRequest) -> TransportResponse:
            observed.append(request)
            raise RequestTimeoutError("unknown outcome")

        def close(self) -> None:
            pass

    class TimedAsync:
        async def execute(self, request: TransportRequest) -> TransportResponse:
            observed.append(request)
            raise RequestTimeoutError("unknown outcome")

        async def aclose(self) -> None:
            pass

    if async_mode:

        async def run() -> None:
            async with AsyncClient(_config(), transport=TimedAsync()) as sdk:
                with pytest.raises(RequestTimeoutError):
                    await sdk.build_retention_generation(1, idempotency_key="original")
            with pytest.raises(InvalidRequestError):
                await sdk.build_retention_generation(1, idempotency_key="original")

        asyncio.run(run())
    else:
        with Client(_config(), transport=TimedSync()) as sdk, pytest.raises(RequestTimeoutError):
            sdk.build_retention_generation(1, idempotency_key="original")
        with pytest.raises(InvalidRequestError):
            sdk.build_retention_generation(1, idempotency_key="original")
    assert len(observed) == 1 and observed[0].headers["idempotency-key"] == "original"


def test_management_surface_is_explicitly_available_on_sync_and_async_clients() -> None:
    for client in (Client, AsyncClient):
        for operation in ("register", "build", "fail"):
            assert callable(getattr(client, f"{operation}_retention_generation", None))
