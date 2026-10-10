"""One-attempt fixed management commands. Provider options stay original JSON."""

from __future__ import annotations

import json
import math
import re
from dataclasses import asdict
from typing import Literal, cast

from ._core import RequestOptions, decode_response, prepare_encoded_request
from ._exact_json import load_exact_json
from ._wire import MAX_U64, _boolean, _uint
from .config import MAX_TIMEOUT_SECONDS, ClientConfig
from .endpoint import Endpoint
from .errors import InvalidRequestError, ProtocolError
from .models import ApiResponse
from .retention import _bounded, _closed
from .retention_write_models import (
    RetentionBuildRequest,
    RetentionFailRequest,
    RetentionRegisterRequest,
    RetentionWriteResponse,
)
from .transport import TransportRequest, TransportResponse


def options(key: str, timeout: float | None) -> None:
    if (
        not isinstance(key, str)
        or not 1 <= len(key) <= 512
        or key.strip() != key
        or not key.isascii()
        or any(ord(c) < 32 or ord(c) == 127 for c in key)
    ):
        raise InvalidRequestError("invalid retention idempotency key")
    if timeout is not None and (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or timeout <= 0
        or timeout > MAX_TIMEOUT_SECONDS
        or not math.isfinite(timeout)
    ):
        raise InvalidRequestError("invalid retention transport timeout")


def prepare_write(
    config: ClientConfig, command: tuple[Endpoint, bytes], key: str, timeout: float | None
) -> TransportRequest:
    options(key, timeout)
    return prepare_encoded_request(
        config, command[0], command[1], RequestOptions(idempotency_key=key, timeout=timeout)
    )


def decode_write(
    config: ClientConfig,
    endpoint: Endpoint,
    response: TransportResponse,
    state: str,
    generation: int | None,
) -> RetentionWriteResponse:
    result = decode_response(
        config,
        endpoint,
        response,
        decode_success=lambda body: parse_receipt(body, state, generation),
    )
    if not isinstance(result, ApiResponse) or not isinstance(result.value, RetentionWriteResponse):
        raise ProtocolError("retention write returned an invalid response")
    return result.value


def _endpoint(operation: str, generation: int | None = None) -> Endpoint:
    path = "/v1/retention/generations"
    if generation is not None:
        path += f"/{_bounded(generation, 1, MAX_U64)}/{operation}"
    return Endpoint(
        f"retention_{operation}", "POST", path, "required", True, max_response_bytes=4096
    )


def _raw_object(raw: str) -> bytes:
    if not isinstance(raw, str) or not 1 <= len(raw) <= 65536:
        raise InvalidRequestError("invalid retention provider options length")
    try:
        encoded = raw.encode("utf-8")
        if len(encoded) > 65536:
            raise ValueError("options byte limit")
        depth = 0
        quoted = escaped = False
        for char in raw:
            if quoted:
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == '"':
                    quoted = False
            elif char == '"':
                quoted = True
            elif char in "[{":
                depth += 1
                if depth > 128:
                    raise ValueError("options depth limit")
            elif char in "]}":
                depth -= 1

        def invalid_constant(value: str) -> None:
            raise ValueError("non-JSON literal")

        parsed = json.loads(
            raw, parse_int=lambda _: 0, parse_float=lambda _: 0, parse_constant=invalid_constant
        )
        if not isinstance(parsed, dict):
            raise ValueError("options must be an object")
        return encoded
    except (UnicodeError, ValueError, RecursionError) as error:
        raise InvalidRequestError("invalid bounded retention options JSON object") from error


def register_command(request: RetentionRegisterRequest) -> tuple[Endpoint, bytes]:
    if type(request) is not RetentionRegisterRequest:
        raise InvalidRequestError("expected RetentionRegisterRequest")
    if (
        not isinstance(request.provider, str)
        or len(request.provider) > 128
        or re.fullmatch(r"[A-Za-z0-9_.-]+", request.provider) is None
    ):
        raise InvalidRequestError("invalid retention provider")
    deadline = _bounded(request.deadline_ms, 1, 30000)
    raw = _raw_object(request.options_json)
    body = (
        b'{"provider":'
        + json.dumps(request.provider).encode()
        + b',"options":'
        + raw
        + b',"deadline_ms":'
        + str(deadline).encode()
        + b"}"
    )
    if len(body) > 66048:
        raise InvalidRequestError("retention body byte limit")
    return _endpoint("register"), body


def build_command(generation: int, request: RetentionBuildRequest) -> tuple[Endpoint, bytes]:
    endpoint = _endpoint("build", _bounded(generation, 1, MAX_U64))
    if type(request) is not RetentionBuildRequest:
        raise InvalidRequestError("expected RetentionBuildRequest")
    fields = asdict(request)
    for name, value in fields.items():
        minimum = 0 if name == "maximum_external_scratch_bytes" else 1
        _bounded(value, minimum, 604800000 if name == "deadline_ms" else MAX_U64)
    return endpoint, json.dumps(fields, separators=(",", ":")).encode()


def fail_command(generation: int, request: RetentionFailRequest) -> tuple[Endpoint, bytes]:
    endpoint = _endpoint("fail", _bounded(generation, 1, MAX_U64))
    if type(request) is not RetentionFailRequest:
        raise InvalidRequestError("expected RetentionFailRequest")
    if (
        not isinstance(request.failure_code, str)
        or len(request.failure_code) > 64
        or re.fullmatch(r"[A-Z][A-Z0-9_]*", request.failure_code) is None
    ):
        raise InvalidRequestError("invalid retention failure code")
    _bounded(request.deadline_ms, 1, 30000)
    return endpoint, json.dumps(asdict(request), separators=(",", ":")).encode()


def parse_receipt(body: bytes, state: str, generation: int | None) -> RetentionWriteResponse:
    if len(body) > 2048:
        raise ProtocolError("retention receipt byte limit")
    item = _closed(
        load_exact_json(body),
        ("generation", "state", "commit_seq", "trace_id", "idempotent_replay"),
    )
    identity = _uint(item, "generation", "receipt")
    commit = _uint(item, "commit_seq", "receipt")
    trace = item["trace_id"]
    try:
        valid_trace = (
            isinstance(trace, str)
            and 1 <= len(trace.encode("utf-8")) <= 128
            and trace.strip() == trace
            and not any(ord(c) < 32 or ord(c) == 127 for c in trace)
        )
    except UnicodeError:
        valid_trace = False
    if (
        identity == 0
        or commit == 0
        or item["state"] != state
        or not valid_trace
        or (generation is not None and identity != generation)
    ):
        raise ProtocolError("invalid original retention receipt")
    return RetentionWriteResponse(
        identity,
        cast(Literal["building", "ready", "failed", "active"], state),
        commit,
        trace,
        _boolean(item, "idempotent_replay", "receipt"),
    )
