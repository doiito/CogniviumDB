"""Strict logical reads. Continuations are opaque, not authenticated by the SDK."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, cast
from urllib.parse import urlencode

from ._exact_json import load_exact_json
from ._wire import MAX_U64, _boolean, _nullable_uint, _uint
from .endpoint import Endpoint
from .errors import InvalidRequestError, ProtocolError
from .retention_models import (
    RetentionGenerationMetadata,
    RetentionGenerationsRequest,
    RetentionGenerationsResponse,
    RetentionHealthResponse,
    RetentionLifecycleState,
    RetentionReadRequest,
    RetentionRuntimePhase,
)

STATES = ("building", "ready", "active", "retired", "reclaimed", "failed")
METADATA_UINTS = ("generation", "target_seq", "base_seq", "delta_seq")
METADATA_NULLABLE = ("artifact_bytes", "activated_at", "retired_at", "reclaimed_at")
HEALTH_UINTS = (
    "catalog_revision",
    "total_generations",
    *STATES,
    "provider_config_bytes",
    "referenced_artifact_bytes",
)
HEALTH_NULLABLE = ("catalog_active_generation", "runtime_generation", "runtime_durable_head")
TOKEN_FIELDS = (
    "version",
    "catalog_epoch",
    "revision",
    "after_generation",
    "state",
    "authentication",
)


def _closed(value: Any, fields: tuple[str, ...]) -> Mapping[str, Any]:
    if not isinstance(value, dict) or set(value) != set(fields):
        raise ProtocolError("invalid retention DTO fields")
    return value


def _state(value: Any, *, nullable: bool = False) -> RetentionLifecycleState | None:
    if value is None and nullable:
        return None
    if not isinstance(value, str) or value not in STATES:
        raise ProtocolError("invalid retention lifecycle state")
    return cast(RetentionLifecycleState, value)


def _bounded(value: Any, minimum: int, maximum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise InvalidRequestError("retention integer exceeds its bound")
    return cast(int, value)


def _token(value: Any) -> Mapping[str, Any]:
    item = _closed(value, TOKEN_FIELDS)
    if _uint(item, "version", "token") != 1 or _uint(item, "after_generation", "token") == 0:
        raise ProtocolError("invalid retention continuation version/position")
    _uint(item, "revision", "token")
    _state(item["state"], nullable=True)
    for name, size in (("catalog_epoch", 16), ("authentication", 32)):
        array = item[name]
        if (
            not isinstance(array, list)
            or len(array) != size
            or any(
                isinstance(byte, bool) or not isinstance(byte, int) or not 0 <= byte <= 255
                for byte in array
            )
        ):
            raise ProtocolError("invalid retention continuation byte array")
    if len(json.dumps(item, separators=(",", ":")).encode()) > 512:
        raise ProtocolError("retention continuation exceeds its bound")
    return item


def _previous(request: RetentionGenerationsRequest) -> Mapping[str, Any] | None:
    if request.continuation is None:
        return None
    try:
        if (
            not isinstance(request.continuation, str)
            or not 1 <= len(request.continuation.encode("utf-8")) <= 512
        ):
            raise ProtocolError("invalid continuation length")
        token = _token(load_exact_json(request.continuation.encode("utf-8")))
        if token["state"] != request.state:
            raise ProtocolError("continuation filter changed")
        return token
    except (UnicodeError, ProtocolError) as error:
        raise InvalidRequestError("invalid retention continuation shape/filter") from error


def _endpoint(name: str, path: str, query: list[tuple[str, Any]], cap: int) -> Endpoint:
    encoded = urlencode(query)
    if len(encoded.encode()) > 4096:
        raise InvalidRequestError("retention query exceeds its bound")
    return Endpoint(name, "GET", path + "?" + encoded, "forbidden", False, max_response_bytes=cap)


def generations_endpoint(request: RetentionGenerationsRequest) -> Endpoint:
    if not isinstance(request, RetentionGenerationsRequest):
        raise InvalidRequestError("expected RetentionGenerationsRequest")
    try:
        _state(request.state, nullable=True)
    except ProtocolError as error:
        raise InvalidRequestError("invalid retention state") from error
    query: list[tuple[str, Any]] = [
        ("limit", _bounded(request.limit, 1, 256)),
        ("maximum_examined", _bounded(request.maximum_examined, 1, 4096)),
        ("maximum_output_bytes", _bounded(request.maximum_output_bytes, 2048, 131072)),
        ("deadline_ms", _bounded(request.deadline_ms, 1, 30000)),
    ]
    if request.state is not None:
        query.append(("state", request.state))
    _previous(request)
    if request.continuation is not None:
        query.append(("continuation", request.continuation))
    return _endpoint(
        "retention_generations", "/v1/retention/generations", query, request.maximum_output_bytes
    )


def read_endpoint(request: RetentionReadRequest, generation: int | None = None) -> Endpoint:
    if not isinstance(request, RetentionReadRequest):
        raise InvalidRequestError("expected RetentionReadRequest")
    deadline = _bounded(request.deadline_ms, 1, 30000)
    if generation is None:
        return _endpoint(
            "retention_health", "/v1/retention/health", [("deadline_ms", deadline)], 2048
        )
    generation = _bounded(generation, 1, MAX_U64)
    return _endpoint(
        "retention_generation",
        f"/v1/retention/generations/{generation}",
        [("deadline_ms", deadline)],
        2048,
    )


def generation_endpoint(generation: int, request: RetentionReadRequest) -> Endpoint:
    return read_endpoint(request, _bounded(generation, 1, MAX_U64))


def parse_metadata(value: Any, generation: int | None = None) -> RetentionGenerationMetadata:
    item = _closed(value, (*METADATA_UINTS, *METADATA_NULLABLE, "state", "has_failure"))
    parsed = RetentionGenerationMetadata(
        generation=_uint(item, "generation", "metadata"),
        state=cast(RetentionLifecycleState, _state(item["state"])),
        target_seq=_uint(item, "target_seq", "metadata"),
        base_seq=_uint(item, "base_seq", "metadata"),
        delta_seq=_uint(item, "delta_seq", "metadata"),
        artifact_bytes=_nullable_uint(item, "artifact_bytes", "metadata"),
        activated_at=_nullable_uint(item, "activated_at", "metadata"),
        retired_at=_nullable_uint(item, "retired_at", "metadata"),
        reclaimed_at=_nullable_uint(item, "reclaimed_at", "metadata"),
        has_failure=_boolean(item, "has_failure", "metadata"),
    )
    if parsed.generation == 0 or (generation is not None and parsed.generation != generation):
        raise ProtocolError("retention metadata generation mismatch")
    return parsed


def parse_health(value: Any) -> RetentionHealthResponse:
    item = _closed(value, (*HEALTH_UINTS, *HEALTH_NULLABLE, "runtime_phase", "runtime_has_error"))
    phase = item["runtime_phase"]
    if not isinstance(phase, str) or phase not in ("unavailable", "opening", "active", "fenced"):
        raise ProtocolError("invalid retention runtime phase")
    return RetentionHealthResponse(
        catalog_revision=_uint(item, "catalog_revision", "health"),
        total_generations=_uint(item, "total_generations", "health"),
        building=_uint(item, "building", "health"),
        ready=_uint(item, "ready", "health"),
        active=_uint(item, "active", "health"),
        retired=_uint(item, "retired", "health"),
        reclaimed=_uint(item, "reclaimed", "health"),
        failed=_uint(item, "failed", "health"),
        provider_config_bytes=_uint(item, "provider_config_bytes", "health"),
        referenced_artifact_bytes=_uint(item, "referenced_artifact_bytes", "health"),
        catalog_active_generation=_nullable_uint(item, "catalog_active_generation", "health"),
        runtime_generation=_nullable_uint(item, "runtime_generation", "health"),
        runtime_durable_head=_nullable_uint(item, "runtime_durable_head", "health"),
        runtime_phase=cast(RetentionRuntimePhase, phase),
        runtime_has_error=_boolean(item, "runtime_has_error", "health"),
    )


def parse_page(value: Any, request: RetentionGenerationsRequest) -> RetentionGenerationsResponse:
    item = _closed(value, ("rows", "revision", "examined", "continuation"))
    revision = _uint(item, "revision", "page")
    examined = _uint(item, "examined", "page")
    raw = item["rows"]
    if (
        not isinstance(raw, list)
        or len(raw) > request.limit
        or not len(raw) <= examined <= (request.maximum_examined)
    ):
        raise ProtocolError("retention page exceeds its row/work budget")
    previous = _previous(request)
    after = 0 if previous is None else previous["after_generation"]
    rows = tuple(parse_metadata(row) for row in raw)
    for row in rows:
        if row.generation <= after or (request.state is not None and row.state != request.state):
            raise ProtocolError("retention row order/filter mismatch")
        after = row.generation
    continuation = None
    if item["continuation"] is not None:
        token = _token(item["continuation"])
        if (
            examined == 0
            or token["revision"] != revision
            or token["state"] != request.state
            or (token["after_generation"] < after)
            or token["after_generation"]
            <= (0 if previous is None else previous["after_generation"])
        ):
            raise ProtocolError("retention continuation failed to advance")
        if previous is not None and (
            token["catalog_epoch"] != previous["catalog_epoch"] or revision != previous["revision"]
        ):
            raise ProtocolError("retention continuation epoch/revision changed")
        continuation = json.dumps(token, separators=(",", ":"))
    if previous is not None and revision != previous["revision"]:
        raise ProtocolError("retention catalog revision changed")
    return RetentionGenerationsResponse(rows, revision, examined, continuation)
