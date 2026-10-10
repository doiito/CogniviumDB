"""Bounded fixed commands, shared by both Clients; no implicit recovery."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import asdict, fields
from typing import Any, TypeVar, cast

from ._core import decode_response
from ._exact_json import load_exact_json
from ._wire import MAX_U64
from .config import ClientConfig
from .endpoint import Endpoint
from .errors import InvalidRequestError, ProtocolError
from .models import ApiResponse
from .retention import _bounded, _closed
from .retention_limits import validate_limits
from .retention_reclamation_models import (
    RetentionDiscardFailedRequest,
    RetentionReclaimRequest,
    RetentionTerminalKind,
)
from .retention_scrub_models import RetentionInspectionLimits
from .transport import TransportResponse

TerminalCommand = tuple[Endpoint, bytes, RetentionTerminalKind, tuple[int, ...]]
T = TypeVar("T")


def endpoint(path: str, cap: int, keyed: bool) -> Endpoint:
    return Endpoint(
        "retention_" + path,
        "POST",
        "/v1/retention/" + path,
        "required",
        keyed,
        max_response_bytes=cap,
    )


def inspection_limits(value: RetentionInspectionLimits) -> RetentionInspectionLimits:
    if type(value) is not RetentionInspectionLimits:
        raise InvalidRequestError("expected RetentionInspectionLimits")
    wire = asdict(value)
    validate_limits(wire)
    return RetentionInspectionLimits(**wire)


def terminal_command(
    request: RetentionReclaimRequest | RetentionDiscardFailedRequest, *, reclaim: bool
) -> TerminalCommand:
    if type(request) is not (RetentionReclaimRequest if reclaim else RetentionDiscardFailedRequest):
        raise InvalidRequestError("invalid retention terminal request type")
    generations = request.generations
    if type(generations) is not tuple or not 1 <= len(generations) <= 256:
        raise InvalidRequestError("terminal set must be a bounded immutable tuple")
    previous = 0
    for generation in generations:
        value = _bounded(generation, 1, MAX_U64)
        if value <= previous:
            raise InvalidRequestError("terminal set must be strictly ascending")
        previous = value
    limits = inspection_limits(request.limits)
    wire: dict[str, Any] = {
        "generations": generations,
        "expected_catalog_revision": _bounded(request.expected_catalog_revision, 1, MAX_U64),
        "limits": asdict(limits),
    }
    if reclaim:
        assert isinstance(request, RetentionReclaimRequest)
        wire["minimum_retired_commits"] = _bounded(request.minimum_retired_commits, 1, MAX_U64)
    operation: RetentionTerminalKind = "reclaim_retired" if reclaim else "discard_failed"
    return (
        endpoint("reclaim" if reclaim else "discard-failed", 8192, True),
        json.dumps(wire, separators=(",", ":")).encode(),
        operation,
        generations,
    )


def decode_reclamation(
    config: ClientConfig,
    target: Endpoint,
    response: TransportResponse,
    parser: Callable[[bytes], T],
) -> T:
    result = decode_response(config, target, response, decode_success=parser)
    if not isinstance(result, ApiResponse):
        raise ProtocolError("retention reclamation returned bytes")
    return cast(T, result.value)


def encode_retention_reclaim_request(request: RetentionReclaimRequest) -> str:
    return terminal_command(request, reclaim=True)[1].decode()


def encode_retention_discard_failed_request(request: RetentionDiscardFailedRequest) -> str:
    return terminal_command(request, reclaim=False)[1].decode()


def _decode_request(
    text: str, reclaim: bool
) -> RetentionReclaimRequest | RetentionDiscardFailedRequest:
    try:
        if not isinstance(text, str) or len(text) > 8192 or len(text.encode()) > 8192:
            raise InvalidRequestError("invalid persisted terminal request length")
        required = ("generations", "expected_catalog_revision", "limits") + (
            ("minimum_retired_commits",) if reclaim else ()
        )
        wire = _closed(load_exact_json(text.encode()), required)
        limits = _closed(
            wire["limits"], tuple(field.name for field in fields(RetentionInspectionLimits))
        )
        if not isinstance(wire["generations"], list):
            raise InvalidRequestError("invalid persisted terminal set")
        arguments = {
            **wire,
            "generations": tuple(wire["generations"]),
            "limits": RetentionInspectionLimits(**limits),
        }
        request = (
            RetentionReclaimRequest(**arguments)
            if reclaim
            else RetentionDiscardFailedRequest(**arguments)
        )
        terminal_command(request, reclaim=reclaim)
        return request
    except (ProtocolError, UnicodeError, TypeError) as error:
        raise InvalidRequestError("invalid persisted terminal request") from error


def decode_retention_reclaim_request(text: str) -> RetentionReclaimRequest:
    return cast(RetentionReclaimRequest, _decode_request(text, True))


def decode_retention_discard_failed_request(text: str) -> RetentionDiscardFailedRequest:
    return cast(RetentionDiscardFailedRequest, _decode_request(text, False))
