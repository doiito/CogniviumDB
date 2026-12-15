"""Pure exact requests and bounded responses shared by sync/async clients."""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from dataclasses import asdict
from typing import Literal, TypeVar, cast

from ._core import decode_response
from ._exact_json import load_exact_json
from ._wire import MAX_U64, _boolean, _uint
from .config import ClientConfig
from .endpoint import Endpoint
from .errors import InvalidRequestError, ProtocolError
from .models import ApiResponse
from .retention import _bounded, _closed
from .retention_catch_up_models import (
    RetentionCatchUpCancelled,
    RetentionCatchUpRequest,
    RetentionCatchUpResponse,
    RetentionCatchUpSessionRequest,
    RetentionCatchUpSessionResponse,
    RetentionCatchUpSessionSwitchRequest,
)
from .retention_limits import validate_limits
from .retention_scrub import UINT_FIELDS
from .retention_write import parse_receipt
from .retention_write_models import RetentionSwitchLimits, RetentionWriteResponse
from .transport import TransportResponse

T = TypeVar("T")
UINTS = (*UINT_FIELDS, "observed_head", "examined_commits", "applied_commits", "applied_mutations")


def session_id(value: object, *, response: bool = False) -> str:
    if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{32}", value) is None:
        error = ProtocolError if response else InvalidRequestError
        raise error("invalid retention catch-up session")
    return value


def command(action: str, request: object) -> tuple[Endpoint, bytes]:
    if action == "prepare":
        if type(request) is not RetentionCatchUpRequest:
            raise InvalidRequestError("expected RetentionCatchUpRequest")
        _bounded(request.generation, 1, MAX_U64)
        if type(request.limits) is not RetentionSwitchLimits:
            raise InvalidRequestError("expected RetentionSwitchLimits")
        validate_limits(asdict(request.limits))
    elif action in ("activate", "rollback"):
        if type(request) is not RetentionCatchUpSessionSwitchRequest:
            raise InvalidRequestError("expected RetentionCatchUpSessionSwitchRequest")
        session_id(request.session)
        if request.expected_active is None:
            if action == "rollback":
                raise InvalidRequestError("rollback requires expected active generation")
        else:
            _bounded(request.expected_active, 1, MAX_U64)
    elif action in ("status", "advance", "refresh", "cancel"):
        if type(request) is not RetentionCatchUpSessionRequest:
            raise InvalidRequestError("expected RetentionCatchUpSessionRequest")
        session_id(request.session)
    else:
        raise InvalidRequestError("invalid retention catch-up operation")
    endpoint = Endpoint(
        f"retention_catch_up_{action}",
        "POST",
        "/v1/retention/catch-up" + ("" if action == "prepare" else f"/{action}"),
        "required",
        action in ("activate", "rollback"),
        max_response_bytes=4096,
    )
    return endpoint, json.dumps(asdict(request), separators=(",", ":")).encode()


def observation(item: object) -> RetentionCatchUpResponse:
    value = _closed(item, (*UINTS, "state", "full_artifact"))
    numbers = {name: _uint(value, name, "catch-up") for name in UINTS}
    minimum = numbers["examined_commits"] + numbers["applied_mutations"]
    if (
        numbers["generation"] == 0
        or value["state"] not in ("ready", "active", "retired")
        or not _boolean(value, "full_artifact", "catch-up")
        or numbers["checked_artifacts"] == 0
        or numbers["device_write_bytes"] != 0
        or numbers["observed_head"] - numbers["base_seq"] != numbers["examined_commits"]
        or numbers["applied_commits"] > numbers["examined_commits"]
        or minimum > MAX_U64
        or minimum > numbers["examined_candidates"]
    ):
        raise ProtocolError("invalid retention catch-up observation")
    return RetentionCatchUpResponse(
        **numbers,
        state=cast(Literal["ready", "active", "retired"], value["state"]),
        full_artifact=True,
    )


def parse_session(
    body: bytes, request: RetentionCatchUpRequest | RetentionCatchUpSessionRequest
) -> RetentionCatchUpSessionResponse:
    _cap(body)
    item = _closed(load_exact_json(body), ("session", "observation"))
    identity = session_id(item["session"], response=True)
    result = observation(item["observation"])
    if isinstance(request, RetentionCatchUpRequest):
        limits = request.limits
        if (
            result.generation != request.generation
            or result.examined_candidates > limits.maximum_candidates
            or result.logical_io_bytes > limits.maximum_logical_io_bytes
            or result.device_read_bytes > limits.maximum_device_io_bytes
            or result.device_metadata_operations > limits.maximum_metadata_operations
        ):
            raise ProtocolError("invalid or over-budget retention catch-up response")
    elif identity != request.session:
        raise ProtocolError("retention catch-up response session differs")
    return RetentionCatchUpSessionResponse(identity, result)


def parse_refresh(body: bytes) -> RetentionCatchUpResponse:
    _cap(body)
    result = observation(load_exact_json(body))
    if result.state != "active":
        raise ProtocolError("retention refresh requires Active observation")
    return result


def parse_cancel(body: bytes) -> RetentionCatchUpCancelled:
    _cap(body)
    item = _closed(load_exact_json(body), ("released",))
    if not _boolean(item, "released", "catch-up"):
        raise ProtocolError("retention cancellation did not confirm release")
    return RetentionCatchUpCancelled(True)


def parse_switch(
    body: bytes, request: RetentionCatchUpSessionSwitchRequest
) -> RetentionWriteResponse:
    result = parse_receipt(body, "active", None)
    if result.generation == request.expected_active:
        raise ProtocolError("retention catch-up switch returned expected active generation")
    return result


def decode(
    config: ClientConfig,
    endpoint: Endpoint,
    response: TransportResponse,
    parser: Callable[[bytes], T],
) -> T:
    result = decode_response(config, endpoint, response, decode_success=parser)
    if not isinstance(result, ApiResponse):
        raise ProtocolError("retention catch-up returned bytes")
    return cast(T, result.value)


def _cap(body: bytes) -> None:
    if len(body) > 4096:
        raise ProtocolError("retention catch-up response byte limit")
