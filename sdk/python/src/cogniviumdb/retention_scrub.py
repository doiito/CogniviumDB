"""One fresh bounded physical check per invocation; no key, retry or proof cache."""

from __future__ import annotations

import json
import math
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
from .retention_limits import validate_limits
from .retention_scrub_models import (
    RetentionInspectionLimits,
    RetentionScrubRequest,
    RetentionScrubResponse,
)
from .transport import TransportRequest, TransportResponse

UINT_FIELDS = (
    "generation",
    "base_seq",
    "catalog_revision",
    "checked_artifacts",
    "checked_dependencies",
    "checked_pages",
    "checked_bytes",
    "examined_candidates",
    "logical_io_bytes",
    "device_read_bytes",
    "device_write_bytes",
    "device_metadata_operations",
)


def scrub_command(
    generation: int, request: RetentionScrubRequest
) -> tuple[Endpoint, bytes, RetentionInspectionLimits]:
    identity = _bounded(generation, 1, MAX_U64)
    if (
        type(request) is not RetentionScrubRequest
        or type(request.limits) is not RetentionInspectionLimits
    ):
        raise InvalidRequestError("expected RetentionScrubRequest and RetentionInspectionLimits")
    limits = asdict(request.limits)
    validate_limits(limits)
    return (
        Endpoint(
            "retention_scrub",
            "POST",
            f"/v1/retention/generations/{identity}/scrub",
            "required",
            False,
            max_response_bytes=4096,
        ),
        json.dumps({"limits": limits}, separators=(",", ":")).encode(),
        RetentionInspectionLimits(**limits),
    )


def prepare_scrub(
    config: ClientConfig,
    command: tuple[Endpoint, bytes, RetentionInspectionLimits],
    timeout: float | None,
) -> TransportRequest:
    if timeout is not None and (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or timeout <= 0
        or timeout > MAX_TIMEOUT_SECONDS
        or not math.isfinite(timeout)
    ):
        raise InvalidRequestError("invalid retention transport timeout")
    return prepare_encoded_request(config, command[0], command[1], RequestOptions(timeout=timeout))


def parse_scrub(
    body: bytes, generation: int, limits: RetentionInspectionLimits
) -> RetentionScrubResponse:
    if len(body) > 2048:
        raise ProtocolError("retention scrub proof byte limit")
    item = _closed(load_exact_json(body), (*UINT_FIELDS, "state", "scope", "full_artifact"))
    values = {name: _uint(item, name, "scrub") for name in UINT_FIELDS}
    if (
        values["generation"] != generation
        or item["state"] not in ("ready", "active", "retired")
        or item["scope"] != "base_artifact"
        or not _boolean(item, "full_artifact", "scrub")
        or values["checked_artifacts"] == 0
        or values["device_write_bytes"] != 0
        or values["examined_candidates"] > limits.maximum_candidates
        or values["logical_io_bytes"] > limits.maximum_logical_io_bytes
        or values["device_read_bytes"] > limits.maximum_device_io_bytes
        or values["device_metadata_operations"] > limits.maximum_metadata_operations
    ):
        raise ProtocolError("incomplete or over-budget retention base proof")
    return RetentionScrubResponse(
        generation=values["generation"],
        base_seq=values["base_seq"],
        catalog_revision=values["catalog_revision"],
        checked_artifacts=values["checked_artifacts"],
        checked_dependencies=values["checked_dependencies"],
        checked_pages=values["checked_pages"],
        checked_bytes=values["checked_bytes"],
        examined_candidates=values["examined_candidates"],
        logical_io_bytes=values["logical_io_bytes"],
        device_read_bytes=values["device_read_bytes"],
        device_write_bytes=values["device_write_bytes"],
        device_metadata_operations=values["device_metadata_operations"],
        state=cast(Literal["ready", "active", "retired"], item["state"]),
        scope="base_artifact",
        full_artifact=True,
    )


def decode_scrub(
    config: ClientConfig,
    command: tuple[Endpoint, bytes, RetentionInspectionLimits],
    response: TransportResponse,
    generation: int,
) -> RetentionScrubResponse:
    result = decode_response(
        config,
        command[0],
        response,
        decode_success=lambda body: parse_scrub(body, generation, command[2]),
    )
    if not isinstance(result, ApiResponse) or not isinstance(result.value, RetentionScrubResponse):
        raise ProtocolError("retention scrub returned an invalid response")
    return result.value
