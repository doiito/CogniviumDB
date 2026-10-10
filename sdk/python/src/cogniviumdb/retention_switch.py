"""Explicit CAS switches: no observation, CAS refresh or hidden retry."""

from __future__ import annotations

import json
from dataclasses import asdict

from ._wire import MAX_U64
from .endpoint import Endpoint
from .errors import InvalidRequestError
from .retention import _bounded
from .retention_write import _endpoint
from .retention_write_models import RetentionSwitchLimits, RetentionSwitchRequest


def switch_command(
    generation: int, request: RetentionSwitchRequest, *, rollback: bool
) -> tuple[Endpoint, bytes]:
    identity = _bounded(generation, 1, MAX_U64)
    if type(request) is not RetentionSwitchRequest:
        raise InvalidRequestError("expected RetentionSwitchRequest")
    expected = request.expected_active
    if expected is None:
        if rollback:
            raise InvalidRequestError("rollback requires explicit expected active generation")
    elif _bounded(expected, 1, MAX_U64) == identity:
        raise InvalidRequestError("retention switch cannot target its expected active generation")
    if type(request.limits) is not RetentionSwitchLimits:
        raise InvalidRequestError("expected RetentionSwitchLimits")
    limits = asdict(request.limits)
    for name, value in limits.items():
        maximum = 604800000 if name == "deadline_ms" else MAX_U64
        if name == "maximum_tail_commits":
            maximum = 64
        _bounded(value, 1, maximum)
    return (
        _endpoint("rollback" if rollback else "activate", identity),
        json.dumps({"expected_active": expected, "limits": limits}, separators=(",", ":")).encode(),
    )
