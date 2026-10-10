"""Advisory frozen-head pages, never a claim or payload-health proof."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import asdict, replace
from typing import Any, cast

from ._exact_json import load_exact_json
from ._wire import MAX_U64, _nullable_uint, _uint
from .endpoint import Endpoint
from .errors import InvalidRequestError, ProtocolError
from .retention import _bounded, _closed, _state, _token
from .retention_reclamation import endpoint, inspection_limits
from .retention_reclamation_models import (
    RetentionReclamationDisposition,
    RetentionReclamationPlanRequest,
    RetentionReclamationPlanResponse,
    RetentionReclamationPlanRow,
)


def token(value: Any) -> Mapping[str, Any]:
    item = _closed(value, ("cursor", "observed_head"))
    cursor = _token(item["cursor"])
    _uint(item, "observed_head", "plan token")
    if cursor["state"] is not None or len(json.dumps(item, separators=(",", ":")).encode()) > 512:
        raise ProtocolError("invalid retention plan continuation")
    return item


def previous(encoded: str | None) -> Mapping[str, Any] | None:
    if encoded is None:
        return None
    try:
        if not isinstance(encoded, str) or not 1 <= len(encoded.encode()) <= 512:
            raise ProtocolError("invalid plan token length")
        return token(load_exact_json(encoded.encode()))
    except (ProtocolError, UnicodeError) as error:
        raise InvalidRequestError("invalid retention plan continuation") from error


def plan_command(
    request: RetentionReclamationPlanRequest,
) -> tuple[Endpoint, bytes, RetentionReclamationPlanRequest]:
    if type(request) is not RetentionReclamationPlanRequest or request.operation not in (
        "reclaim_retired",
        "discard_failed",
    ):
        raise InvalidRequestError("expected explicit reclamation plan operation")
    _bounded(request.minimum_retired_commits, 1, MAX_U64)
    if request.operation == "discard_failed" and request.minimum_retired_commits != 1:
        raise InvalidRequestError("discard plan grace must remain 1")
    _bounded(request.limit, 1, 256)
    _bounded(request.maximum_examined, 1, 4096)
    _bounded(request.maximum_output_bytes, 4096, 131072)
    previous(request.continuation)
    request = replace(request, limits=inspection_limits(request.limits))
    return (
        endpoint("reclamation-plan", request.maximum_output_bytes, False),
        json.dumps(asdict(request), separators=(",", ":")).encode(),
        request,
    )


def parse_plan(
    body: bytes, request: RetentionReclamationPlanRequest
) -> RetentionReclamationPlanResponse:
    item = _closed(
        load_exact_json(body),
        (
            "operation",
            "revision",
            "observed_head",
            "minimum_retired_commits",
            "examined",
            "rows",
            "continuation",
        ),
    )
    revision, head, grace, examined = (
        _uint(item, name, "plan")
        for name in ("revision", "observed_head", "minimum_retired_commits", "examined")
    )
    raw = item["rows"]
    old = previous(request.continuation)
    if (
        item["operation"] != request.operation
        or grace != request.minimum_retired_commits
        or not isinstance(raw, list)
        or len(raw) > request.limit
        or not len(raw) <= examined <= request.maximum_examined
        or (
            old is not None
            and (old["observed_head"] != head or old["cursor"]["revision"] != revision)
        )
    ):
        raise ProtocolError("invalid retention plan policy or page bound")
    after = 0 if old is None else old["cursor"]["after_generation"]
    rows = []
    for value in raw:
        row = _closed(value, ("generation", "state", "retired_at", "artifact_bytes", "disposition"))
        generation = _uint(row, "generation", "plan row")
        state = _state(row["state"])
        if generation <= after or state is None:
            raise ProtocolError("invalid retention plan row order")
        after = generation
        retired_at = _nullable_uint(row, "retired_at", "plan row")
        disposition = row["disposition"]
        expected = "retired" if request.operation == "reclaim_retired" else "failed"
        if state != expected:
            valid = disposition == "incompatible_lifecycle"
        elif state == "retired":
            if retired_at is None or retired_at > head:
                raise ProtocolError("invalid plan retirement head")
            valid = (
                disposition == "grace_pending"
                if head - retired_at < grace
                else disposition in ("eligible", "busy")
            )
        else:
            valid = disposition in ("eligible", "busy")
        if not valid:
            raise ProtocolError("invalid plan lifecycle disposition")
        rows.append(
            RetentionReclamationPlanRow(
                generation,
                state,
                retired_at,
                _nullable_uint(row, "artifact_bytes", "plan row"),
                cast(RetentionReclamationDisposition, disposition),
            )
        )
    continuation = None
    if item["continuation"] is not None:
        next_token = token(item["continuation"])
        cursor = next_token["cursor"]
        if (
            examined == 0
            or next_token["observed_head"] != head
            or cursor["revision"] != revision
            or cursor["after_generation"] < after
            or cursor["after_generation"]
            <= (0 if old is None else old["cursor"]["after_generation"])
            or (old is not None and cursor["catalog_epoch"] != old["cursor"]["catalog_epoch"])
        ):
            raise ProtocolError("invalid retention plan continuation progress")
        continuation = json.dumps(next_token, separators=(",", ":"))
    return RetentionReclamationPlanResponse(
        request.operation, revision, head, grace, examined, tuple(rows), continuation
    )
