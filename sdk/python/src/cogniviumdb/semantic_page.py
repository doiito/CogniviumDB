"""Bounded single-page reads for durable semantic derivations and projections."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast
from urllib.parse import urlencode

from ._core import decode_response
from .config import ClientConfig
from .endpoint import Endpoint, _path_segment
from .errors import InvalidRequestError, ProtocolError
from .models import ApiResponse
from .schema_page import _load_general_json, _uint
from .transport import TransportResponse

MAX_SEMANTIC_PAGE_ROWS = 64
MAX_SEMANTIC_PAGE_EXAMINED = 65_536
MAX_SEMANTIC_PAGE_CONTINUATION_BYTES = 256
MAX_SEMANTIC_PAGE_OUTPUT_BYTES = 16 * 1024 * 1024


@dataclass(frozen=True)
class SemanticDerivedPageRequest:
    snapshot_seq: int | None = None
    continuation: str | None = None
    limit: int = 16
    maximum_examined: int = 4096
    maximum_output_bytes: int = 4 * 1024 * 1024
    deadline_ms: int = 1000


@dataclass(frozen=True)
class ProjectionRowsPageRequest:
    generation: int | None = None
    continuation: str | None = None
    limit: int = 16
    maximum_examined: int = 4096
    maximum_output_bytes: int = 4 * 1024 * 1024
    deadline_ms: int = 1000


@dataclass(frozen=True)
class SemanticDerivedPage:
    rows: tuple[dict[str, Any], ...]
    snapshot_seq: int
    examined: int
    continuation: str | None


@dataclass(frozen=True)
class ProjectionRowsPage:
    rows: tuple[dict[str, Any], ...]
    snapshot_seq: int
    generation: int
    examined: int
    continuation: str | None


def semantic_derived_page_endpoint(
    document_id: str, request: SemanticDerivedPageRequest
) -> Endpoint:
    _validate_resource(document_id)
    _validate_derived_request(request)
    query = _query(
        request.limit,
        request.maximum_examined,
        request.maximum_output_bytes,
        request.deadline_ms,
        request.continuation,
        ("snapshot_seq", request.snapshot_seq),
    )
    return Endpoint(
        "semantic_derived_page",
        "GET",
        f"/v1/semantic/documents/{_path_segment(document_id)}/derived/pages?{query}",
        "forbidden",
        False,
        max_response_bytes=request.maximum_output_bytes,
    )


def projection_rows_page_endpoint(
    projection_set_id: str, request: ProjectionRowsPageRequest
) -> Endpoint:
    _validate_resource(projection_set_id)
    _validate_projection_request(request)
    query = _query(
        request.limit,
        request.maximum_examined,
        request.maximum_output_bytes,
        request.deadline_ms,
        request.continuation,
        ("generation", request.generation),
    )
    return Endpoint(
        "projection_rows_page",
        "GET",
        f"/v1/projections/{_path_segment(projection_set_id)}/rows/pages?{query}",
        "forbidden",
        False,
        max_response_bytes=request.maximum_output_bytes,
    )


def parse_semantic_derived_page(
    body: bytes, document_id: str, request: SemanticDerivedPageRequest
) -> SemanticDerivedPage:
    _validate_resource(document_id)
    _validate_derived_request(request)
    envelope = _envelope(body, request.maximum_output_bytes, 4)
    rows, snapshot, examined, continuation = _common(
        envelope, request.limit, request.maximum_examined
    )
    if request.snapshot_seq is not None and request.snapshot_seq != snapshot:
        raise _protocol()
    for row in rows:
        _derived_row(row, document_id, snapshot)
    return SemanticDerivedPage(tuple(rows), snapshot, examined, continuation)


def parse_projection_rows_page(
    body: bytes, projection_set_id: str, request: ProjectionRowsPageRequest
) -> ProjectionRowsPage:
    _validate_resource(projection_set_id)
    _validate_projection_request(request)
    envelope = _envelope(body, request.maximum_output_bytes, 5)
    rows, snapshot, examined, continuation = _common(
        envelope, request.limit, request.maximum_examined
    )
    generation = _unsigned(envelope["generation"])
    if generation == 0 or (request.generation is not None and request.generation != generation):
        raise _protocol()
    for row in rows:
        _projection_row(row, projection_set_id, generation, snapshot)
    return ProjectionRowsPage(tuple(rows), snapshot, generation, examined, continuation)


def decode_semantic_derived_page(
    config: ClientConfig,
    endpoint: Endpoint,
    response: TransportResponse,
    document_id: str,
    request: SemanticDerivedPageRequest,
) -> SemanticDerivedPage:
    result = decode_response(
        config,
        endpoint,
        response,
        decode_success=lambda body: parse_semantic_derived_page(body, document_id, request),
    )
    if not isinstance(result, ApiResponse) or not isinstance(result.value, SemanticDerivedPage):
        raise ProtocolError("semantic derived page endpoint returned an invalid response")
    return result.value


def decode_projection_rows_page(
    config: ClientConfig,
    endpoint: Endpoint,
    response: TransportResponse,
    projection_set_id: str,
    request: ProjectionRowsPageRequest,
) -> ProjectionRowsPage:
    result = decode_response(
        config,
        endpoint,
        response,
        decode_success=lambda body: parse_projection_rows_page(body, projection_set_id, request),
    )
    if not isinstance(result, ApiResponse) or not isinstance(result.value, ProjectionRowsPage):
        raise ProtocolError("projection rows page endpoint returned an invalid response")
    return result.value


def _query(
    limit: int,
    maximum_examined: int,
    maximum_output_bytes: int,
    deadline_ms: int,
    continuation: str | None,
    selector: tuple[str, int | None],
) -> str:
    query: list[tuple[str, str | int]] = []
    if selector[1] is not None:
        query.append((selector[0], selector[1]))
    query.extend(
        (
            ("limit", limit),
            ("maximum_examined", maximum_examined),
            ("maximum_output_bytes", maximum_output_bytes),
            ("deadline_ms", deadline_ms),
        )
    )
    if continuation is not None:
        query.append(("continuation", continuation))
    return urlencode(query)


def _validate_derived_request(request: SemanticDerivedPageRequest) -> None:
    if type(request) is not SemanticDerivedPageRequest:
        raise InvalidRequestError("expected SemanticDerivedPageRequest")
    if request.snapshot_seq is not None:
        _selector(request.snapshot_seq, positive=False)
    _validate_request(request)


def _validate_projection_request(request: ProjectionRowsPageRequest) -> None:
    if type(request) is not ProjectionRowsPageRequest:
        raise InvalidRequestError("expected ProjectionRowsPageRequest")
    if request.generation is not None:
        _selector(request.generation, positive=True)
    _validate_request(request)


def _validate_request(request: SemanticDerivedPageRequest | ProjectionRowsPageRequest) -> None:
    if (
        type(request.limit) is not int
        or not 1 <= request.limit <= MAX_SEMANTIC_PAGE_ROWS
        or type(request.maximum_examined) is not int
        or not 1 <= request.maximum_examined <= MAX_SEMANTIC_PAGE_EXAMINED
        or type(request.maximum_output_bytes) is not int
        or not 2048 <= request.maximum_output_bytes <= MAX_SEMANTIC_PAGE_OUTPUT_BYTES
        or type(request.deadline_ms) is not int
        or not 1 <= request.deadline_ms <= 30_000
        or (
            request.continuation is not None
            and (
                type(request.continuation) is not str
                or not _valid_continuation(request.continuation)
            )
        )
    ):
        raise _invalid()


def _selector(value: int, *, positive: bool) -> None:
    if type(value) is not int or not (1 if positive else 0) <= value <= (1 << 64) - 1:
        raise _invalid()


def _validate_resource(value: str) -> None:
    if type(value) is not str:
        raise _invalid()
    try:
        length = len(value.encode("utf-8"))
    except UnicodeEncodeError as error:
        raise _invalid() from error
    if not 1 <= length <= 1024:
        raise _invalid()


def _envelope(body: bytes, maximum_bytes: int, fields: int) -> dict[str, Any]:
    try:
        value = _load_general_json(
            body, max_bytes=maximum_bytes, max_nodes=maximum_bytes, max_depth=128
        )
    except ProtocolError as error:
        raise _protocol() from error
    if type(value) is not dict or len(value) != fields:
        raise _protocol()
    required = {"rows", "snapshot_seq", "examined", "continuation"}
    if fields == 5:
        required.add("generation")
    if set(value) != required:
        raise _protocol()
    return cast(dict[str, Any], value)


def _common(
    envelope: dict[str, Any], limit: int, maximum_examined: int
) -> tuple[list[dict[str, Any]], int, int, str | None]:
    rows = envelope["rows"]
    snapshot = _unsigned(envelope["snapshot_seq"])
    examined = _unsigned(envelope["examined"])
    continuation = envelope["continuation"]
    if (
        type(rows) is not list
        or len(rows) > limit
        or examined > maximum_examined
        or len(rows) > examined
        or (
            continuation is not None
            and (examined == 0 or not _valid_continuation_value(continuation))
        )
    ):
        raise _protocol()
    parsed: list[dict[str, Any]] = []
    for row in rows:
        if type(row) is not dict:
            raise _protocol()
        parsed.append(cast(dict[str, Any], row))
    return parsed, snapshot, examined, cast(str | None, continuation)


def _derived_row(row: dict[str, Any], document_id: str, snapshot: int) -> None:
    if (
        _string(row, "semantic_document_id") != document_id
        or type(row.get("statement")) is not dict
    ):
        raise _protocol()
    _string(row, "tenant_id")
    _string(row, "ontology_id")
    _positive(row, "semantic_document_version")
    _positive(row, "ontology_generation")
    _visibility(row, snapshot)


def _projection_row(
    row: dict[str, Any], projection_set_id: str, generation: int, snapshot: int
) -> None:
    if (
        _string(row, "projection_set_id") != projection_set_id
        or _positive(row, "projection_generation") != generation
        or type(row.get("row")) is not dict
    ):
        raise _protocol()
    _string(row, "tenant_id")
    _string(row, "semantic_document_id")
    _positive(row, "semantic_document_version")
    _visibility(row, snapshot)


def _visibility(row: dict[str, Any], snapshot: int) -> None:
    system_from = _positive(row, "system_from")
    system_to = row.get("system_to", ...)
    if system_to is ...:
        raise _protocol()
    if system_from > snapshot or (system_to is not None and _unsigned(system_to) <= snapshot):
        raise _protocol()


def _string(row: dict[str, Any], field: str) -> str:
    value = row.get(field)
    if type(value) is not str or not 1 <= len(value.encode("utf-8")) <= 1024:
        raise _protocol()
    return value


def _positive(row: dict[str, Any], field: str) -> int:
    value = _unsigned(row.get(field))
    if value == 0:
        raise _protocol()
    return value


def _unsigned(value: Any) -> int:
    try:
        return _uint(value)
    except ProtocolError as error:
        raise _protocol() from error


def _valid_continuation_value(value: Any) -> bool:
    return type(value) is str and _valid_continuation(value)


def _valid_continuation(value: str) -> bool:
    try:
        encoded = value.encode("ascii")
    except UnicodeEncodeError:
        return False
    return 1 <= len(encoded) <= MAX_SEMANTIC_PAGE_CONTINUATION_BYTES and all(
        ord("a") <= byte <= ord("z")
        or ord("A") <= byte <= ord("Z")
        or ord("0") <= byte <= ord("9")
        or byte in (ord("_"), ord("-"))
        for byte in encoded
    )


def _invalid() -> InvalidRequestError:
    return InvalidRequestError(
        "semantic page request exceeds its cursor, row, work, byte or deadline bound"
    )


def _protocol() -> ProtocolError:
    return ProtocolError("semantic page violates its response contract")
