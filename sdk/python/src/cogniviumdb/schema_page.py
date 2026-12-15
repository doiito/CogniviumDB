"""Bounded single-page reads for tenant schema catalogs."""

from __future__ import annotations

import json
import math
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, Literal, cast
from urllib.parse import urlencode

from ._core import decode_response
from .config import ClientConfig
from .endpoint import Endpoint
from .errors import InvalidRequestError, ProtocolError
from .models import ApiResponse
from .transport import TransportResponse

SchemaCatalogKind = Literal["context", "shape_set", "ontology", "projection_set"]
MAX_SCHEMA_PAGE_ROWS = 64
MAX_SCHEMA_PAGE_CONTINUATION_BYTES = 4096
MAX_SCHEMA_PAGE_OUTPUT_BYTES = 16 * 1024 * 1024

_KINDS: dict[str, tuple[str, str, bool]] = {
    "context": ("/v1/schema/contexts/pages", "content_hash", False),
    "shape_set": ("/v1/schema/shapes/pages", "shape_set_id", True),
    "ontology": ("/v1/schema/ontologies/pages", "ontology_id", True),
    "projection_set": ("/v1/schema/projections/pages", "projection_set_id", True),
}


@dataclass(frozen=True)
class SchemaPageRequest:
    continuation: str | None = None
    limit: int = 16
    maximum_output_bytes: int = 4 * 1024 * 1024
    deadline_ms: int = 1000


@dataclass(frozen=True)
class SchemaCatalogPage:
    rows: tuple[dict[str, Any], ...]
    revision: int
    examined: int
    continuation: str | None


def schema_page_endpoint(kind: SchemaCatalogKind, request: SchemaPageRequest) -> Endpoint:
    path, _, _ = _kind(kind)
    _validate_request(request)
    query: list[tuple[str, str | int]] = [
        ("limit", request.limit),
        ("maximum_output_bytes", request.maximum_output_bytes),
        ("deadline_ms", request.deadline_ms),
    ]
    if request.continuation is not None:
        query.append(("continuation", request.continuation))
    return Endpoint(
        f"{kind}_page",
        "GET",
        f"{path}?{urlencode(query)}",
        "forbidden",
        False,
        max_response_bytes=request.maximum_output_bytes,
    )


def parse_schema_page(
    body: bytes, kind: SchemaCatalogKind, request: SchemaPageRequest
) -> SchemaCatalogPage:
    _, identity_field, has_generation = _kind(kind)
    _validate_request(request)
    value = _load_general_json(
        body,
        max_bytes=request.maximum_output_bytes,
        max_nodes=request.maximum_output_bytes,
        max_depth=128,
    )
    if type(value) is not dict or set(value) != {
        "rows",
        "revision",
        "examined",
        "continuation",
    }:
        raise _protocol()
    rows = value["rows"]
    revision = _uint(value["revision"])
    examined = _uint(value["examined"])
    continuation = value["continuation"]
    if (
        type(rows) is not list
        or len(rows) > request.limit
        or examined > request.limit
        or (
            continuation is not None
            and (type(continuation) is not str or not _valid_continuation(continuation))
        )
    ):
        raise _protocol()
    if (
        examined < len(rows)
        or examined > len(rows) + 1
        or (not rows and (examined != 0 or continuation is not None))
        or (continuation is not None and revision == 0)
    ):
        raise _protocol()
    parsed: list[dict[str, Any]] = []
    previous: tuple[str, int] | None = None
    for raw in rows:
        if type(raw) is not dict:
            raise _protocol()
        row = cast(dict[str, Any], raw)
        identity = row.get(identity_field)
        if type(identity) is not str or not 1 <= len(identity.encode("utf-8")) <= 1024:
            raise _protocol()
        generation = _uint(row.get("generation")) if has_generation else 0
        if has_generation and generation == 0:
            raise _protocol()
        key = (identity, generation)
        if previous is not None and previous >= key:
            raise _protocol()
        previous = key
        parsed.append(row)
    return SchemaCatalogPage(tuple(parsed), revision, examined, continuation)


def decode_schema_page(
    config: ClientConfig,
    endpoint: Endpoint,
    response: TransportResponse,
    kind: SchemaCatalogKind,
    request: SchemaPageRequest,
) -> SchemaCatalogPage:
    result = decode_response(
        config,
        endpoint,
        response,
        decode_success=lambda body: parse_schema_page(body, kind, request),
    )
    if not isinstance(result, ApiResponse) or not isinstance(result.value, SchemaCatalogPage):
        raise ProtocolError("schema page endpoint returned an invalid response")
    return result.value


def _validate_request(request: SchemaPageRequest) -> None:
    if type(request) is not SchemaPageRequest:
        raise InvalidRequestError("expected SchemaPageRequest")
    if (
        type(request.limit) is not int
        or not 1 <= request.limit <= MAX_SCHEMA_PAGE_ROWS
        or type(request.maximum_output_bytes) is not int
        or not 2048 <= request.maximum_output_bytes <= MAX_SCHEMA_PAGE_OUTPUT_BYTES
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
        raise InvalidRequestError(
            "schema page request exceeds its cursor, row, byte or deadline bound"
        )


def _kind(kind: SchemaCatalogKind) -> tuple[str, str, bool]:
    if type(kind) is not str or kind not in _KINDS:
        raise InvalidRequestError("unknown schema catalog kind")
    return _KINDS[kind]


def _valid_continuation(value: str) -> bool:
    try:
        encoded = value.encode("ascii")
    except UnicodeEncodeError:
        return False
    return 1 <= len(encoded) <= MAX_SCHEMA_PAGE_CONTINUATION_BYTES and all(
        ord("a") <= byte <= ord("z")
        or ord("A") <= byte <= ord("Z")
        or ord("0") <= byte <= ord("9")
        or byte in (ord("_"), ord("-"))
        for byte in encoded
    )


def _uint(value: Any) -> int:
    if type(value) is not int or not 0 <= value <= (1 << 64) - 1:
        raise _protocol()
    return value


def _load_general_json(body: bytes, *, max_bytes: int, max_nodes: int, max_depth: int) -> Any:
    if not body or len(body) > max_bytes:
        raise _protocol()
    try:
        text = body.decode("utf-8")
        value = json.loads(
            text,
            object_pairs_hook=_object,
            parse_int=int,
            parse_float=_float,
            parse_constant=_reject_number,
        )
        # Keep one iterator per nesting level, even for very wide arrays.
        levels: list[Iterator[Any]] = [iter((value,))]
        exhausted = object()
        nodes = 0
        while levels:
            item = next(levels[-1], exhausted)
            if item is exhausted:
                levels.pop()
                continue
            nodes += 1
            if nodes > max_nodes or len(levels) > max_depth:
                raise ValueError("JSON structure exceeds bound")
            if type(item) is dict:
                levels.append(iter(item.values()))
            elif type(item) is list:
                levels.append(iter(item))
            elif type(item) is str:
                _validate_scalar_text(item)
        return value
    except (UnicodeError, ValueError, RecursionError) as error:
        raise _protocol() from error


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    output: dict[str, Any] = {}
    for key, value in pairs:
        _validate_scalar_text(key)
        if key in output:
            raise ValueError("duplicate JSON key")
        output[key] = value
    return output


def _validate_scalar_text(value: str) -> None:
    if not value.isascii() and any(0xD800 <= ord(char) <= 0xDFFF for char in value):
        raise ValueError("invalid Unicode scalar")


def _float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("non-finite JSON number")
    return number


def _reject_number(_: str) -> Any:
    raise ValueError("non-finite JSON number")


def _protocol() -> ProtocolError:
    return ProtocolError("schema page violates its response contract")
