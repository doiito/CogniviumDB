"""Bounded, fixed-head Query audit reads shared by sync and async clients."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, cast
from urllib.parse import urlencode

from ._core import decode_response
from ._exact_json import load_exact_json
from ._wire import MAX_U64, _i64, _u32, _uint
from .config import ClientConfig
from .endpoint import Endpoint
from .errors import InvalidRequestError, ProtocolError
from .models import ApiResponse
from .transport import TransportResponse

QueryAuditPublication = Literal["atomic", "materialized_page", "streaming_page"]
PUBLICATIONS = ("atomic", "materialized_page", "streaming_page")


@dataclass(frozen=True)
class QueryAuditReadRequest:
    through_seq: int | None = None
    after_seq: int = 0
    max_rows: int = 16
    max_materialized_bytes: int = 64 * 1024
    deadline_ms: int = 30_000


@dataclass(frozen=True)
class QueryAuditRuleStamp:
    generation: int
    digest: tuple[int, ...]


@dataclass(frozen=True)
class QueryAuditPage:
    execution_id: str
    page_ordinal: int
    identity_digest: tuple[int, ...]
    rule_stamp: QueryAuditRuleStamp
    authorization_digest: tuple[int, ...]
    plan_digest: tuple[int, ...]
    snapshot_seq: int
    request_digest: tuple[int, ...]
    publication: QueryAuditPublication
    row_count: int
    result_digest: tuple[int, ...]


@dataclass(frozen=True)
class QueryAuditEvent:
    id: str
    tenant_id: str
    action: str
    subject: str
    outcome: str
    timestamp: int
    commit_seq: int


@dataclass(frozen=True)
class QueryAuditReadEntry:
    audit: QueryAuditEvent
    page: QueryAuditPage


@dataclass(frozen=True)
class QueryAuditReadPage:
    through_seq: int
    entries: tuple[QueryAuditReadEntry, ...]
    next_after_seq: int | None


def _request_int(value: Any, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise InvalidRequestError("Query audit request exceeds its bound")
    return value


def query_audit_endpoint(request: QueryAuditReadRequest) -> Endpoint:
    if type(request) is not QueryAuditReadRequest:
        raise InvalidRequestError("expected QueryAuditReadRequest")
    after = _request_int(request.after_seq, 0, MAX_U64)
    maximum_rows = _request_int(request.max_rows, 1, 256)
    maximum_bytes = _request_int(request.max_materialized_bytes, 1, 16 * 1024 * 1024)
    deadline = _request_int(request.deadline_ms, 1, 30_000)
    through = request.through_seq
    if through is not None:
        through = _request_int(through, after, MAX_U64)
    query: list[tuple[str, int]] = [
        ("after_seq", after),
        ("max_rows", maximum_rows),
        ("max_materialized_bytes", maximum_bytes),
        ("deadline_ms", deadline),
    ]
    if through is not None:
        query.append(("through_seq", through))
    return Endpoint(
        "query_audit_history",
        "GET",
        "/v1/audit/query-pages?" + urlencode(query),
        "forbidden",
        False,
    )


def validate_expected_tenant(expected_tenant: str) -> None:
    if not isinstance(expected_tenant, str) or not expected_tenant:
        raise InvalidRequestError("expected Query audit tenant is empty")


def _closed(value: Any, fields: set[str], optional: set[str] | None = None) -> dict[str, Any]:
    if (
        type(value) is not dict
        or not fields <= value.keys()
        or not value.keys() <= fields | (optional or set())
    ):
        raise ProtocolError("Query audit response has invalid fields")
    return cast(dict[str, Any], value)


def _digest(value: Any) -> tuple[int, ...]:
    if (
        type(value) is not list
        or len(value) != 32
        or any(type(byte) is not int or not 0 <= byte <= 255 for byte in value)
    ):
        raise ProtocolError("Query audit response has invalid digest")
    return tuple(value)


def _text(value: Any) -> str:
    if type(value) is not str or any(0xD800 <= ord(char) <= 0xDFFF for char in value):
        raise ProtocolError("Query audit response has invalid text")
    return value


def _execution_id(value: Any) -> str:
    result = _text(value)
    if len(result) != 32 or any(char not in "0123456789abcdef" for char in result):
        raise ProtocolError("Query audit response has invalid execution ID")
    return result


def _event(value: Any) -> QueryAuditEvent:
    item = _closed(
        value,
        {
            "id",
            "tenant_id",
            "action",
            "subject",
            "object_ids",
            "outcome",
            "timestamp",
            "commit_seq",
        },
        {"hook"},
    )
    if (
        ("hook" in item and item["hook"] is not None)
        or type(item["object_ids"]) is not list
        or item["object_ids"]
    ):
        raise ProtocolError("Query audit response has non-summary event")
    subject = _text(item["subject"])
    if (
        not subject
        or len(subject.encode("utf-8")) > 512
        or subject.strip() != subject
        or any(ord(char) < 32 or ord(char) == 127 for char in subject)
    ):
        raise ProtocolError("Query audit response has invalid subject")
    return QueryAuditEvent(
        id=_text(item["id"]),
        tenant_id=_text(item["tenant_id"]),
        action=_text(item["action"]),
        subject=subject,
        outcome=_text(item["outcome"]),
        timestamp=_i64(item, "timestamp", "audit"),
        commit_seq=_uint(item, "commit_seq", "audit"),
    )


def _page(value: Any) -> QueryAuditPage:
    item = _closed(
        value,
        {
            "execution_id",
            "page_ordinal",
            "identity_digest",
            "rule_stamp",
            "authorization_digest",
            "plan_digest",
            "snapshot_seq",
            "request_digest",
            "publication",
            "row_count",
            "result_digest",
        },
    )
    stamp = _closed(item["rule_stamp"], {"generation", "digest"})
    publication = _text(item["publication"])
    if publication not in PUBLICATIONS:
        raise ProtocolError("Query audit response has invalid publication")
    return QueryAuditPage(
        execution_id=_execution_id(item["execution_id"]),
        page_ordinal=_u32(item, "page_ordinal", "page"),
        identity_digest=_digest(item["identity_digest"]),
        rule_stamp=QueryAuditRuleStamp(
            _uint(stamp, "generation", "stamp"), _digest(stamp["digest"])
        ),
        authorization_digest=_digest(item["authorization_digest"]),
        plan_digest=_digest(item["plan_digest"]),
        snapshot_seq=_uint(item, "snapshot_seq", "page"),
        request_digest=_digest(item["request_digest"]),
        publication=cast(QueryAuditPublication, publication),
        row_count=_u32(item, "row_count", "page"),
        result_digest=_digest(item["result_digest"]),
    )


def parse_query_audit_page(
    value: Any, request: QueryAuditReadRequest, expected_tenant: str
) -> QueryAuditReadPage:
    item = _closed(value, {"through_seq", "entries", "next_after_seq"})
    through = _uint(item, "through_seq", "history")
    entries = item["entries"]
    next_after = item["next_after_seq"]
    if (
        type(entries) is not list
        or len(entries) > request.max_rows
        or through < request.after_seq
        or (request.through_seq is not None and through != request.through_seq)
        or (
            next_after is not None
            and (type(next_after) is not int or not 0 <= next_after <= MAX_U64 or not entries)
        )
    ):
        raise ProtocolError("Query audit response violates its fixed head")
    previous = request.after_seq
    identities: set[tuple[str, int]] = set()
    parsed: list[QueryAuditReadEntry] = []
    for raw in entries:
        row = _closed(raw, {"audit", "page"})
        event, page = _event(row["audit"]), _page(row["page"])
        identity = (page.execution_id, page.page_ordinal)
        if (
            event.commit_seq <= previous
            or event.commit_seq > through
            or event.tenant_id != expected_tenant
            or event.action != "query_page_prepared"
            or event.outcome != "committed"
            or event.id != f"query-audit:{page.execution_id}:{page.page_ordinal}"
            or page.snapshot_seq >= event.commit_seq
            or page.row_count > 10_000
            or (page.publication == "atomic" and page.page_ordinal != 0)
            or identity in identities
        ):
            raise ProtocolError("Query audit response violates its envelope")
        identities.add(identity)
        parsed.append(QueryAuditReadEntry(event, page))
        previous = event.commit_seq
    if next_after is not None and next_after != previous:
        raise ProtocolError("Query audit response has an invalid cursor")
    return QueryAuditReadPage(through, tuple(parsed), next_after)


def decode_query_audit(
    config: ClientConfig,
    endpoint: Endpoint,
    response: TransportResponse,
    request: QueryAuditReadRequest,
    expected_tenant: str,
) -> QueryAuditReadPage:
    result = decode_response(
        config,
        endpoint,
        response,
        decode_success=lambda body: parse_query_audit_page(
            load_exact_json(
                body,
                max_bytes=config.max_response_bytes,
                max_nodes=131072,
                signed_numbers=True,
            ),
            request,
            expected_tenant,
        ),
    )
    if not isinstance(result, ApiResponse) or not isinstance(result.value, QueryAuditReadPage):
        raise ProtocolError("Query audit endpoint returned an invalid response")
    return result.value
