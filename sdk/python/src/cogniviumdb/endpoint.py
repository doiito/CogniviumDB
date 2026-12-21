from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from urllib.parse import quote

from .errors import InvalidRequestError

BodyPolicy = Literal["required", "forbidden"]
ResponseKind = Literal["json", "bytes"]
MAX_PATH_SEGMENT_BYTES = 4096
MAX_QUERY_VALUE_BYTES = 16 * 1024


@dataclass(frozen=True)
class Endpoint:
    name: str
    method: str
    path_and_query: str
    body: BodyPolicy
    requires_idempotency: bool
    response: ResponseKind = "json"
    requires_approval: bool = False
    max_response_bytes: int | None = None


INGEST = Endpoint("ingest", "POST", "/v1/knowledge/external-observations", "required", True)
QUERY = Endpoint("query", "POST", "/v1/query", "required", False)
QUERY_SQL = Endpoint("query_sql", "POST", "/v1/query/sql", "required", False)
QUERY_PAGE = Endpoint("query_page", "POST", "/v1/query/pages", "required", False)
GRAPH_RAG = Endpoint("graph_rag", "POST", "/v1/retrieval/graph-rag", "required", False)
BUILD_INDEX_GENERATION = Endpoint(
    "build_index_generation", "POST", "/v1/indexes/generations", "required", True
)
REGISTER_CONTEXT = Endpoint("register_context", "POST", "/v1/schema/contexts", "required", True)
UPSERT_SEMANTIC_DOCUMENT = Endpoint(
    "upsert_semantic_document", "POST", "/v1/semantic/documents", "required", True
)
UPSERT_MEMORY = Endpoint("upsert_memory", "POST", "/v1/memories", "required", True)
SEARCH_MEMORIES = Endpoint("search_memories", "POST", "/v1/memories/search", "required", False)
REAP_EXPIRED_MEMORIES = Endpoint(
    "reap_expired_memories",
    "POST",
    "/v1/memories/maintenance/reap-expired",
    "required",
    True,
)
RECORD_MEMORY_FEEDBACK = Endpoint(
    "record_memory_feedback", "POST", "/v1/memory-feedback", "required", True
)
RECORD_REVIEWED_MEMORY_FEEDBACK = Endpoint(
    "record_reviewed_memory_feedback",
    "POST",
    "/v1/memory-feedback/reviewed",
    "required",
    True,
)
SEARCH_MEMORY_FEEDBACK = Endpoint(
    "search_memory_feedback", "POST", "/v1/memory-feedback/search", "required", False
)
CONSOLIDATE_MEMORY = Endpoint(
    "consolidate_memory", "POST", "/v1/memory-consolidations", "required", True
)
ACK_OUTBOX = Endpoint("ack_outbox", "POST", "/v1/events/outbox/ack", "required", True)


def active_index_generation(index_id: str) -> Endpoint:
    return _index_endpoint(index_id, "active-generation", "GET", "forbidden", False)


def index_generation(index_id: str, generation: int) -> Endpoint:
    return _index_endpoint(
        index_id, f"generations/{_positive_u64(generation)}", "GET", "forbidden", False
    )


def activate_index_generation(index_id: str) -> Endpoint:
    return _index_endpoint(index_id, "activate", "POST", "required", True)


def rollback_index_generation(index_id: str) -> Endpoint:
    return _index_endpoint(index_id, "rollback", "POST", "required", True)


def reclaim_index_generations(index_id: str) -> Endpoint:
    return _index_endpoint(index_id, "reclaim", "POST", "required", True)


def _index_endpoint(
    index_id: str,
    suffix: str,
    method: Literal["GET", "POST"],
    body: BodyPolicy,
    keyed: bool,
) -> Endpoint:
    return Endpoint(
        f"index_{suffix.replace('-', '_').replace('/', '_')}",
        method,
        f"/v1/indexes/{_path_segment(index_id)}/{suffix}",
        body,
        keyed,
    )


def _positive_u64(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= (1 << 64) - 1:
        raise InvalidRequestError("index generation must be within 1..=18446744073709551615")
    return value


def list_memories(*, agent_id: str | None = None) -> Endpoint:
    path = "/v1/memories"
    if agent_id is not None:
        path += f"?agent_id={_query_value(agent_id)}"
    return Endpoint("list_memories", "GET", path, "forbidden", False)


def delete_memory(memory_id: str) -> Endpoint:
    return Endpoint(
        "delete_memory",
        "DELETE",
        f"/v1/memories/{_path_segment(memory_id)}",
        "required",
        True,
    )


def get_memory_feedback(feedback_id: str) -> Endpoint:
    return Endpoint(
        "get_memory_feedback",
        "GET",
        f"/v1/memory-feedback/{_path_segment(feedback_id)}",
        "forbidden",
        False,
    )


def adjudicate_memory_feedback(feedback_id: str) -> Endpoint:
    return Endpoint(
        "adjudicate_memory_feedback",
        "POST",
        f"/v1/memory-feedback/{_path_segment(feedback_id)}/adjudications",
        "required",
        True,
    )


def get_memory_feedback_adjudication(feedback_id: str) -> Endpoint:
    return Endpoint(
        "get_memory_feedback_adjudication",
        "GET",
        f"/v1/memory-feedback/{_path_segment(feedback_id)}/adjudication",
        "forbidden",
        False,
    )


def search_memory_feedback_adjudications(feedback_id: str) -> Endpoint:
    return Endpoint(
        "search_memory_feedback_adjudications",
        "POST",
        f"/v1/memory-feedback/{_path_segment(feedback_id)}/adjudications/search",
        "required",
        False,
    )


def get_memory_consolidation(consolidation_id: str) -> Endpoint:
    return Endpoint(
        "get_memory_consolidation",
        "GET",
        f"/v1/memory-consolidations/{_path_segment(consolidation_id)}",
        "forbidden",
        False,
    )


def outbox(
    *,
    consumer: str | None = None,
    after_seq: int | None = None,
    limit: int | None = None,
) -> Endpoint:
    query: list[str] = []
    if consumer is not None:
        query.append(f"consumer={_query_value(consumer)}")
    if after_seq is not None:
        if isinstance(after_seq, bool) or after_seq < 0:
            raise InvalidRequestError("outbox after_seq must be non-negative")
        query.append(f"after_seq={after_seq}")
    if limit is not None:
        if isinstance(limit, bool) or not 1 <= limit <= 10_000:
            raise InvalidRequestError("outbox limit must be within 1..=10000")
        query.append(f"limit={limit}")
    path = "/v1/events/outbox"
    if query:
        path += "?" + "&".join(query)
    return Endpoint("outbox", "GET", path, "forbidden", False)


def semantic_export(
    document_id: str,
    *,
    format: Literal["compacted_json_ld", "n_quads"] = "compacted_json_ld",
    snapshot_seq: int | None = None,
    maximum_bytes: int = 4 * 1024 * 1024,
    deadline_ms: int = 1000,
) -> Endpoint:
    if format not in ("compacted_json_ld", "n_quads"):
        raise InvalidRequestError("semantic export format is unsupported")
    if snapshot_seq is not None and (isinstance(snapshot_seq, bool) or snapshot_seq < 0):
        raise InvalidRequestError("semantic export snapshot_seq must be non-negative")
    if isinstance(maximum_bytes, bool) or not 1 <= maximum_bytes <= 64 * 1024 * 1024:
        raise InvalidRequestError("semantic export maximum_bytes must be within 1..=67108864")
    if isinstance(deadline_ms, bool) or not 1 <= deadline_ms <= 30_000:
        raise InvalidRequestError("semantic export deadline_ms must be within 1..=30000")
    query = [f"format={format}"]
    if snapshot_seq is not None:
        query.append(f"snapshot_seq={snapshot_seq}")
    query.extend((f"maximum_bytes={maximum_bytes}", f"deadline_ms={deadline_ms}"))
    path = f"/v1/semantic/documents/{_path_segment(document_id)}/export?{'&'.join(query)}"
    return Endpoint("semantic_export", "GET", path, "forbidden", False, "bytes")


def get_deletion_record(deletion_id: str) -> Endpoint:
    return Endpoint(
        "get_deletion_record",
        "GET",
        f"/v1/resources/deletions/{_path_segment(deletion_id)}",
        "forbidden",
        False,
    )


def establish_deletion_hold(deletion_id: str) -> Endpoint:
    return Endpoint(
        "establish_deletion_hold",
        "POST",
        f"/v1/resources/deletions/{_path_segment(deletion_id)}/hold/establish",
        "required",
        False,
        requires_approval=True,
    )


def release_deletion_hold(deletion_id: str) -> Endpoint:
    return Endpoint(
        "release_deletion_hold",
        "POST",
        f"/v1/resources/deletions/{_path_segment(deletion_id)}/hold/release",
        "required",
        False,
        requires_approval=True,
    )


def _path_segment(value: str) -> str:
    return _component(value, MAX_PATH_SEGMENT_BYTES, "path segment")


def _query_value(value: str) -> str:
    return _component(value, MAX_QUERY_VALUE_BYTES, "query value")


def _component(value: str, maximum_bytes: int, label: str) -> str:
    encoded = value.encode("utf-8")
    if not encoded or len(encoded) > maximum_bytes:
        raise InvalidRequestError(f"{label} must be within 1..={maximum_bytes} UTF-8 bytes")
    if any(byte < 0x20 or byte == 0x7F for byte in encoded):
        raise InvalidRequestError(f"{label} must not contain control characters")
    return quote(value, safe="-._~:", encoding="utf-8", errors="strict")
