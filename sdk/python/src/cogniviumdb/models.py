from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, TypedDict

JsonObject = dict[str, Any]
RetrievalMode = Literal["strict", "best_effort"]


class GraphRagRequest(TypedDict, total=False):
    query: str
    query_vector: Sequence[float]
    max_hops: int
    max_candidates: int
    max_evidence: int
    valid_time: int | None
    snapshot_seq: int | None
    mode: RetrievalMode


@dataclass(frozen=True)
class ApiResponse:
    status: int
    protocol_version: str
    trace_id: str | None
    value: Any
    raw_body: bytes


@dataclass(frozen=True)
class SemanticExport:
    status: int
    protocol_version: str
    trace_id: str | None
    media_type: str
    content: bytes
    profile: str
    dataset_digest: str
    content_digest: str
    context_hash: str
    document_version: int
    snapshot_seq: int
    context_generation: int
    headers: Mapping[str, str]
