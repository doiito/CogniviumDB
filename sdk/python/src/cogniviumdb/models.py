from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Literal, TypedDict

JsonObject = dict[str, Any]
RetrievalMode = Literal["strict", "best_effort"]
ClaimStatus = Literal["proposed", "verified", "contested", "rejected", "superseded", "expired"]
ContradictionStatus = Literal["open", "resolved"]
ContradictionPolarity = Literal["support", "refute"]
ContradictionResolutionKind = Literal["dominant_claim", "context_dependent", "false_positive"]
ContradictionResolverKind = Literal["reviewer", "policy"]
TypedValueKind = Literal["string", "integer", "float", "boolean", "resource", "json"]


class GraphRagRequest(TypedDict, total=False):
    query: str
    query_vector: Sequence[float]
    max_hops: int
    max_candidates: int
    max_index_work: int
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


@dataclass(frozen=True)
class TypedValue:
    type: TypedValueKind
    value: Any


@dataclass(frozen=True)
class ArtifactEvidenceRef:
    artifact_id: str
    artifact_version: int
    artifact_system_from: int


@dataclass(frozen=True)
class Evidence:
    id: str
    tenant_id: str
    artifact_uri: str
    content_hash: str
    locator: str
    trust: float
    commit_seq: int
    artifact_ref: ArtifactEvidenceRef | None


@dataclass(frozen=True)
class Claim:
    id: str
    tenant_id: str
    subject: str
    predicate: str
    object: TypedValue
    status: ClaimStatus
    valid_from: int
    valid_to: int | None
    system_from: int
    system_to: int | None
    evidence_ids: tuple[str, ...]
    confidence: float
    text: str
    embedding: tuple[float, ...]
    observation_id: str
    attributes: Mapping[str, Any]
    superseded_by: str | None


@dataclass(frozen=True)
class RankedFact:
    claim: Claim
    score: float
    channels: tuple[str, ...]


@dataclass(frozen=True)
class ContradictionEvidenceLink:
    claim_id: str
    evidence_id: str
    polarity: ContradictionPolarity


@dataclass(frozen=True)
class ContradictionResolver:
    kind: ContradictionResolverKind
    id: str
    version: str | None


@dataclass(frozen=True)
class ContradictionResolution:
    kind: ContradictionResolutionKind
    dominant_claim_id: str | None
    resolver: ContradictionResolver
    reason_code: str
    reason: str


@dataclass(frozen=True)
class ContradictionRelation:
    id: str
    tenant_id: str
    left_claim_id: str
    right_claim_id: str
    status: ContradictionStatus
    evidence_links: tuple[ContradictionEvidenceLink, ...]
    reason_code: str
    reason: str
    created_commit_seq: int
    opened_commit_seq: int
    system_from: int
    system_to: int | None
    resolution: ContradictionResolution | None
    resolved_commit_seq: int | None


@dataclass(frozen=True)
class RetrievalTrace:
    trace_id: str
    snapshot_seq: int
    text_candidates: int
    vector_candidates: int
    sparse_candidates: int
    expanded_candidates: int
    filtered_candidates: int
    elapsed_micros: int
    text_index_generation: int
    vector_index_generation: int
    sparse_index_generation: int | None
    sparse_index_watermark: int | None
    graph_index_generation: int
    graph_access_operator: str | None
    graph_adjacency_visits: int | None
    index_degradation_reason: str | None


@dataclass(frozen=True)
class EvidenceBundle:
    snapshot_seq: int
    valid_time: int
    facts: tuple[RankedFact, ...]
    evidence: tuple[Evidence, ...]
    conflicts: tuple[str, ...]
    conflict_relations: tuple[ContradictionRelation, ...]
    missing_evidence: tuple[str, ...]
    truncated: bool
    degradation: tuple[str, ...]
    trace: RetrievalTrace
    raw: Mapping[str, Any]
