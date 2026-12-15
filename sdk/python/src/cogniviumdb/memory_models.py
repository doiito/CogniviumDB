from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

MemoryKind = Literal["working", "episodic", "procedural", "reflective"]
MemoryFeedbackActorKind = Literal["user", "agent", "reviewer", "system"]
MemoryFeedbackAuthority = Literal["authenticated", "reviewed"]
MemoryFeedbackDisposition = Literal["active", "invalidated", "revoked"]
MemoryFeedbackSignal = Literal[
    "helpful",
    "unhelpful",
    "correct",
    "incorrect",
    "task_succeeded",
    "task_failed",
    "harmful",
    "duplicate",
]
MemoryConsolidationMode = Literal["derive_lesson", "reinforce_procedure"]


@dataclass(frozen=True)
class WireDigest:
    algorithm: str
    value: str
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class ManagedWriteResponse:
    id: str
    version: int
    commit_seq: int
    trace_id: str
    idempotent_replay: bool
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryVersionRef:
    memory_id: str
    version: int
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryDerivation:
    consolidation_id: str
    policy_id: str
    policy_version: int
    source_memories: tuple[MemoryVersionRef, ...]
    proof_digest: WireDigest
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryRecord:
    id: str
    tenant_id: str
    kind: MemoryKind
    agent_id: str
    content: Any
    text: str
    source_digest: str | None
    provenance_ids: tuple[str, ...]
    event_time: int | None
    expires_at: int | None
    version: int
    system_from: int
    system_to: int | None
    deleted: bool
    derivation: MemoryDerivation | None
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemorySearchTrace:
    access_operator: str
    fulltext_generation: int | None
    fulltext_watermark: int | None
    temporal_generation: int | None
    temporal_watermark: int | None
    fulltext_candidates: int | None
    attribute_candidates: int | None
    temporal_candidates: int | None
    intersection_candidates: int | None
    authority_examined: int
    authority_matched: int
    expired_filtered: int
    fallback_reason: str | None
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemorySearchResponse:
    snapshot_seq: int
    effective_at: int
    records: tuple[MemoryRecord, ...]
    trace: MemorySearchTrace | None
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryExpiryCursor:
    expires_at: int
    memory_id: str
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryTtlReapResponse:
    batch_id: str
    request_digest: str
    candidate_digest: str
    cutoff: int
    scanned: int
    reaped: int
    concurrent_skips: int
    commit_seq: int
    last_commit_seq: int | None
    next_after: MemoryExpiryCursor | None
    deadline_exhausted: bool
    idempotent_replay: bool
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackMemoryTarget:
    target_type: Literal["memory"]
    memory_id: str
    version: int
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackClaimTarget:
    target_type: Literal["claim"]
    claim_id: str
    system_from: int
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackEvidenceTarget:
    target_type: Literal["evidence"]
    evidence_id: str
    commit_seq: int
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackQueryAnswerTarget:
    target_type: Literal["query_answer"]
    query_digest: str
    answer_digest: str
    snapshot_seq: int
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackRecord:
    id: str
    tenant_id: str
    target: MemoryFeedbackTarget
    actor_kind: MemoryFeedbackActorKind
    actor_subject: str
    authority: MemoryFeedbackAuthority
    policy_generation: int
    security_context_digest: WireDigest
    signal: MemoryFeedbackSignal
    reason: str
    evidence_ids: tuple[str, ...]
    execution_receipt_id: str | None
    commit_seq: int
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackCursor:
    commit_seq: int
    feedback_id: str
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackSearchResponse:
    records: tuple[MemoryFeedbackRecord, ...]
    next_after: MemoryFeedbackCursor | None
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackAdjudicationRecord:
    id: str
    tenant_id: str
    feedback_id: str
    previous_adjudication_id: str | None
    previous_revision: int
    previous_revision_commit_seq: int
    revision: int
    disposition: MemoryFeedbackDisposition
    reviewer_subject: str
    authority: MemoryFeedbackAuthority
    policy_generation: int
    security_context_digest: WireDigest
    reason: str
    evidence_ids: tuple[str, ...]
    commit_seq: int
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackAdjudicationState:
    tenant_id: str
    feedback_id: str
    disposition: MemoryFeedbackDisposition
    revision: int
    revision_commit_seq: int
    adjudication_id: str | None
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackAdjudicationCursor:
    revision: int
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryFeedbackAdjudicationSearchResponse:
    records: tuple[MemoryFeedbackAdjudicationRecord, ...]
    next_after: MemoryFeedbackAdjudicationCursor | None
    raw: Mapping[str, Any] = field(repr=False)


@dataclass(frozen=True)
class MemoryConsolidationRecord:
    id: str
    tenant_id: str
    mode: MemoryConsolidationMode
    source_memories: tuple[MemoryVersionRef, ...]
    feedback_ids: tuple[str, ...]
    feedback_adjudication_ids: tuple[str, ...]
    execution_receipt_ids: tuple[str, ...]
    evidence_ids: tuple[str, ...]
    target_memory_id: str
    target_memory_version: int
    authority_snapshot: int
    evaluated_at: int
    policy_id: str
    policy_version: int
    proof_digest: WireDigest
    commit_seq: int
    raw: Mapping[str, Any] = field(repr=False)


MemoryFeedbackTarget = (
    MemoryFeedbackMemoryTarget
    | MemoryFeedbackClaimTarget
    | MemoryFeedbackEvidenceTarget
    | MemoryFeedbackQueryAnswerTarget
)
