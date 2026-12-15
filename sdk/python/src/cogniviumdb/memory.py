from __future__ import annotations

from typing import Any

from ._wire import (
    _array,
    _boolean,
    _enum,
    _i64,
    _i64_value,
    _invalid,
    _object,
    _optional,
    _required,
    _string,
    _string_tuple,
    _u32,
    _uint,
)
from .memory_models import (
    ManagedWriteResponse,
    MemoryConsolidationRecord,
    MemoryDerivation,
    MemoryExpiryCursor,
    MemoryFeedbackAdjudicationCursor,
    MemoryFeedbackAdjudicationRecord,
    MemoryFeedbackAdjudicationSearchResponse,
    MemoryFeedbackAdjudicationState,
    MemoryFeedbackClaimTarget,
    MemoryFeedbackCursor,
    MemoryFeedbackEvidenceTarget,
    MemoryFeedbackMemoryTarget,
    MemoryFeedbackQueryAnswerTarget,
    MemoryFeedbackRecord,
    MemoryFeedbackSearchResponse,
    MemoryFeedbackTarget,
    MemoryRecord,
    MemorySearchResponse,
    MemorySearchTrace,
    MemoryTtlReapResponse,
    MemoryVersionRef,
    WireDigest,
)


def parse_wire_digest(value: Any, path: str = "wire_digest") -> WireDigest:
    item = _object(value, path)
    return WireDigest(
        algorithm=_string(item, "algorithm", path),
        value=_string(item, "value", path),
        raw=dict(item),
    )


def parse_managed_write_response(
    value: Any, path: str = "managed_write_response"
) -> ManagedWriteResponse:
    item = _object(value, path)
    return ManagedWriteResponse(
        id=_string(item, "id", path),
        version=_uint(item, "version", path),
        commit_seq=_uint(item, "commit_seq", path),
        trace_id=_string(item, "trace_id", path),
        idempotent_replay=_boolean(item, "idempotent_replay", path),
        raw=dict(item),
    )


def parse_memory_version_ref(value: Any, path: str = "memory_version_ref") -> MemoryVersionRef:
    item = _object(value, path)
    return MemoryVersionRef(
        memory_id=_string(item, "memory_id", path),
        version=_uint(item, "version", path),
        raw=dict(item),
    )


def parse_memory_derivation(value: Any, path: str = "memory_derivation") -> MemoryDerivation:
    item = _object(value, path)
    return MemoryDerivation(
        consolidation_id=_string(item, "consolidation_id", path),
        policy_id=_string(item, "policy_id", path),
        policy_version=_u32(item, "policy_version", path),
        source_memories=tuple(
            parse_memory_version_ref(value, f"{path}.source_memories[{index}]")
            for index, value in enumerate(_array(item, "source_memories", path))
        ),
        proof_digest=parse_wire_digest(
            _required(item, "proof_digest", path), f"{path}.proof_digest"
        ),
        raw=dict(item),
    )


def parse_memory_record(value: Any, path: str = "memory_record") -> MemoryRecord:
    item = _object(value, path)
    return MemoryRecord(
        id=_string(item, "id", path),
        tenant_id=_string(item, "tenant_id", path),
        kind=_enum(
            item,
            "kind",
            path,
            (
                "working",
                "episodic",
                "procedural",
                "reflective",
            ),
        ),
        agent_id=_string(item, "agent_id", path),
        content=_required(item, "content", path),
        text=_string(item, "text", path, allow_empty=True),
        source_digest=None
        if _required(item, "source_digest", path) is None
        else _string(item, "source_digest", path),
        provenance_ids=_string_tuple(item, "provenance_ids", path),
        event_time=_optional(item, "event_time", path, _i64_value),
        expires_at=None
        if _required(item, "expires_at", path) is None
        else _i64(item, "expires_at", path),
        version=_uint(item, "version", path),
        system_from=_uint(item, "system_from", path),
        system_to=None
        if _required(item, "system_to", path) is None
        else _uint(item, "system_to", path),
        deleted=_boolean(item, "deleted", path),
        derivation=_optional(item, "derivation", path, parse_memory_derivation),
        raw=dict(item),
    )


def parse_memory_search_trace(value: Any, path: str = "memory_search_trace") -> MemorySearchTrace:
    item = _object(value, path)
    return MemorySearchTrace(
        access_operator=_string(item, "access_operator", path),
        fulltext_generation=None
        if _required(item, "fulltext_generation", path) is None
        else _uint(item, "fulltext_generation", path),
        fulltext_watermark=None
        if _required(item, "fulltext_watermark", path) is None
        else _uint(item, "fulltext_watermark", path),
        temporal_generation=None
        if _required(item, "temporal_generation", path) is None
        else _uint(item, "temporal_generation", path),
        temporal_watermark=None
        if _required(item, "temporal_watermark", path) is None
        else _uint(item, "temporal_watermark", path),
        fulltext_candidates=None
        if _required(item, "fulltext_candidates", path) is None
        else _uint(item, "fulltext_candidates", path),
        attribute_candidates=None
        if _required(item, "attribute_candidates", path) is None
        else _uint(item, "attribute_candidates", path),
        temporal_candidates=None
        if _required(item, "temporal_candidates", path) is None
        else _uint(item, "temporal_candidates", path),
        intersection_candidates=None
        if _required(item, "intersection_candidates", path) is None
        else _uint(item, "intersection_candidates", path),
        authority_examined=_uint(item, "authority_examined", path),
        authority_matched=_uint(item, "authority_matched", path),
        expired_filtered=_uint(item, "expired_filtered", path),
        fallback_reason=None
        if _required(item, "fallback_reason", path) is None
        else _string(item, "fallback_reason", path),
        raw=dict(item),
    )


def parse_memory_search_response(
    value: Any, path: str = "memory_search_response"
) -> MemorySearchResponse:
    item = _object(value, path)
    return MemorySearchResponse(
        snapshot_seq=_uint(item, "snapshot_seq", path),
        effective_at=_i64(item, "effective_at", path),
        records=tuple(
            parse_memory_record(value, f"{path}.records[{index}]")
            for index, value in enumerate(_array(item, "records", path))
        ),
        trace=_optional(item, "trace", path, parse_memory_search_trace),
        raw=dict(item),
    )


def parse_memory_expiry_cursor(
    value: Any, path: str = "memory_expiry_cursor"
) -> MemoryExpiryCursor:
    item = _object(value, path)
    return MemoryExpiryCursor(
        expires_at=_i64(item, "expires_at", path),
        memory_id=_string(item, "memory_id", path),
        raw=dict(item),
    )


def parse_memory_ttl_reap_response(
    value: Any, path: str = "memory_ttl_reap_response"
) -> MemoryTtlReapResponse:
    item = _object(value, path)
    return MemoryTtlReapResponse(
        batch_id=_string(item, "batch_id", path),
        request_digest=_string(item, "request_digest", path),
        candidate_digest=_string(item, "candidate_digest", path),
        cutoff=_i64(item, "cutoff", path),
        scanned=_uint(item, "scanned", path),
        reaped=_uint(item, "reaped", path),
        concurrent_skips=_uint(item, "concurrent_skips", path),
        commit_seq=_uint(item, "commit_seq", path),
        last_commit_seq=None
        if _required(item, "last_commit_seq", path) is None
        else _uint(item, "last_commit_seq", path),
        next_after=_optional(item, "next_after", path, parse_memory_expiry_cursor),
        deadline_exhausted=_boolean(item, "deadline_exhausted", path),
        idempotent_replay=_boolean(item, "idempotent_replay", path),
        raw=dict(item),
    )


def parse_memory_feedback_memory_target(
    value: Any, path: str = "memory_feedback_memory_target"
) -> MemoryFeedbackMemoryTarget:
    item = _object(value, path)
    return MemoryFeedbackMemoryTarget(
        target_type=_enum(item, "target_type", path, ("memory",)),
        memory_id=_string(item, "memory_id", path),
        version=_uint(item, "version", path),
        raw=dict(item),
    )


def parse_memory_feedback_claim_target(
    value: Any, path: str = "memory_feedback_claim_target"
) -> MemoryFeedbackClaimTarget:
    item = _object(value, path)
    return MemoryFeedbackClaimTarget(
        target_type=_enum(item, "target_type", path, ("claim",)),
        claim_id=_string(item, "claim_id", path),
        system_from=_uint(item, "system_from", path),
        raw=dict(item),
    )


def parse_memory_feedback_evidence_target(
    value: Any, path: str = "memory_feedback_evidence_target"
) -> MemoryFeedbackEvidenceTarget:
    item = _object(value, path)
    return MemoryFeedbackEvidenceTarget(
        target_type=_enum(item, "target_type", path, ("evidence",)),
        evidence_id=_string(item, "evidence_id", path),
        commit_seq=_uint(item, "commit_seq", path),
        raw=dict(item),
    )


def parse_memory_feedback_query_answer_target(
    value: Any, path: str = "memory_feedback_query_answer_target"
) -> MemoryFeedbackQueryAnswerTarget:
    item = _object(value, path)
    return MemoryFeedbackQueryAnswerTarget(
        target_type=_enum(item, "target_type", path, ("query_answer",)),
        query_digest=_string(item, "query_digest", path),
        answer_digest=_string(item, "answer_digest", path),
        snapshot_seq=_uint(item, "snapshot_seq", path),
        raw=dict(item),
    )


def parse_memory_feedback_record(
    value: Any, path: str = "memory_feedback_record"
) -> MemoryFeedbackRecord:
    item = _object(value, path)
    return MemoryFeedbackRecord(
        id=_string(item, "id", path),
        tenant_id=_string(item, "tenant_id", path),
        target=parse_memory_feedback_target(_required(item, "target", path), f"{path}.target"),
        actor_kind=_enum(
            item,
            "actor_kind",
            path,
            (
                "user",
                "agent",
                "reviewer",
                "system",
            ),
        ),
        actor_subject=_string(item, "actor_subject", path),
        authority=_enum(
            item,
            "authority",
            path,
            (
                "authenticated",
                "reviewed",
            ),
        ),
        policy_generation=_uint(item, "policy_generation", path),
        security_context_digest=parse_wire_digest(
            _required(item, "security_context_digest", path), f"{path}.security_context_digest"
        ),
        signal=_enum(
            item,
            "signal",
            path,
            (
                "helpful",
                "unhelpful",
                "correct",
                "incorrect",
                "task_succeeded",
                "task_failed",
                "harmful",
                "duplicate",
            ),
        ),
        reason=_string(item, "reason", path, allow_empty=True),
        evidence_ids=_string_tuple(item, "evidence_ids", path),
        execution_receipt_id=None
        if _required(item, "execution_receipt_id", path) is None
        else _string(item, "execution_receipt_id", path),
        commit_seq=_uint(item, "commit_seq", path),
        raw=dict(item),
    )


def parse_memory_feedback_cursor(
    value: Any, path: str = "memory_feedback_cursor"
) -> MemoryFeedbackCursor:
    item = _object(value, path)
    return MemoryFeedbackCursor(
        commit_seq=_uint(item, "commit_seq", path),
        feedback_id=_string(item, "feedback_id", path),
        raw=dict(item),
    )


def parse_memory_feedback_search_response(
    value: Any, path: str = "memory_feedback_search_response"
) -> MemoryFeedbackSearchResponse:
    item = _object(value, path)
    return MemoryFeedbackSearchResponse(
        records=tuple(
            parse_memory_feedback_record(value, f"{path}.records[{index}]")
            for index, value in enumerate(_array(item, "records", path))
        ),
        next_after=_optional(item, "next_after", path, parse_memory_feedback_cursor),
        raw=dict(item),
    )


def parse_memory_feedback_adjudication_record(
    value: Any, path: str = "memory_feedback_adjudication_record"
) -> MemoryFeedbackAdjudicationRecord:
    item = _object(value, path)
    return MemoryFeedbackAdjudicationRecord(
        id=_string(item, "id", path),
        tenant_id=_string(item, "tenant_id", path),
        feedback_id=_string(item, "feedback_id", path),
        previous_adjudication_id=None
        if item.get("previous_adjudication_id") is None
        else _string(item, "previous_adjudication_id", path),
        previous_revision=_uint(item, "previous_revision", path),
        previous_revision_commit_seq=_uint(item, "previous_revision_commit_seq", path),
        revision=_uint(item, "revision", path),
        disposition=_enum(item, "disposition", path, ("active", "invalidated", "revoked")),
        reviewer_subject=_string(item, "reviewer_subject", path),
        authority=_enum(item, "authority", path, ("authenticated", "reviewed")),
        policy_generation=_uint(item, "policy_generation", path),
        security_context_digest=parse_wire_digest(
            _required(item, "security_context_digest", path),
            f"{path}.security_context_digest",
        ),
        reason=_string(item, "reason", path, allow_empty=True),
        evidence_ids=_string_tuple(item, "evidence_ids", path),
        commit_seq=_uint(item, "commit_seq", path),
        raw=dict(item),
    )


def parse_memory_feedback_adjudication_state(
    value: Any, path: str = "memory_feedback_adjudication_state"
) -> MemoryFeedbackAdjudicationState:
    item = _object(value, path)
    return MemoryFeedbackAdjudicationState(
        tenant_id=_string(item, "tenant_id", path),
        feedback_id=_string(item, "feedback_id", path),
        disposition=_enum(item, "disposition", path, ("active", "invalidated", "revoked")),
        revision=_uint(item, "revision", path),
        revision_commit_seq=_uint(item, "revision_commit_seq", path),
        adjudication_id=None
        if item.get("adjudication_id") is None
        else _string(item, "adjudication_id", path),
        raw=dict(item),
    )


def parse_memory_feedback_adjudication_cursor(
    value: Any, path: str = "memory_feedback_adjudication_cursor"
) -> MemoryFeedbackAdjudicationCursor:
    item = _object(value, path)
    return MemoryFeedbackAdjudicationCursor(
        revision=_uint(item, "revision", path),
        raw=dict(item),
    )


def parse_memory_feedback_adjudication_search_response(
    value: Any, path: str = "memory_feedback_adjudication_search_response"
) -> MemoryFeedbackAdjudicationSearchResponse:
    item = _object(value, path)
    return MemoryFeedbackAdjudicationSearchResponse(
        records=tuple(
            parse_memory_feedback_adjudication_record(value, f"{path}.records[{index}]")
            for index, value in enumerate(_array(item, "records", path))
        ),
        next_after=_optional(item, "next_after", path, parse_memory_feedback_adjudication_cursor),
        raw=dict(item),
    )


def parse_memory_consolidation_record(
    value: Any, path: str = "memory_consolidation_record"
) -> MemoryConsolidationRecord:
    item = _object(value, path)
    return MemoryConsolidationRecord(
        id=_string(item, "id", path),
        tenant_id=_string(item, "tenant_id", path),
        mode=_enum(
            item,
            "mode",
            path,
            (
                "derive_lesson",
                "reinforce_procedure",
            ),
        ),
        source_memories=tuple(
            parse_memory_version_ref(value, f"{path}.source_memories[{index}]")
            for index, value in enumerate(_array(item, "source_memories", path))
        ),
        feedback_ids=_string_tuple(item, "feedback_ids", path),
        feedback_adjudication_ids=()
        if "feedback_adjudication_ids" not in item
        else _string_tuple(item, "feedback_adjudication_ids", path),
        execution_receipt_ids=_string_tuple(item, "execution_receipt_ids", path),
        evidence_ids=_string_tuple(item, "evidence_ids", path),
        target_memory_id=_string(item, "target_memory_id", path),
        target_memory_version=_uint(item, "target_memory_version", path),
        authority_snapshot=_uint(item, "authority_snapshot", path),
        evaluated_at=_i64(item, "evaluated_at", path),
        policy_id=_string(item, "policy_id", path),
        policy_version=_u32(item, "policy_version", path),
        proof_digest=parse_wire_digest(
            _required(item, "proof_digest", path), f"{path}.proof_digest"
        ),
        commit_seq=_uint(item, "commit_seq", path),
        raw=dict(item),
    )


def parse_memory_feedback_target(value: Any, path: str) -> MemoryFeedbackTarget:
    item = _object(value, path)
    tag = _string(item, "target_type", path)
    if tag == "memory":
        return parse_memory_feedback_memory_target(value, path)
    if tag == "claim":
        return parse_memory_feedback_claim_target(value, path)
    if tag == "evidence":
        return parse_memory_feedback_evidence_target(value, path)
    if tag == "query_answer":
        return parse_memory_feedback_query_answer_target(value, path)
    raise _invalid(f"{path}.target_type has an unsupported value")


def parse_memory_list(value: Any) -> tuple[MemoryRecord, ...]:
    return tuple(
        parse_memory_record(item, f"memories[{index}]")
        for index, item in enumerate(_array({"records": value}, "records", "memories"))
    )
