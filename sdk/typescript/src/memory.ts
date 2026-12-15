import type { JsonValue } from "./models.js";
import type {
  WireDigest,
  ManagedWriteResponse,
  MemoryVersionRef,
  MemoryDerivation,
  MemoryRecord,
  MemorySearchTrace,
  MemorySearchResponse,
  MemoryExpiryCursor,
  MemoryTtlReapResponse,
  MemoryFeedbackMemoryTarget,
  MemoryFeedbackClaimTarget,
  MemoryFeedbackEvidenceTarget,
  MemoryFeedbackQueryAnswerTarget,
  MemoryFeedbackRecord,
  MemoryFeedbackCursor,
  MemoryFeedbackSearchResponse,
  MemoryFeedbackAdjudicationCursor,
  MemoryFeedbackAdjudicationRecord,
  MemoryFeedbackAdjudicationSearchResponse,
  MemoryFeedbackAdjudicationState,
  MemoryConsolidationRecord,
  MemoryFeedbackTarget,
} from "./memory-models.js";
import { booleanField, enumField, frozenArray, integerField, integerValue, optional, u32Field, invalid, objectValue, required, stringArray, stringField, uintField } from "./wire.js";

export function parseWireDigest(value: JsonValue, path = "wire_digest"): WireDigest {
  const item = objectValue(value, path);
  return Object.freeze({
    algorithm: stringField(item, "algorithm", path),
    value: stringField(item, "value", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseManagedWriteResponse(value: JsonValue, path = "managed_write_response"): ManagedWriteResponse {
  const item = objectValue(value, path);
  return Object.freeze({
    id: stringField(item, "id", path),
    version: uintField(item, "version", path),
    commitSeq: uintField(item, "commit_seq", path),
    traceId: stringField(item, "trace_id", path),
    idempotentReplay: booleanField(item, "idempotent_replay", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryVersionRef(value: JsonValue, path = "memory_version_ref"): MemoryVersionRef {
  const item = objectValue(value, path);
  return Object.freeze({
    memoryId: stringField(item, "memory_id", path),
    version: uintField(item, "version", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryDerivation(value: JsonValue, path = "memory_derivation"): MemoryDerivation {
  const item = objectValue(value, path);
  return Object.freeze({
    consolidationId: stringField(item, "consolidation_id", path),
    policyId: stringField(item, "policy_id", path),
    policyVersion: u32Field(item, "policy_version", path),
    sourceMemories: frozenArray(item, "source_memories", path, parseMemoryVersionRef),
    proofDigest: parseWireDigest(required(item, "proof_digest", path), `${path}.proof_digest`),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryRecord(value: JsonValue, path = "memory_record"): MemoryRecord {
  const item = objectValue(value, path);
  return Object.freeze({
    id: stringField(item, "id", path),
    tenantId: stringField(item, "tenant_id", path),
    kind: enumField(item, "kind", path, ["working", "episodic", "procedural", "reflective"] as const),
    agentId: stringField(item, "agent_id", path),
    content: required(item, "content", path),
    text: stringField(item, "text", path, true),
    sourceDigest: required(item, "source_digest", path) === null ? null : stringField(item, "source_digest", path),
    provenanceIds: stringArray(item, "provenance_ids", path),
    eventTime: optional(item, "event_time", path, integerValue),
    expiresAt: required(item, "expires_at", path) === null ? null : integerField(item, "expires_at", path),
    version: uintField(item, "version", path),
    systemFrom: uintField(item, "system_from", path),
    systemTo: required(item, "system_to", path) === null ? null : uintField(item, "system_to", path),
    deleted: booleanField(item, "deleted", path),
    derivation: optional(item, "derivation", path, parseMemoryDerivation),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemorySearchTrace(value: JsonValue, path = "memory_search_trace"): MemorySearchTrace {
  const item = objectValue(value, path);
  return Object.freeze({
    accessOperator: stringField(item, "access_operator", path),
    fulltextGeneration: required(item, "fulltext_generation", path) === null ? null : uintField(item, "fulltext_generation", path),
    fulltextWatermark: required(item, "fulltext_watermark", path) === null ? null : uintField(item, "fulltext_watermark", path),
    temporalGeneration: required(item, "temporal_generation", path) === null ? null : uintField(item, "temporal_generation", path),
    temporalWatermark: required(item, "temporal_watermark", path) === null ? null : uintField(item, "temporal_watermark", path),
    fulltextCandidates: required(item, "fulltext_candidates", path) === null ? null : uintField(item, "fulltext_candidates", path),
    attributeCandidates: required(item, "attribute_candidates", path) === null ? null : uintField(item, "attribute_candidates", path),
    temporalCandidates: required(item, "temporal_candidates", path) === null ? null : uintField(item, "temporal_candidates", path),
    intersectionCandidates: required(item, "intersection_candidates", path) === null ? null : uintField(item, "intersection_candidates", path),
    authorityExamined: uintField(item, "authority_examined", path),
    authorityMatched: uintField(item, "authority_matched", path),
    expiredFiltered: uintField(item, "expired_filtered", path),
    fallbackReason: required(item, "fallback_reason", path) === null ? null : stringField(item, "fallback_reason", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemorySearchResponse(value: JsonValue, path = "memory_search_response"): MemorySearchResponse {
  const item = objectValue(value, path);
  return Object.freeze({
    snapshotSeq: uintField(item, "snapshot_seq", path),
    effectiveAt: integerField(item, "effective_at", path),
    records: frozenArray(item, "records", path, parseMemoryRecord),
    trace: optional(item, "trace", path, parseMemorySearchTrace),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryExpiryCursor(value: JsonValue, path = "memory_expiry_cursor"): MemoryExpiryCursor {
  const item = objectValue(value, path);
  return Object.freeze({
    expiresAt: integerField(item, "expires_at", path),
    memoryId: stringField(item, "memory_id", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryTtlReapResponse(value: JsonValue, path = "memory_ttl_reap_response"): MemoryTtlReapResponse {
  const item = objectValue(value, path);
  return Object.freeze({
    batchId: stringField(item, "batch_id", path),
    requestDigest: stringField(item, "request_digest", path),
    candidateDigest: stringField(item, "candidate_digest", path),
    cutoff: integerField(item, "cutoff", path),
    scanned: uintField(item, "scanned", path),
    reaped: uintField(item, "reaped", path),
    concurrentSkips: uintField(item, "concurrent_skips", path),
    commitSeq: uintField(item, "commit_seq", path),
    lastCommitSeq: required(item, "last_commit_seq", path) === null ? null : uintField(item, "last_commit_seq", path),
    nextAfter: optional(item, "next_after", path, parseMemoryExpiryCursor),
    deadlineExhausted: booleanField(item, "deadline_exhausted", path),
    idempotentReplay: booleanField(item, "idempotent_replay", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackMemoryTarget(value: JsonValue, path = "memory_feedback_memory_target"): MemoryFeedbackMemoryTarget {
  const item = objectValue(value, path);
  return Object.freeze({
    targetType: enumField(item, "target_type", path, ["memory"] as const),
    memoryId: stringField(item, "memory_id", path),
    version: uintField(item, "version", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackClaimTarget(value: JsonValue, path = "memory_feedback_claim_target"): MemoryFeedbackClaimTarget {
  const item = objectValue(value, path);
  return Object.freeze({
    targetType: enumField(item, "target_type", path, ["claim"] as const),
    claimId: stringField(item, "claim_id", path),
    systemFrom: uintField(item, "system_from", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackEvidenceTarget(value: JsonValue, path = "memory_feedback_evidence_target"): MemoryFeedbackEvidenceTarget {
  const item = objectValue(value, path);
  return Object.freeze({
    targetType: enumField(item, "target_type", path, ["evidence"] as const),
    evidenceId: stringField(item, "evidence_id", path),
    commitSeq: uintField(item, "commit_seq", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackQueryAnswerTarget(value: JsonValue, path = "memory_feedback_query_answer_target"): MemoryFeedbackQueryAnswerTarget {
  const item = objectValue(value, path);
  return Object.freeze({
    targetType: enumField(item, "target_type", path, ["query_answer"] as const),
    queryDigest: stringField(item, "query_digest", path),
    answerDigest: stringField(item, "answer_digest", path),
    snapshotSeq: uintField(item, "snapshot_seq", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackRecord(value: JsonValue, path = "memory_feedback_record"): MemoryFeedbackRecord {
  const item = objectValue(value, path);
  return Object.freeze({
    id: stringField(item, "id", path),
    tenantId: stringField(item, "tenant_id", path),
    target: parseMemoryFeedbackTarget(required(item, "target", path), `${path}.target`),
    actorKind: enumField(item, "actor_kind", path, ["user", "agent", "reviewer", "system"] as const),
    actorSubject: stringField(item, "actor_subject", path),
    authority: enumField(item, "authority", path, ["authenticated", "reviewed"] as const),
    policyGeneration: uintField(item, "policy_generation", path),
    securityContextDigest: parseWireDigest(required(item, "security_context_digest", path), `${path}.security_context_digest`),
    signal: enumField(item, "signal", path, ["helpful", "unhelpful", "correct", "incorrect", "task_succeeded", "task_failed", "harmful", "duplicate"] as const),
    reason: stringField(item, "reason", path, true),
    evidenceIds: stringArray(item, "evidence_ids", path),
    executionReceiptId: required(item, "execution_receipt_id", path) === null ? null : stringField(item, "execution_receipt_id", path),
    commitSeq: uintField(item, "commit_seq", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackCursor(value: JsonValue, path = "memory_feedback_cursor"): MemoryFeedbackCursor {
  const item = objectValue(value, path);
  return Object.freeze({
    commitSeq: uintField(item, "commit_seq", path),
    feedbackId: stringField(item, "feedback_id", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackSearchResponse(value: JsonValue, path = "memory_feedback_search_response"): MemoryFeedbackSearchResponse {
  const item = objectValue(value, path);
  return Object.freeze({
    records: frozenArray(item, "records", path, parseMemoryFeedbackRecord),
    nextAfter: optional(item, "next_after", path, parseMemoryFeedbackCursor),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackAdjudicationRecord(value: JsonValue, path = "memory_feedback_adjudication_record"): MemoryFeedbackAdjudicationRecord {
  const item = objectValue(value, path);
  return Object.freeze({
    id: stringField(item, "id", path),
    tenantId: stringField(item, "tenant_id", path),
    feedbackId: stringField(item, "feedback_id", path),
    previousAdjudicationId: item.previous_adjudication_id === undefined || item.previous_adjudication_id === null
      ? null : stringField(item, "previous_adjudication_id", path),
    previousRevision: uintField(item, "previous_revision", path),
    previousRevisionCommitSeq: uintField(item, "previous_revision_commit_seq", path),
    revision: uintField(item, "revision", path),
    disposition: enumField(item, "disposition", path, ["active", "invalidated", "revoked"] as const),
    reviewerSubject: stringField(item, "reviewer_subject", path),
    authority: enumField(item, "authority", path, ["authenticated", "reviewed"] as const),
    policyGeneration: uintField(item, "policy_generation", path),
    securityContextDigest: parseWireDigest(required(item, "security_context_digest", path), `${path}.security_context_digest`),
    reason: stringField(item, "reason", path, true),
    evidenceIds: stringArray(item, "evidence_ids", path),
    commitSeq: uintField(item, "commit_seq", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackAdjudicationState(value: JsonValue, path = "memory_feedback_adjudication_state"): MemoryFeedbackAdjudicationState {
  const item = objectValue(value, path);
  return Object.freeze({
    tenantId: stringField(item, "tenant_id", path),
    feedbackId: stringField(item, "feedback_id", path),
    disposition: enumField(item, "disposition", path, ["active", "invalidated", "revoked"] as const),
    revision: uintField(item, "revision", path),
    revisionCommitSeq: uintField(item, "revision_commit_seq", path),
    adjudicationId: item.adjudication_id === undefined || item.adjudication_id === null
      ? null : stringField(item, "adjudication_id", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackAdjudicationCursor(value: JsonValue, path = "memory_feedback_adjudication_cursor"): MemoryFeedbackAdjudicationCursor {
  const item = objectValue(value, path);
  return Object.freeze({ revision: uintField(item, "revision", path), raw: Object.freeze({ ...item }) });
}

export function parseMemoryFeedbackAdjudicationSearchResponse(value: JsonValue, path = "memory_feedback_adjudication_search_response"): MemoryFeedbackAdjudicationSearchResponse {
  const item = objectValue(value, path);
  return Object.freeze({
    records: frozenArray(item, "records", path, parseMemoryFeedbackAdjudicationRecord),
    nextAfter: optional(item, "next_after", path, parseMemoryFeedbackAdjudicationCursor),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryConsolidationRecord(value: JsonValue, path = "memory_consolidation_record"): MemoryConsolidationRecord {
  const item = objectValue(value, path);
  return Object.freeze({
    id: stringField(item, "id", path),
    tenantId: stringField(item, "tenant_id", path),
    mode: enumField(item, "mode", path, ["derive_lesson", "reinforce_procedure"] as const),
    sourceMemories: frozenArray(item, "source_memories", path, parseMemoryVersionRef),
    feedbackIds: stringArray(item, "feedback_ids", path),
    feedbackAdjudicationIds: item.feedback_adjudication_ids === undefined
      ? Object.freeze([]) : stringArray(item, "feedback_adjudication_ids", path),
    executionReceiptIds: stringArray(item, "execution_receipt_ids", path),
    evidenceIds: stringArray(item, "evidence_ids", path),
    targetMemoryId: stringField(item, "target_memory_id", path),
    targetMemoryVersion: uintField(item, "target_memory_version", path),
    authoritySnapshot: uintField(item, "authority_snapshot", path),
    evaluatedAt: integerField(item, "evaluated_at", path),
    policyId: stringField(item, "policy_id", path),
    policyVersion: u32Field(item, "policy_version", path),
    proofDigest: parseWireDigest(required(item, "proof_digest", path), `${path}.proof_digest`),
    commitSeq: uintField(item, "commit_seq", path),
    raw: Object.freeze({ ...item }),
  });
}

export function parseMemoryFeedbackTarget(value: JsonValue, path: string): MemoryFeedbackTarget {
  const item = objectValue(value, path);
  const tag = stringField(item, "target_type", path);
  if (tag === "memory") return parseMemoryFeedbackMemoryTarget(value, path);
  if (tag === "claim") return parseMemoryFeedbackClaimTarget(value, path);
  if (tag === "evidence") return parseMemoryFeedbackEvidenceTarget(value, path);
  if (tag === "query_answer") return parseMemoryFeedbackQueryAnswerTarget(value, path);
  return invalid(`${path}.target_type has an unsupported value`);
}

export function parseMemoryList(value: JsonValue): readonly MemoryRecord[] {
  return frozenArray({ records: value }, "records", "memories", parseMemoryRecord);
}
