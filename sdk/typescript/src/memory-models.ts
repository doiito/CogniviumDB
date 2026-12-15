import type { JsonObject, JsonValue } from "./models.js";

export type MemoryKind = "working" | "episodic" | "procedural" | "reflective";
export type MemoryFeedbackActorKind = "user" | "agent" | "reviewer" | "system";
export type MemoryFeedbackAuthority = "authenticated" | "reviewed";
export type MemoryFeedbackDisposition = "active" | "invalidated" | "revoked";
export type MemoryFeedbackSignal = "helpful" | "unhelpful" | "correct" | "incorrect" | "task_succeeded" | "task_failed" | "harmful" | "duplicate";
export type MemoryConsolidationMode = "derive_lesson" | "reinforce_procedure";

export interface WireDigest {
  readonly algorithm: string;
  readonly value: string;
  readonly raw: JsonObject;
}

export interface ManagedWriteResponse {
  readonly id: string;
  readonly version: number;
  readonly commitSeq: number;
  readonly traceId: string;
  readonly idempotentReplay: boolean;
  readonly raw: JsonObject;
}

export interface MemoryVersionRef {
  readonly memoryId: string;
  readonly version: number;
  readonly raw: JsonObject;
}

export interface MemoryDerivation {
  readonly consolidationId: string;
  readonly policyId: string;
  readonly policyVersion: number;
  readonly sourceMemories: readonly MemoryVersionRef[];
  readonly proofDigest: WireDigest;
  readonly raw: JsonObject;
}

export interface MemoryRecord {
  readonly id: string;
  readonly tenantId: string;
  readonly kind: MemoryKind;
  readonly agentId: string;
  readonly content: JsonValue;
  readonly text: string;
  readonly sourceDigest: string | null;
  readonly provenanceIds: readonly string[];
  readonly eventTime: number | null;
  readonly expiresAt: number | null;
  readonly version: number;
  readonly systemFrom: number;
  readonly systemTo: number | null;
  readonly deleted: boolean;
  readonly derivation: MemoryDerivation | null;
  readonly raw: JsonObject;
}

export interface MemorySearchTrace {
  readonly accessOperator: string;
  readonly fulltextGeneration: number | null;
  readonly fulltextWatermark: number | null;
  readonly temporalGeneration: number | null;
  readonly temporalWatermark: number | null;
  readonly fulltextCandidates: number | null;
  readonly attributeCandidates: number | null;
  readonly temporalCandidates: number | null;
  readonly intersectionCandidates: number | null;
  readonly authorityExamined: number;
  readonly authorityMatched: number;
  readonly expiredFiltered: number;
  readonly fallbackReason: string | null;
  readonly raw: JsonObject;
}

export interface MemorySearchResponse {
  readonly snapshotSeq: number;
  readonly effectiveAt: number;
  readonly records: readonly MemoryRecord[];
  readonly trace: MemorySearchTrace | null;
  readonly raw: JsonObject;
}

export interface MemoryExpiryCursor {
  readonly expiresAt: number;
  readonly memoryId: string;
  readonly raw: JsonObject;
}

export interface MemoryTtlReapResponse {
  readonly batchId: string;
  readonly requestDigest: string;
  readonly candidateDigest: string;
  readonly cutoff: number;
  readonly scanned: number;
  readonly reaped: number;
  readonly concurrentSkips: number;
  readonly commitSeq: number;
  readonly lastCommitSeq: number | null;
  readonly nextAfter: MemoryExpiryCursor | null;
  readonly deadlineExhausted: boolean;
  readonly idempotentReplay: boolean;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackMemoryTarget {
  readonly targetType: "memory";
  readonly memoryId: string;
  readonly version: number;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackClaimTarget {
  readonly targetType: "claim";
  readonly claimId: string;
  readonly systemFrom: number;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackEvidenceTarget {
  readonly targetType: "evidence";
  readonly evidenceId: string;
  readonly commitSeq: number;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackQueryAnswerTarget {
  readonly targetType: "query_answer";
  readonly queryDigest: string;
  readonly answerDigest: string;
  readonly snapshotSeq: number;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackRecord {
  readonly id: string;
  readonly tenantId: string;
  readonly target: MemoryFeedbackTarget;
  readonly actorKind: MemoryFeedbackActorKind;
  readonly actorSubject: string;
  readonly authority: MemoryFeedbackAuthority;
  readonly policyGeneration: number;
  readonly securityContextDigest: WireDigest;
  readonly signal: MemoryFeedbackSignal;
  readonly reason: string;
  readonly evidenceIds: readonly string[];
  readonly executionReceiptId: string | null;
  readonly commitSeq: number;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackCursor {
  readonly commitSeq: number;
  readonly feedbackId: string;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackSearchResponse {
  readonly records: readonly MemoryFeedbackRecord[];
  readonly nextAfter: MemoryFeedbackCursor | null;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackAdjudicationRecord {
  readonly id: string;
  readonly tenantId: string;
  readonly feedbackId: string;
  readonly previousAdjudicationId: string | null;
  readonly previousRevision: number;
  readonly previousRevisionCommitSeq: number;
  readonly revision: number;
  readonly disposition: MemoryFeedbackDisposition;
  readonly reviewerSubject: string;
  readonly authority: MemoryFeedbackAuthority;
  readonly policyGeneration: number;
  readonly securityContextDigest: WireDigest;
  readonly reason: string;
  readonly evidenceIds: readonly string[];
  readonly commitSeq: number;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackAdjudicationState {
  readonly tenantId: string;
  readonly feedbackId: string;
  readonly disposition: MemoryFeedbackDisposition;
  readonly revision: number;
  readonly revisionCommitSeq: number;
  readonly adjudicationId: string | null;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackAdjudicationCursor {
  readonly revision: number;
  readonly raw: JsonObject;
}

export interface MemoryFeedbackAdjudicationSearchResponse {
  readonly records: readonly MemoryFeedbackAdjudicationRecord[];
  readonly nextAfter: MemoryFeedbackAdjudicationCursor | null;
  readonly raw: JsonObject;
}

export interface MemoryConsolidationRecord {
  readonly id: string;
  readonly tenantId: string;
  readonly mode: MemoryConsolidationMode;
  readonly sourceMemories: readonly MemoryVersionRef[];
  readonly feedbackIds: readonly string[];
  readonly feedbackAdjudicationIds: readonly string[];
  readonly executionReceiptIds: readonly string[];
  readonly evidenceIds: readonly string[];
  readonly targetMemoryId: string;
  readonly targetMemoryVersion: number;
  readonly authoritySnapshot: number;
  readonly evaluatedAt: number;
  readonly policyId: string;
  readonly policyVersion: number;
  readonly proofDigest: WireDigest;
  readonly commitSeq: number;
  readonly raw: JsonObject;
}

export type MemoryFeedbackTarget = MemoryFeedbackMemoryTarget | MemoryFeedbackClaimTarget | MemoryFeedbackEvidenceTarget | MemoryFeedbackQueryAnswerTarget;
