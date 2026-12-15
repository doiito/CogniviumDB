import type { RetentionInspectionLimits } from "./retention-scrub-models.js";
import type { RetentionLifecycleState } from "./retention-models.js";

export type RetentionTerminalKind = "reclaim_retired" | "discard_failed";
export type RetentionReclamationDisposition = "eligible" | "busy" | "grace_pending" | "incompatible_lifecycle";
export interface RetentionReclamationPlanRequest {
  readonly operation: RetentionTerminalKind;
  readonly minimumRetiredCommits?: bigint;
  readonly continuation?: string | null;
  readonly limit?: number;
  readonly maximumExamined?: number;
  readonly maximumOutputBytes?: number;
  readonly limits?: RetentionInspectionLimits;
}
export interface RetentionReclamationPlanRow {
  readonly generation: bigint;
  readonly state: RetentionLifecycleState;
  readonly retiredAt: bigint | null;
  readonly artifactBytes: bigint | null;
  readonly disposition: RetentionReclamationDisposition;
}
export interface RetentionReclamationPlanResponse {
  readonly operation: RetentionTerminalKind;
  readonly revision: bigint;
  readonly observedHead: bigint;
  readonly minimumRetiredCommits: bigint;
  readonly examined: number;
  readonly rows: readonly RetentionReclamationPlanRow[];
  readonly continuation: string | null;
}
export interface RetentionDiscardFailedRequest {
  readonly generations: readonly bigint[];
  readonly expectedCatalogRevision: bigint;
  readonly limits?: RetentionInspectionLimits;
}
export interface RetentionReclaimRequest extends RetentionDiscardFailedRequest {
  readonly minimumRetiredCommits?: bigint;
}
export interface RetentionTerminalResponse {
  readonly operation: RetentionTerminalKind;
  readonly generations: readonly bigint[];
  readonly state: "reclaimed";
  readonly commitSeq: bigint;
  readonly traceId: string;
  readonly idempotentReplay: boolean;
}
export interface RetentionTerminalProgress {
  readonly quarantined: bigint;
  readonly quarantinedBytes: bigint;
  readonly physicalPending: bigint;
}
export interface RetentionTerminalHttpResponse {
  readonly receipt: RetentionTerminalResponse;
  readonly physicalProgress: RetentionTerminalProgress | null;
}
