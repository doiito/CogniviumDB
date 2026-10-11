import type { RetentionSwitchLimits } from "./retention-write-models.js";
import type { RetentionScrubResponse } from "./retention-scrub-models.js";

/** Remote volatile locators, not local/native leases. Do not log or persist session. */
export interface RetentionCatchUpRequest {
  readonly generation: bigint | string | number;
  readonly limits?: RetentionSwitchLimits;
}
export interface RetentionCatchUpSessionRequest { readonly session: string }
export interface RetentionCatchUpSessionSwitchRequest extends RetentionCatchUpSessionRequest {
  readonly expectedActive: bigint | string | number | null;
}
export interface RetentionCatchUpResponse extends Omit<RetentionScrubResponse, "scope"> {
  readonly observedHead: bigint;
  readonly examinedCommits: bigint;
  readonly appliedCommits: bigint;
  readonly appliedMutations: bigint;
}
export interface RetentionCatchUpSessionResponse {
  readonly session: string;
  readonly observation: RetentionCatchUpResponse;
}
export interface RetentionCatchUpCancelled { readonly released: true }
