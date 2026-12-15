export interface QueryAuditReadRequest {
  readonly throughSeq?: bigint | null;
  readonly afterSeq?: bigint;
  readonly maxRows?: number;
  readonly maxMaterializedBytes?: number;
  readonly deadlineMs?: number;
}

export type QueryAuditPublication = "atomic" | "materialized_page" | "streaming_page";

export interface QueryAuditRuleStamp {
  readonly generation: bigint;
  readonly digest: readonly number[];
}

export interface QueryAuditPage {
  readonly executionId: string;
  readonly pageOrdinal: number;
  readonly identityDigest: readonly number[];
  readonly ruleStamp: QueryAuditRuleStamp;
  readonly authorizationDigest: readonly number[];
  readonly planDigest: readonly number[];
  readonly snapshotSeq: bigint;
  readonly requestDigest: readonly number[];
  readonly publication: QueryAuditPublication;
  readonly rowCount: number;
  readonly resultDigest: readonly number[];
}

export interface QueryAuditEvent {
  readonly id: string;
  readonly tenantId: string;
  readonly action: string;
  readonly subject: string;
  readonly outcome: string;
  readonly timestamp: bigint;
  readonly commitSeq: bigint;
}

export interface QueryAuditReadEntry {
  readonly audit: QueryAuditEvent;
  readonly page: QueryAuditPage;
}

export interface QueryAuditReadPage {
  readonly throughSeq: bigint;
  readonly entries: readonly QueryAuditReadEntry[];
  readonly nextAfterSeq: bigint | null;
}
