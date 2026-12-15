export type RetentionLifecycleState = "building" | "ready" | "active" | "retired" | "reclaimed" | "failed";
export type RetentionRuntimePhase = "unavailable" | "opening" | "active" | "fenced";
export interface RetentionReadRequest { readonly deadlineMs?: number }
export interface RetentionGenerationsRequest extends RetentionReadRequest {
  readonly state?: RetentionLifecycleState;
  readonly continuation?: string;
  readonly limit?: number;
  readonly maximumExamined?: number;
  readonly maximumOutputBytes?: number;
}
export interface RetentionGenerationMetadata {
  readonly generation: bigint;
  readonly state: RetentionLifecycleState;
  readonly targetSeq: bigint;
  readonly baseSeq: bigint;
  readonly deltaSeq: bigint;
  readonly artifactBytes: bigint | null;
  readonly activatedAt: bigint | null;
  readonly retiredAt: bigint | null;
  readonly reclaimedAt: bigint | null;
  readonly hasFailure: boolean;
}
export interface RetentionGenerationsResponse {
  readonly rows: readonly RetentionGenerationMetadata[];
  readonly revision: bigint;
  readonly examined: number;
  readonly continuation: string | null;
}
export interface RetentionHealthResponse {
  readonly catalogRevision: bigint;
  readonly totalGenerations: bigint;
  readonly building: bigint;
  readonly ready: bigint;
  readonly active: bigint;
  readonly retired: bigint;
  readonly reclaimed: bigint;
  readonly failed: bigint;
  readonly providerConfigBytes: bigint;
  readonly referencedArtifactBytes: bigint;
  readonly catalogActiveGeneration: bigint | null;
  readonly runtimePhase: RetentionRuntimePhase;
  readonly runtimeGeneration: bigint | null;
  readonly runtimeDurableHead: bigint | null;
  readonly runtimeHasError: boolean;
}
