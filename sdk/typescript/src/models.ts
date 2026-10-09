export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { readonly [key: string]: JsonValue };
export type JsonObject = { readonly [key: string]: JsonValue };
export type RetrievalMode = "strict" | "best_effort";
export type QueryPageExecution = "materialized" | "streaming" | "auto";
export type ClaimStatus =
  | "proposed"
  | "verified"
  | "contested"
  | "rejected"
  | "superseded"
  | "expired";
export type ContradictionStatus = "open" | "resolved";
export type ContradictionPolarity = "support" | "refute";
export type ContradictionResolutionKind =
  | "dominant_claim"
  | "context_dependent"
  | "false_positive";
export type ContradictionResolverKind = "reviewer" | "policy";

export type TypedValue =
  | { readonly type: "string"; readonly value: string }
  | { readonly type: "integer"; readonly value: number }
  | { readonly type: "float"; readonly value: number }
  | { readonly type: "boolean"; readonly value: boolean }
  | { readonly type: "resource"; readonly value: string }
  | { readonly type: "json"; readonly value: JsonValue };

export interface ArtifactEvidenceRef {
  readonly artifactId: string;
  readonly artifactVersion: number;
  readonly artifactSystemFrom: number;
}

export interface Evidence {
  readonly id: string;
  readonly tenantId: string;
  readonly artifactUri: string;
  readonly contentHash: string;
  readonly locator: string;
  readonly trust: number;
  readonly commitSeq: number;
  readonly artifactRef: ArtifactEvidenceRef | null;
}

export interface Claim {
  readonly id: string;
  readonly tenantId: string;
  readonly subject: string;
  readonly predicate: string;
  readonly object: TypedValue;
  readonly status: ClaimStatus;
  readonly validFrom: number;
  readonly validTo: number | null;
  readonly systemFrom: number;
  readonly systemTo: number | null;
  readonly evidenceIds: readonly string[];
  readonly confidence: number;
  readonly text: string;
  readonly embedding: readonly number[];
  readonly observationId: string;
  readonly attributes: JsonObject;
  readonly supersededBy: string | null;
}

export interface RankedFact {
  readonly claim: Claim;
  readonly score: number;
  readonly channels: readonly string[];
}

export interface ContradictionEvidenceLink {
  readonly claimId: string;
  readonly evidenceId: string;
  readonly polarity: ContradictionPolarity;
}

export interface ContradictionResolver {
  readonly kind: ContradictionResolverKind;
  readonly id: string;
  readonly version: string | null;
}

export interface ContradictionResolution {
  readonly kind: ContradictionResolutionKind;
  readonly dominantClaimId: string | null;
  readonly resolver: ContradictionResolver;
  readonly reasonCode: string;
  readonly reason: string;
}

export interface ContradictionRelation {
  readonly id: string;
  readonly tenantId: string;
  readonly leftClaimId: string;
  readonly rightClaimId: string;
  readonly status: ContradictionStatus;
  readonly evidenceLinks: readonly ContradictionEvidenceLink[];
  readonly reasonCode: string;
  readonly reason: string;
  readonly createdCommitSeq: number;
  readonly openedCommitSeq: number;
  readonly systemFrom: number;
  readonly systemTo: number | null;
  readonly resolution: ContradictionResolution | null;
  readonly resolvedCommitSeq: number | null;
}

export interface RetrievalTrace {
  readonly traceId: string;
  readonly snapshotSeq: number;
  readonly textCandidates: number;
  readonly vectorCandidates: number;
  readonly sparseCandidates: number;
  readonly expandedCandidates: number;
  readonly filteredCandidates: number;
  readonly elapsedMicros: number;
  readonly textIndexGeneration: number;
  readonly vectorIndexGeneration: number;
  readonly sparseIndexGeneration: number | null;
  readonly sparseIndexWatermark: number | null;
  readonly graphIndexGeneration: number;
  readonly graphAccessOperator: string | null;
  readonly graphAdjacencyVisits: number | null;
  readonly indexDegradationReason: string | null;
}

export interface EvidenceBundle {
  readonly snapshotSeq: number;
  readonly validTime: number;
  readonly facts: readonly RankedFact[];
  readonly evidence: readonly Evidence[];
  readonly conflicts: readonly string[];
  readonly conflictRelations: readonly ContradictionRelation[];
  readonly missingEvidence: readonly string[];
  readonly truncated: boolean;
  readonly degradation: readonly string[];
  readonly trace: RetrievalTrace;
  readonly raw: JsonObject;
}

export interface ApiResponse<Value = JsonValue> {
  readonly status: number;
  readonly protocolVersion: string;
  readonly traceId: string | null;
  readonly value: Value;
  readonly rawBody: Uint8Array;
}

export interface SemanticExport {
  readonly status: number;
  readonly protocolVersion: string;
  readonly traceId: string | null;
  readonly mediaType: "application/ld+json" | "application/n-quads";
  readonly content: Uint8Array;
  readonly profile: string;
  readonly datasetDigest: string;
  readonly contentDigest: string;
  readonly contextHash: string;
  readonly documentVersion: number;
  readonly snapshotSeq: number;
  readonly contextGeneration: number;
  readonly headers: Readonly<Record<string, string>>;
}

export interface GraphRagOptions {
  readonly query: string;
  readonly queryVector?: readonly number[];
  readonly maxHops?: number;
  readonly maxCandidates?: number;
  /** Shared index work, independent of returned candidates; default 1,000,000. */
  readonly maxIndexWork?: number;
  readonly maxEvidence?: number;
  readonly validTime?: number;
  readonly snapshotSeq?: number;
  readonly mode?: RetrievalMode;
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

export interface QueryIteratorOptions {
  readonly pageRows?: number;
  readonly execution?: QueryPageExecution;
  readonly maxPages?: number;
  readonly maxRows?: number;
  readonly totalTimeoutMs?: number;
  readonly signal?: AbortSignal;
}
