export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { readonly [key: string]: JsonValue };
export type JsonObject = { readonly [key: string]: JsonValue };
export type RetrievalMode = "strict" | "best_effort";
export type QueryPageExecution = "materialized" | "streaming" | "auto";

export interface ApiResponse {
  readonly status: number;
  readonly protocolVersion: string;
  readonly traceId: string | null;
  readonly value: JsonValue;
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
