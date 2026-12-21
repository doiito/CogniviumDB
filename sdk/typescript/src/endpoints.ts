import { InvalidRequestError } from "./errors.js";

export type BodyPolicy = "required" | "forbidden";
export type ResponseKind = "json" | "bytes";

export interface Endpoint {
  readonly name: string;
  readonly method: "GET" | "POST" | "DELETE";
  readonly pathAndQuery: string;
  readonly body: BodyPolicy;
  readonly requiresIdempotency: boolean;
  readonly requiresApproval: boolean;
  readonly response: ResponseKind;
  readonly maxResponseBytes?: number;
}

function endpoint(
  name: string,
  method: Endpoint["method"],
  pathAndQuery: string,
  body: BodyPolicy,
  requiresIdempotency: boolean,
  response: ResponseKind = "json",
  requiresApproval = false,
): Endpoint {
  return Object.freeze({
    name,
    method,
    pathAndQuery,
    body,
    requiresIdempotency,
    requiresApproval,
    response,
  });
}

export const INGEST = endpoint("ingest", "POST", "/v1/knowledge/external-observations", "required", true);
export const QUERY = endpoint("query", "POST", "/v1/query", "required", false);
export const QUERY_SQL = endpoint("query_sql", "POST", "/v1/query/sql", "required", false);
export const QUERY_PAGE = endpoint("query_page", "POST", "/v1/query/pages", "required", false);
export const GRAPH_RAG = endpoint("graph_rag", "POST", "/v1/retrieval/graph-rag", "required", false);
export const REGISTER_CONTEXT = endpoint("register_context", "POST", "/v1/schema/contexts", "required", true);
export const UPSERT_SEMANTIC_DOCUMENT = endpoint(
  "upsert_semantic_document",
  "POST",
  "/v1/semantic/documents",
  "required",
  true,
);
export const UPSERT_MEMORY = endpoint("upsert_memory", "POST", "/v1/memories", "required", true);
export const SEARCH_MEMORIES = endpoint("search_memories", "POST", "/v1/memories/search", "required", false);
export const REAP_EXPIRED_MEMORIES = endpoint(
  "reap_expired_memories",
  "POST",
  "/v1/memories/maintenance/reap-expired",
  "required",
  true,
);
export const RECORD_MEMORY_FEEDBACK = endpoint(
  "record_memory_feedback",
  "POST",
  "/v1/memory-feedback",
  "required",
  true,
);
export const RECORD_REVIEWED_MEMORY_FEEDBACK = endpoint(
  "record_reviewed_memory_feedback",
  "POST",
  "/v1/memory-feedback/reviewed",
  "required",
  true,
);
export const SEARCH_MEMORY_FEEDBACK = endpoint(
  "search_memory_feedback",
  "POST",
  "/v1/memory-feedback/search",
  "required",
  false,
);
export const CONSOLIDATE_MEMORY = endpoint(
  "consolidate_memory",
  "POST",
  "/v1/memory-consolidations",
  "required",
  true,
);
export const ACK_OUTBOX = endpoint("ack_outbox", "POST", "/v1/events/outbox/ack", "required", true);

export function listMemories(agentId?: string): Endpoint {
  const query = agentId === undefined ? "" : `?agent_id=${component(agentId, 16 * 1024, "query value")}`;
  return endpoint("list_memories", "GET", `/v1/memories${query}`, "forbidden", false);
}

export function deleteMemory(memoryId: string): Endpoint {
  return endpoint(
    "delete_memory",
    "DELETE",
    `/v1/memories/${component(memoryId, 4096, "path segment")}`,
    "required",
    true,
  );
}

export function getMemoryFeedback(feedbackId: string): Endpoint {
  return endpoint(
    "get_memory_feedback",
    "GET",
    `/v1/memory-feedback/${component(feedbackId, 4096, "path segment")}`,
    "forbidden",
    false,
  );
}

export function adjudicateMemoryFeedback(feedbackId: string): Endpoint {
  return endpoint(
    "adjudicate_memory_feedback",
    "POST",
    `/v1/memory-feedback/${component(feedbackId, 4096, "path segment")}/adjudications`,
    "required",
    true,
  );
}

export function getMemoryFeedbackAdjudication(feedbackId: string): Endpoint {
  return endpoint(
    "get_memory_feedback_adjudication",
    "GET",
    `/v1/memory-feedback/${component(feedbackId, 4096, "path segment")}/adjudication`,
    "forbidden",
    false,
  );
}

export function searchMemoryFeedbackAdjudications(feedbackId: string): Endpoint {
  return endpoint(
    "search_memory_feedback_adjudications",
    "POST",
    `/v1/memory-feedback/${component(feedbackId, 4096, "path segment")}/adjudications/search`,
    "required",
    false,
  );
}

export function getMemoryConsolidation(consolidationId: string): Endpoint {
  return endpoint(
    "get_memory_consolidation",
    "GET",
    `/v1/memory-consolidations/${component(consolidationId, 4096, "path segment")}`,
    "forbidden",
    false,
  );
}

export interface OutboxQuery {
  readonly consumer?: string;
  readonly afterSeq?: number;
  readonly limit?: number;
}

export function outbox(options: OutboxQuery = {}): Endpoint {
  const query: string[] = [];
  if (options.consumer !== undefined) query.push(`consumer=${component(options.consumer, 16 * 1024, "query value")}`);
  if (options.afterSeq !== undefined) {
    boundedInteger("outbox afterSeq", options.afterSeq, 0, Number.MAX_SAFE_INTEGER);
    query.push(`after_seq=${options.afterSeq}`);
  }
  if (options.limit !== undefined) {
    boundedInteger("outbox limit", options.limit, 1, 10_000);
    query.push(`limit=${options.limit}`);
  }
  const suffix = query.length === 0 ? "" : `?${query.join("&")}`;
  return endpoint("outbox", "GET", `/v1/events/outbox${suffix}`, "forbidden", false);
}

export interface SemanticExportQuery {
  readonly format?: "compacted_json_ld" | "n_quads";
  readonly snapshotSeq?: number;
  readonly maximumBytes?: number;
  readonly deadlineMs?: number;
}

export function semanticExport(documentId: string, options: SemanticExportQuery = {}): Endpoint {
  const format = options.format ?? "compacted_json_ld";
  if (format !== "compacted_json_ld" && format !== "n_quads") {
    throw new InvalidRequestError("semantic export format is unsupported");
  }
  const maximumBytes = options.maximumBytes ?? 4 * 1024 * 1024;
  const deadlineMs = options.deadlineMs ?? 1000;
  boundedInteger("semantic export maximumBytes", maximumBytes, 1, 64 * 1024 * 1024);
  boundedInteger("semantic export deadlineMs", deadlineMs, 1, 30_000);
  const query = [`format=${format}`];
  if (options.snapshotSeq !== undefined) {
    boundedInteger("semantic export snapshotSeq", options.snapshotSeq, 0, Number.MAX_SAFE_INTEGER);
    query.push(`snapshot_seq=${options.snapshotSeq}`);
  }
  query.push(`maximum_bytes=${maximumBytes}`, `deadline_ms=${deadlineMs}`);
  const id = component(documentId, 4096, "path segment");
  return endpoint(
    "semantic_export",
    "GET",
    `/v1/semantic/documents/${id}/export?${query.join("&")}`,
    "forbidden",
    false,
    "bytes",
  );
}

export function getDeletionRecord(deletionId: string): Endpoint {
  const id = component(deletionId, 4096, "deletion ID");
  return endpoint(
    "get_deletion_record",
    "GET",
    `/v1/resources/deletions/${id}`,
    "forbidden",
    false,
  );
}

export function establishDeletionHold(deletionId: string): Endpoint {
  const id = component(deletionId, 4096, "deletion ID");
  return endpoint(
    "establish_deletion_hold",
    "POST",
    `/v1/resources/deletions/${id}/hold/establish`,
    "required",
    false,
    "json",
    true,
  );
}

export function releaseDeletionHold(deletionId: string): Endpoint {
  const id = component(deletionId, 4096, "deletion ID");
  return endpoint(
    "release_deletion_hold",
    "POST",
    `/v1/resources/deletions/${id}/hold/release`,
    "required",
    false,
    "json",
    true,
  );
}

function component(value: string, maximumBytes: number, label: string): string {
  const bytes = new TextEncoder().encode(value);
  if (bytes.length === 0 || bytes.length > maximumBytes) {
    throw new InvalidRequestError(`${label} must be within 1..=${maximumBytes} UTF-8 bytes`);
  }
  if (/[\u0000-\u001f\u007f]/u.test(value)) {
    throw new InvalidRequestError(`${label} must not contain control characters`);
  }
  return encodeURIComponent(value).replace(/[!'()*]/gu, (character) =>
    `%${character.codePointAt(0)?.toString(16).toUpperCase() ?? ""}`,
  ).replace(/%3A/giu, ":");
}

export function encodePathSegment(value: string, maximumBytes = 4096): string {
  return component(value, maximumBytes, "path segment");
}

function boundedInteger(name: string, value: number, minimum: number, maximum: number): void {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new InvalidRequestError(`${name} must be within ${minimum}..=${maximum}`);
  }
}
