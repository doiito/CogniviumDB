import { InvalidRequestError } from "./errors.js";

export type BodyPolicy = "required" | "forbidden";
export type ResponseKind = "json" | "bytes";

export interface Endpoint {
  readonly name: string;
  readonly method: "GET" | "POST" | "DELETE";
  readonly pathAndQuery: string;
  readonly body: BodyPolicy;
  readonly requiresIdempotency: boolean;
  readonly response: ResponseKind;
}

function endpoint(
  name: string,
  method: Endpoint["method"],
  pathAndQuery: string,
  body: BodyPolicy,
  requiresIdempotency: boolean,
  response: ResponseKind = "json",
): Endpoint {
  return Object.freeze({ name, method, pathAndQuery, body, requiresIdempotency, response });
}

export const INGEST = endpoint("ingest", "POST", "/v1/knowledge/external-observations", "required", true);
export const QUERY = endpoint("query", "POST", "/v1/query", "required", false);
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

function boundedInteger(name: string, value: number, minimum: number, maximum: number): void {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new InvalidRequestError(`${name} must be within ${minimum}..=${maximum}`);
  }
}
