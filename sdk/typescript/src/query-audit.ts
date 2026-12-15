import type { Endpoint } from "./endpoints.js";
import { InvalidRequestError, ProtocolError } from "./errors.js";
import type { QueryAuditEvent, QueryAuditPage, QueryAuditPublication, QueryAuditReadEntry,
  QueryAuditReadPage, QueryAuditReadRequest } from "./query-audit-models.js";

const U64 = 18446744073709551615n;
const I64_MIN = -9223372036854775808n;
const invalid = (): never => { throw new ProtocolError("invalid Query audit response"); };
type Fields = Readonly<Record<string, unknown>>;

function requestNumber(value: unknown, min: number, max: number): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new InvalidRequestError("Query audit request exceeds its bound");
  }
  return value;
}

function requestSeq(value: unknown, min: bigint): bigint {
  if (typeof value !== "bigint" || value < min || value > U64) {
    throw new InvalidRequestError("Query audit sequence must be an exact u64");
  }
  return value;
}

export function validateExpectedTenant(expectedTenant: string): void {
  if (typeof expectedTenant !== "string" || expectedTenant.length === 0) {
    throw new InvalidRequestError("expected Query audit tenant is empty");
  }
}

export function queryAuditEndpoint(request: QueryAuditReadRequest): Endpoint {
  if (typeof request !== "object" || request === null || Array.isArray(request) ||
      Object.keys(request).some((key) => !["throughSeq", "afterSeq", "maxRows", "maxMaterializedBytes", "deadlineMs"].includes(key))) {
    throw new InvalidRequestError("invalid Query audit request fields");
  }
  const after = requestSeq(request.afterSeq === undefined ? 0n : request.afterSeq, 0n);
  const rows = requestNumber(request.maxRows === undefined ? 16 : request.maxRows, 1, 256);
  const bytes = requestNumber(request.maxMaterializedBytes === undefined ? 65536 : request.maxMaterializedBytes, 1, 16 * 1024 * 1024);
  const deadline = requestNumber(request.deadlineMs === undefined ? 30000 : request.deadlineMs, 1, 30000);
  const through = request.throughSeq === undefined || request.throughSeq === null
    ? null : requestSeq(request.throughSeq, after);
  const params = new URLSearchParams({ after_seq: String(after), max_rows: String(rows),
    max_materialized_bytes: String(bytes), deadline_ms: String(deadline) });
  if (through !== null) params.set("through_seq", String(through));
  return Object.freeze({ name: "query_audit_history", method: "GET",
    pathAndQuery: `/v1/audit/query-pages?${params}`, body: "forbidden",
    requiresIdempotency: false, requiresApproval: false, response: "json" });
}

function closed(value: unknown, required: readonly string[], optional: readonly string[] = []): Fields {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return invalid();
  const keys = Object.keys(value);
  if (required.some((key) => !keys.includes(key)) ||
      keys.some((key) => !required.includes(key) && !optional.includes(key))) return invalid();
  return value as Fields;
}

function uint(value: unknown): bigint {
  if (typeof value !== "bigint" || value < 0n || value > U64) return invalid();
  return value;
}

function u32(value: unknown): number {
  const integer = uint(value);
  if (integer > 4294967295n) return invalid();
  return Number(integer);
}

function digest(value: unknown): readonly number[] {
  if (!Array.isArray(value) || value.length !== 32) return invalid();
  return Object.freeze(value.map((byte: unknown) => {
    const integer = uint(byte);
    if (integer > 255n) return invalid();
    return Number(integer);
  }));
}

function string(value: unknown): string {
  if (typeof value !== "string") return invalid();
  return value;
}

function event(value: unknown): QueryAuditEvent {
  const item = closed(value, ["id", "tenant_id", "action", "subject", "object_ids", "outcome", "timestamp", "commit_seq"], ["hook"]);
  if (("hook" in item && item.hook !== null) || !Array.isArray(item.object_ids) || item.object_ids.length !== 0) return invalid();
  const subject = string(item.subject);
  if (subject.length === 0 || new TextEncoder().encode(subject).byteLength > 512 || subject.trim() !== subject) return invalid();
  for (const char of subject) {
    const code = char.codePointAt(0);
    if (code === undefined || code < 32 || code === 127) return invalid();
  }
  const timestamp = item.timestamp;
  if (typeof timestamp !== "bigint" || timestamp < I64_MIN || timestamp > 9223372036854775807n) return invalid();
  return Object.freeze({ id: string(item.id), tenantId: string(item.tenant_id), action: string(item.action),
    subject, outcome: string(item.outcome), timestamp, commitSeq: uint(item.commit_seq) });
}

function page(value: unknown): QueryAuditPage {
  const item = closed(value, ["execution_id", "page_ordinal", "identity_digest", "rule_stamp", "authorization_digest",
    "plan_digest", "snapshot_seq", "request_digest", "publication", "row_count", "result_digest"]);
  const stamp = closed(item.rule_stamp, ["generation", "digest"]);
  const publication = string(item.publication);
  if (!["atomic", "materialized_page", "streaming_page"].includes(publication)) return invalid();
  const executionId = string(item.execution_id);
  if (!/^[0-9a-f]{32}$/u.test(executionId)) return invalid();
  return Object.freeze({ executionId, pageOrdinal: u32(item.page_ordinal), identityDigest: digest(item.identity_digest),
    ruleStamp: Object.freeze({ generation: uint(stamp.generation), digest: digest(stamp.digest) }),
    authorizationDigest: digest(item.authorization_digest), planDigest: digest(item.plan_digest),
    snapshotSeq: uint(item.snapshot_seq), requestDigest: digest(item.request_digest),
    publication: publication as QueryAuditPublication, rowCount: u32(item.row_count),
    resultDigest: digest(item.result_digest) });
}

export function parseQueryAuditPage(value: unknown, request: QueryAuditReadRequest,
  expectedTenant: string): QueryAuditReadPage {
  const item = closed(value, ["through_seq", "entries", "next_after_seq"]);
  const throughSeq = uint(item.through_seq);
  const afterSeq = request.afterSeq ?? 0n;
  const entries = item.entries;
  const nextAfterSeq = item.next_after_seq === null ? null : uint(item.next_after_seq);
  if (!Array.isArray(entries) || entries.length > (request.maxRows ?? 16) || throughSeq < afterSeq ||
      (request.throughSeq !== null && request.throughSeq !== undefined && throughSeq !== request.throughSeq) ||
      (nextAfterSeq !== null && entries.length === 0)) return invalid();
  let previous = afterSeq;
  const identities = new Set<string>();
  const parsed: QueryAuditReadEntry[] = [];
  for (const raw of entries) {
    const entry = closed(raw, ["audit", "page"]);
    const audit = event(entry.audit);
    const proof = page(entry.page);
    const identity = `${proof.executionId}:${proof.pageOrdinal}`;
    if (audit.commitSeq <= previous || audit.commitSeq > throughSeq || audit.tenantId !== expectedTenant ||
        audit.action !== "query_page_prepared" || audit.outcome !== "committed" ||
        audit.id !== `query-audit:${identity}` || proof.snapshotSeq >= audit.commitSeq || proof.rowCount > 10000 ||
        (proof.publication === "atomic" && proof.pageOrdinal !== 0) || identities.has(identity)) return invalid();
    identities.add(identity);
    previous = audit.commitSeq;
    parsed.push(Object.freeze({ audit, page: proof }));
  }
  if (nextAfterSeq !== null && nextAfterSeq !== previous) return invalid();
  return Object.freeze({ throughSeq, entries: Object.freeze(parsed), nextAfterSeq });
}
