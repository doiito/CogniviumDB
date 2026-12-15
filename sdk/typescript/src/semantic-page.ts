import { encodePathSegment, type Endpoint } from "./endpoints.js";
import { InvalidRequestError, ProtocolError } from "./errors.js";

export const MAX_SEMANTIC_PAGE_ROWS = 64;
export const MAX_SEMANTIC_PAGE_EXAMINED = 65_536;
export const MAX_SEMANTIC_PAGE_CONTINUATION_BYTES = 256;
export const MAX_SEMANTIC_PAGE_OUTPUT_BYTES = 16 * 1024 * 1024;

const U64_MAX = 18446744073709551615n;
const encoder = new TextEncoder();

export interface SemanticDerivedPageRequest {
  readonly snapshotSeq?: bigint;
  readonly continuation?: string;
  readonly limit?: number;
  readonly maximumExamined?: number;
  readonly maximumOutputBytes?: number;
  readonly deadlineMs?: number;
}

export interface ProjectionRowsPageRequest {
  readonly generation?: bigint;
  readonly continuation?: string;
  readonly limit?: number;
  readonly maximumExamined?: number;
  readonly maximumOutputBytes?: number;
  readonly deadlineMs?: number;
}

export interface SemanticDerivedPage {
  readonly rows: ReadonlyArray<Readonly<Record<string, unknown>>>;
  readonly snapshotSeq: bigint;
  readonly examined: number;
  readonly continuation: string | null;
}

export interface ProjectionRowsPage {
  readonly rows: ReadonlyArray<Readonly<Record<string, unknown>>>;
  readonly snapshotSeq: bigint;
  readonly generation: bigint;
  readonly examined: number;
  readonly continuation: string | null;
}

interface CommonRequest {
  readonly continuation: string | null;
  readonly limit: number;
  readonly maximumExamined: number;
  readonly maximumOutputBytes: number;
  readonly deadlineMs: number;
}

interface DerivedRequest extends CommonRequest { readonly snapshotSeq: bigint | null }
interface ProjectionRequest extends CommonRequest { readonly generation: bigint | null }

export function semanticDerivedPageEndpoint(
  documentId: string,
  request: SemanticDerivedPageRequest = {},
): Endpoint {
  const id = resource(documentId);
  const value = validateDerivedRequest(request);
  return endpoint("semantic_derived_page", `/v1/semantic/documents/${id}/derived/pages`,
    value.snapshotSeq === null ? null : ["snapshot_seq", value.snapshotSeq], value);
}

export function projectionRowsPageEndpoint(
  projectionSetId: string,
  request: ProjectionRowsPageRequest = {},
): Endpoint {
  const id = resource(projectionSetId);
  const value = validateProjectionRequest(request);
  return endpoint("projection_rows_page", `/v1/projections/${id}/rows/pages`,
    value.generation === null ? null : ["generation", value.generation], value);
}

export function snapshotSemanticDerivedPageRequest(
  request: SemanticDerivedPageRequest = {},
): SemanticDerivedPageRequest {
  const value = validateDerivedRequest(request);
  return Object.freeze({
    ...(value.snapshotSeq === null ? {} : { snapshotSeq: value.snapshotSeq }),
    ...(value.continuation === null ? {} : { continuation: value.continuation }),
    limit: value.limit,
    maximumExamined: value.maximumExamined,
    maximumOutputBytes: value.maximumOutputBytes,
    deadlineMs: value.deadlineMs,
  });
}

export function snapshotProjectionRowsPageRequest(
  request: ProjectionRowsPageRequest = {},
): ProjectionRowsPageRequest {
  const value = validateProjectionRequest(request);
  return Object.freeze({
    ...(value.generation === null ? {} : { generation: value.generation }),
    ...(value.continuation === null ? {} : { continuation: value.continuation }),
    limit: value.limit,
    maximumExamined: value.maximumExamined,
    maximumOutputBytes: value.maximumOutputBytes,
    deadlineMs: value.deadlineMs,
  });
}

export function semanticPageDecodeOptions(
  request: SemanticDerivedPageRequest | ProjectionRowsPageRequest = {},
): { readonly maxBytes: number; readonly maxNodes: number; readonly maxDepth: number } {
  const maximumOutputBytes = common(request, selectorName(request)).maximumOutputBytes;
  return Object.freeze({ maxBytes: maximumOutputBytes, maxNodes: maximumOutputBytes, maxDepth: 128 });
}

export function parseSemanticDerivedPage(
  value: unknown,
  documentId: string,
  request: SemanticDerivedPageRequest = {},
): SemanticDerivedPage {
  resource(documentId);
  const requested = validateDerivedRequest(request);
  const envelope = closed(value, false);
  const commonValue = parseCommon(envelope, requested);
  if (requested.snapshotSeq !== null && requested.snapshotSeq !== commonValue.snapshotSeq) invalidProtocol();
  for (const row of commonValue.rows) derivedRow(row, documentId, commonValue.snapshotSeq);
  return Object.freeze({ ...commonValue, rows: Object.freeze(commonValue.rows) });
}

export function parseProjectionRowsPage(
  value: unknown,
  projectionSetId: string,
  request: ProjectionRowsPageRequest = {},
): ProjectionRowsPage {
  resource(projectionSetId);
  const requested = validateProjectionRequest(request);
  const envelope = closed(value, true);
  const commonValue = parseCommon(envelope, requested);
  const generation = positiveUint(envelope.generation);
  if (requested.generation !== null && requested.generation !== generation) invalidProtocol();
  for (const row of commonValue.rows) projectionRow(row, projectionSetId, generation, commonValue.snapshotSeq);
  return Object.freeze({ ...commonValue, generation, rows: Object.freeze(commonValue.rows) });
}

function endpoint(name: string, path: string, selector: readonly [string, bigint] | null,
  request: CommonRequest): Endpoint {
  const query = new URLSearchParams();
  if (selector !== null) query.set(selector[0], String(selector[1]));
  query.set("limit", String(request.limit));
  query.set("maximum_examined", String(request.maximumExamined));
  query.set("maximum_output_bytes", String(request.maximumOutputBytes));
  query.set("deadline_ms", String(request.deadlineMs));
  if (request.continuation !== null) query.set("continuation", request.continuation);
  return Object.freeze({
    name, method: "GET", pathAndQuery: `${path}?${query}`, body: "forbidden",
    requiresIdempotency: false, requiresApproval: false, response: "json",
    maxResponseBytes: request.maximumOutputBytes,
  });
}

function validateDerivedRequest(request: SemanticDerivedPageRequest): DerivedRequest {
  const value = common(request, "snapshotSeq");
  const selector = own(request, "snapshotSeq");
  const snapshotSeq = selector === undefined ? null : unsignedSelector(selector, false);
  return { ...value, snapshotSeq };
}

function validateProjectionRequest(request: ProjectionRowsPageRequest): ProjectionRequest {
  const value = common(request, "generation");
  const selector = own(request, "generation");
  const generation = selector === undefined ? null : unsignedSelector(selector, true);
  return { ...value, generation };
}

function common(request: SemanticDerivedPageRequest | ProjectionRowsPageRequest,
  selector: "snapshotSeq" | "generation"): CommonRequest {
  if (!record(request)) throw invalidRequest();
  const prototype: unknown = Object.getPrototypeOf(request) as unknown;
  const descriptors = Object.getOwnPropertyDescriptors(request);
  const allowed = [selector, "continuation", "limit", "maximumExamined", "maximumOutputBytes", "deadlineMs"];
  if ((prototype !== Object.prototype && prototype !== null) ||
      Reflect.ownKeys(request).some((key) => typeof key !== "string") ||
      Object.entries(descriptors).some(([key, descriptor]) =>
        !allowed.includes(key) || !Object.hasOwn(descriptor, "value") || descriptor.enumerable !== true)) {
    throw invalidRequest();
  }
  const continuation = own(request, "continuation") ?? null;
  const limit = own(request, "limit") ?? 16;
  const maximumExamined = own(request, "maximumExamined") ?? 4096;
  const maximumOutputBytes = own(request, "maximumOutputBytes") ?? 4 * 1024 * 1024;
  const deadlineMs = own(request, "deadlineMs") ?? 1000;
  if ((continuation !== null && (typeof continuation !== "string" || !validContinuation(continuation))) ||
      !boundedInteger(limit, 1, MAX_SEMANTIC_PAGE_ROWS) ||
      !boundedInteger(maximumExamined, 1, MAX_SEMANTIC_PAGE_EXAMINED) ||
      !boundedInteger(maximumOutputBytes, 2048, MAX_SEMANTIC_PAGE_OUTPUT_BYTES) ||
      !boundedInteger(deadlineMs, 1, 30000)) throw invalidRequest();
  return { continuation, limit, maximumExamined, maximumOutputBytes, deadlineMs };
}

function selectorName(request: SemanticDerivedPageRequest | ProjectionRowsPageRequest): "snapshotSeq" | "generation" {
  return Object.hasOwn(request, "generation") ? "generation" : "snapshotSeq";
}

function own(request: object, name: string): unknown {
  const descriptor = Object.getOwnPropertyDescriptor(request, name);
  return descriptor === undefined ? undefined : descriptor.value as unknown;
}

function unsignedSelector(value: unknown, positive: boolean): bigint {
  if (typeof value !== "bigint" || value < (positive ? 1n : 0n) || value > U64_MAX) throw invalidRequest();
  return value;
}

function resource(value: string): string {
  if (typeof value !== "string" || /[\uD800-\uDFFF]/u.test(value) ||
      encoder.encode(value).byteLength < 1 || encoder.encode(value).byteLength > 1024) {
    throw invalidRequest();
  }
  return encodePathSegment(value, 1024);
}

function closed(value: unknown, projection: boolean): Readonly<Record<string, unknown>> {
  const keys = projection
    ? ["rows", "snapshot_seq", "generation", "examined", "continuation"]
    : ["rows", "snapshot_seq", "examined", "continuation"];
  if (!record(value) || Object.keys(value).length !== keys.length || !keys.every((key) => Object.hasOwn(value, key))) {
    return invalidProtocol();
  }
  return value;
}

function parseCommon(envelope: Readonly<Record<string, unknown>>, request: CommonRequest): {
  readonly rows: Array<Readonly<Record<string, unknown>>>;
  readonly snapshotSeq: bigint;
  readonly examined: number;
  readonly continuation: string | null;
} {
  if (!Array.isArray(envelope.rows)) return invalidProtocol();
  const snapshotSeq = uint(envelope.snapshot_seq);
  const examinedValue = uint(envelope.examined);
  if (examinedValue > BigInt(request.maximumExamined)) return invalidProtocol();
  const examined = Number(examinedValue);
  const continuation = envelope.continuation;
  if (continuation !== null && (typeof continuation !== "string" || !validContinuation(continuation))) {
    return invalidProtocol();
  }
  if (envelope.rows.length > request.limit || envelope.rows.length > examined ||
      (continuation !== null && examined === 0)) return invalidProtocol();
  const rows: Array<Readonly<Record<string, unknown>>> = [];
  for (const row of envelope.rows) {
    if (!record(row)) return invalidProtocol();
    rows.push(row);
  }
  return { rows, snapshotSeq, examined, continuation };
}

function derivedRow(row: Readonly<Record<string, unknown>>, documentId: string, snapshot: bigint): void {
  string(row.tenant_id);
  string(row.ontology_id);
  if (string(row.semantic_document_id) !== documentId || !record(row.statement)) invalidProtocol();
  positiveUint(row.semantic_document_version);
  positiveUint(row.ontology_generation);
  visibility(row, snapshot);
}

function projectionRow(row: Readonly<Record<string, unknown>>, projectionSetId: string,
  generation: bigint, snapshot: bigint): void {
  string(row.tenant_id);
  string(row.semantic_document_id);
  if (string(row.projection_set_id) !== projectionSetId ||
      positiveUint(row.projection_generation) !== generation || !record(row.row)) invalidProtocol();
  positiveUint(row.semantic_document_version);
  visibility(row, snapshot);
}

function visibility(row: Readonly<Record<string, unknown>>, snapshot: bigint): void {
  const from = positiveUint(row.system_from);
  const to = row.system_to === null ? null : uint(row.system_to);
  if (!Object.hasOwn(row, "system_to") || from > snapshot || (to !== null && to <= snapshot)) invalidProtocol();
}

function string(value: unknown): string {
  if (typeof value !== "string" || encoder.encode(value).byteLength < 1 || encoder.encode(value).byteLength > 1024) {
    return invalidProtocol();
  }
  return value;
}

function uint(value: unknown): bigint {
  if (typeof value !== "bigint" || value < 0n || value > U64_MAX) return invalidProtocol();
  return value;
}

function positiveUint(value: unknown): bigint {
  const number = uint(value);
  if (number === 0n) return invalidProtocol();
  return number;
}

function validContinuation(value: string): boolean {
  const bytes = encoder.encode(value);
  return bytes.byteLength >= 1 && bytes.byteLength <= MAX_SEMANTIC_PAGE_CONTINUATION_BYTES &&
    /^[A-Za-z0-9_-]+$/u.test(value);
}

function boundedInteger(value: unknown, minimum: number, maximum: number): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= minimum && value <= maximum;
}

function record(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function invalidRequest(): InvalidRequestError {
  return new InvalidRequestError("semantic page request exceeds its cursor, row, work, byte or deadline bound");
}

function invalidProtocol(): never {
  throw new ProtocolError("semantic page violates its response contract");
}
