import type { Endpoint } from "./endpoints.js";
import { InvalidRequestError, ProtocolError } from "./errors.js";

export const MAX_SCHEMA_PAGE_ROWS = 64;
export const MAX_SCHEMA_PAGE_CONTINUATION_BYTES = 4096;
export const MAX_SCHEMA_PAGE_OUTPUT_BYTES = 16 * 1024 * 1024;

const U64_MAX = 18446744073709551615n;
const encoder = new TextEncoder();

export type SchemaCatalogKind = "context" | "shape_set" | "ontology" | "projection_set";

export interface SchemaPageRequest {
  readonly continuation?: string;
  readonly limit?: number;
  readonly maximumOutputBytes?: number;
  readonly deadlineMs?: number;
}

export interface SchemaCatalogPage {
  readonly rows: ReadonlyArray<Readonly<Record<string, unknown>>>;
  readonly revision: bigint;
  readonly examined: number;
  readonly continuation: string | null;
}

interface ValidatedRequest {
  readonly continuation: string | null;
  readonly limit: number;
  readonly maximumOutputBytes: number;
  readonly deadlineMs: number;
}

interface KindContract {
  readonly path: string;
  readonly identity: string;
  readonly generation: boolean;
}

const kinds: Readonly<Record<SchemaCatalogKind, KindContract>> = Object.freeze({
  context: Object.freeze({ path: "/v1/schema/contexts/pages", identity: "content_hash", generation: false }),
  shape_set: Object.freeze({ path: "/v1/schema/shapes/pages", identity: "shape_set_id", generation: true }),
  ontology: Object.freeze({ path: "/v1/schema/ontologies/pages", identity: "ontology_id", generation: true }),
  projection_set: Object.freeze({ path: "/v1/schema/projections/pages", identity: "projection_set_id", generation: true }),
});

export function schemaPageEndpoint(kind: SchemaCatalogKind, request: SchemaPageRequest = {}): Endpoint {
  const contract = kindContract(kind);
  const value = validateSchemaPageRequest(request);
  const query = new URLSearchParams({
    limit: String(value.limit),
    maximum_output_bytes: String(value.maximumOutputBytes),
    deadline_ms: String(value.deadlineMs),
  });
  if (value.continuation !== null) query.set("continuation", value.continuation);
  return Object.freeze({
    name: `${kind}_page`,
    method: "GET",
    pathAndQuery: `${contract.path}?${query}`,
    body: "forbidden",
    requiresIdempotency: false,
    requiresApproval: false,
    response: "json",
    maxResponseBytes: value.maximumOutputBytes,
  });
}

export function snapshotSchemaPageRequest(request: SchemaPageRequest = {}): SchemaPageRequest {
  const value = validateSchemaPageRequest(request);
  return Object.freeze({
    ...(value.continuation === null ? {} : { continuation: value.continuation }),
    limit: value.limit,
    maximumOutputBytes: value.maximumOutputBytes,
    deadlineMs: value.deadlineMs,
  });
}

export function schemaPageDecodeOptions(request: SchemaPageRequest = {}): {
  readonly maxBytes: number;
  readonly maxNodes: number;
  readonly maxDepth: number;
} {
  const value = validateSchemaPageRequest(request);
  return Object.freeze({
    maxBytes: value.maximumOutputBytes,
    maxNodes: value.maximumOutputBytes,
    maxDepth: 128,
  });
}

export function parseSchemaCatalogPage(
  value: unknown,
  kind: SchemaCatalogKind,
  request: SchemaPageRequest = {},
): SchemaCatalogPage {
  const contract = kindContract(kind);
  const requested = validateSchemaPageRequest(request);
  const envelope = closedEnvelope(value);
  const revision = uint(envelope.revision);
  const examinedValue = uint(envelope.examined);
  if (examinedValue > BigInt(requested.limit) || !Array.isArray(envelope.rows)) return invalidProtocol();
  const examined = Number(examinedValue);
  const continuation = envelope.continuation;
  if (continuation !== null && (typeof continuation !== "string" || !validContinuation(continuation))) {
    return invalidProtocol();
  }
  if (envelope.rows.length > requested.limit || examined < envelope.rows.length ||
      examined > envelope.rows.length + 1 ||
      (envelope.rows.length === 0 && (examined !== 0 || continuation !== null)) ||
      (continuation !== null && revision === 0n)) return invalidProtocol();
  const rows: Array<Readonly<Record<string, unknown>>> = [];
  let previous: { readonly identity: string; readonly generation: bigint } | null = null;
  for (const raw of envelope.rows) {
    if (!record(raw)) return invalidProtocol();
    const identity = raw[contract.identity];
    if (typeof identity !== "string" || encoder.encode(identity).byteLength < 1 ||
        encoder.encode(identity).byteLength > 1024) return invalidProtocol();
    const generation = contract.generation ? positiveUint(raw.generation) : 0n;
    if (previous !== null) {
      const order = compareUtf8(previous.identity, identity);
      if (order > 0 || (order === 0 && previous.generation >= generation)) return invalidProtocol();
    }
    previous = { identity, generation };
    rows.push(raw);
  }
  return Object.freeze({ rows: Object.freeze(rows), revision, examined, continuation });
}

function validateSchemaPageRequest(request: SchemaPageRequest): ValidatedRequest {
  if (!record(request)) throw new InvalidRequestError("invalid schema page request fields");
  const prototype: unknown = Object.getPrototypeOf(request) as unknown;
  const descriptors = Object.getOwnPropertyDescriptors(request);
  if ((prototype !== Object.prototype && prototype !== null) ||
      Reflect.ownKeys(request).some((key) => typeof key !== "string") ||
      Object.entries(descriptors).some(([key, descriptor]) =>
        !["continuation", "limit", "maximumOutputBytes", "deadlineMs"].includes(key) ||
        !Object.hasOwn(descriptor, "value") || descriptor.enumerable !== true)) {
    throw new InvalidRequestError("invalid schema page request fields");
  }
  const continuation = ownValue(descriptors, "continuation") ?? null;
  const limit = ownValue(descriptors, "limit") ?? 16;
  const maximumOutputBytes = ownValue(descriptors, "maximumOutputBytes") ?? 4 * 1024 * 1024;
  const deadlineMs = ownValue(descriptors, "deadlineMs") ?? 1000;
  if ((continuation !== null && (typeof continuation !== "string" || !validContinuation(continuation))) ||
      !boundedInteger(limit, 1, MAX_SCHEMA_PAGE_ROWS) ||
      !boundedInteger(maximumOutputBytes, 2048, MAX_SCHEMA_PAGE_OUTPUT_BYTES) ||
      !boundedInteger(deadlineMs, 1, 30000)) {
    throw new InvalidRequestError("schema page request exceeds its cursor, row, byte or deadline bound");
  }
  return { continuation, limit, maximumOutputBytes, deadlineMs };
}

function ownValue(descriptors: PropertyDescriptorMap, name: string): unknown {
  const descriptor = descriptors[name];
  return descriptor === undefined ? undefined : descriptor.value as unknown;
}

function kindContract(kind: SchemaCatalogKind): KindContract {
  if (typeof kind !== "string" || !Object.hasOwn(kinds, kind)) {
    throw new InvalidRequestError("unknown schema catalog kind");
  }
  return kinds[kind];
}

function closedEnvelope(value: unknown): Readonly<Record<string, unknown>> {
  if (!record(value) || Object.keys(value).length !== 4 ||
      !["rows", "revision", "examined", "continuation"].every((key) => Object.hasOwn(value, key))) {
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
  return bytes.byteLength >= 1 && bytes.byteLength <= MAX_SCHEMA_PAGE_CONTINUATION_BYTES &&
    /^[A-Za-z0-9_-]+$/u.test(value);
}

function boundedInteger(value: unknown, minimum: number, maximum: number): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= minimum && value <= maximum;
}

function record(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function compareUtf8(left: string, right: string): number {
  const first = encoder.encode(left);
  const second = encoder.encode(right);
  const length = Math.min(first.byteLength, second.byteLength);
  for (let index = 0; index < length; index += 1) {
    const difference = (first[index] ?? 0) - (second[index] ?? 0);
    if (difference !== 0) return difference;
  }
  return first.byteLength - second.byteLength;
}

function invalidProtocol(): never {
  throw new ProtocolError("schema page violates its response contract");
}
