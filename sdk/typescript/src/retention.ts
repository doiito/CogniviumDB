import type { Endpoint } from "./endpoints.js";
import { InvalidRequestError, ProtocolError } from "./errors.js";
import { encodeExactJson, parseExactJson } from "./exact-json.js";
import type { RetentionGenerationMetadata, RetentionGenerationsRequest, RetentionGenerationsResponse,
  RetentionHealthResponse, RetentionLifecycleState, RetentionReadRequest, RetentionRuntimePhase } from "./retention-models.js";

const STATES = ["building", "ready", "active", "retired", "reclaimed", "failed"] as const;
const TOKEN_FIELDS = ["version", "catalog_epoch", "revision", "after_generation", "state", "authentication"];
const encoder = new TextEncoder();
type ObjectValue = Readonly<Record<string, unknown>>;
const invalid = (): never => { throw new ProtocolError("invalid retention logical DTO"); };

export function closed(value: unknown, fields: readonly string[]): ObjectValue {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return invalid();
  const keys = Object.keys(value);
  if (keys.length !== fields.length || keys.some((key) => !fields.includes(key))) return invalid();
  return value as ObjectValue;
}
export function uint(value: unknown): bigint {
  if (typeof value !== "bigint" || value < 0n || value > 18446744073709551615n) return invalid();
  return value;
}
export function nullable(value: unknown): bigint | null { return value === null ? null : uint(value); }
export function boolean(value: unknown): boolean { return typeof value === "boolean" ? value : invalid(); }
export function state(value: unknown): RetentionLifecycleState | null {
  if (value === null) return null;
  if (typeof value !== "string" || !STATES.includes(value as RetentionLifecycleState)) return invalid();
  return value as RetentionLifecycleState;
}
export function bound(value: number, minimum: number, maximum: number): number {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new InvalidRequestError("retention integer exceeds its bound");
  }
  return value;
}
export function generationId(value: bigint | string | number): bigint {
  if (typeof value === "number") {
    if (!Number.isSafeInteger(value) || value < 1) throw new InvalidRequestError("generation must be exact");
    return BigInt(value);
  }
  if (typeof value === "string") {
    if (!/^[1-9][0-9]{0,19}$/u.test(value)) throw new InvalidRequestError("generation must be canonical");
    value = BigInt(value);
  }
  if (typeof value !== "bigint" || value < 1n || value > 18446744073709551615n) {
    throw new InvalidRequestError("generation must be nonzero u64");
  }
  return value;
}
export function token(value: unknown): ObjectValue {
  const item = closed(value, TOKEN_FIELDS);
  if (uint(item.version) !== 1n || uint(item.after_generation) === 0n) return invalid();
  uint(item.revision); state(item.state);
  for (const [name, size] of [["catalog_epoch", 16], ["authentication", 32]] as const) {
    const array = item[name];
    if (!Array.isArray(array) || array.length !== size || array.some((byte: unknown) => uint(byte) > 255n)) return invalid();
  }
  if (encoder.encode(encodeExactJson(item)).byteLength > 512) return invalid();
  return item;
}
function previous(request: RetentionGenerationsRequest): ObjectValue | null {
  if (request.continuation === undefined) return null;
  try {
    if (typeof request.continuation !== "string" || request.continuation.length > 512) return invalid();
    const bytes = encoder.encode(request.continuation);
    if (bytes.byteLength === 0 || bytes.byteLength > 512) return invalid();
    const item = token(parseExactJson(bytes));
    if (item.state !== (request.state ?? null)) return invalid();
    return item;
  } catch { throw new InvalidRequestError("invalid retention continuation shape/filter"); }
}
function endpoint(name: string, path: string, entries: ReadonlyArray<readonly [string, string]>, cap: number): Endpoint {
  const query = entries.map(([key, value]) => `${key}=${encodeURIComponent(value)}`).join("&");
  if (encoder.encode(query).byteLength > 4096) throw new InvalidRequestError("retention query byte limit");
  return Object.freeze({ name, method: "GET", pathAndQuery: `${path}?${query}`, body: "forbidden",
    requiresIdempotency: false, requiresApproval: false, response: "json", maxResponseBytes: cap });
}
function requestFields(request: object, fields: readonly string[]): void {
  if (typeof request !== "object" || request === null || Array.isArray(request) ||
      Object.keys(request).some((key) => !fields.includes(key))) throw new InvalidRequestError("invalid retention request fields");
}
export function generationsEndpoint(request: RetentionGenerationsRequest): Endpoint {
  requestFields(request, ["state", "continuation", "limit", "maximumExamined", "maximumOutputBytes", "deadlineMs"]);
  if (request.state !== undefined && !STATES.includes(request.state)) throw new InvalidRequestError("invalid retention state");
  const cap = bound(request.maximumOutputBytes === undefined ? 32768 : request.maximumOutputBytes, 2048, 131072);
  const entries: Array<[string, string]> = [
    ["limit", String(bound(request.limit === undefined ? 64 : request.limit, 1, 256))],
    ["maximum_examined", String(bound(request.maximumExamined === undefined ? 256 : request.maximumExamined, 1, 4096))],
    ["maximum_output_bytes", String(cap)], ["deadline_ms", String(bound(request.deadlineMs === undefined ? 1000 : request.deadlineMs, 1, 30000))],
  ];
  if (request.state !== undefined) entries.push(["state", request.state]);
  previous(request);
  if (request.continuation !== undefined) entries.push(["continuation", request.continuation]);
  return endpoint("retention_generations", "/v1/retention/generations", entries, cap);
}
export function readEndpoint(request: RetentionReadRequest, generation?: bigint): Endpoint {
  requestFields(request, ["deadlineMs"]);
  const path = generation === undefined ? "/v1/retention/health" : `/v1/retention/generations/${generation}`;
  return endpoint(generation === undefined ? "retention_health" : "retention_generation", path,
    [["deadline_ms", String(bound(request.deadlineMs === undefined ? 1000 : request.deadlineMs, 1, 30000))]], 2048);
}
export function parseMetadata(value: unknown, generation?: bigint): RetentionGenerationMetadata {
  const item = closed(value, ["generation", "state", "target_seq", "base_seq", "delta_seq", "artifact_bytes",
    "activated_at", "retired_at", "reclaimed_at", "has_failure"]);
  const id = uint(item.generation);
  const lifecycle = state(item.state);
  if (id === 0n || lifecycle === null || (generation !== undefined && id !== generation)) return invalid();
  return Object.freeze({ generation: id, state: lifecycle, targetSeq: uint(item.target_seq),
    baseSeq: uint(item.base_seq), deltaSeq: uint(item.delta_seq), artifactBytes: nullable(item.artifact_bytes),
    activatedAt: nullable(item.activated_at), retiredAt: nullable(item.retired_at), reclaimedAt: nullable(item.reclaimed_at),
    hasFailure: boolean(item.has_failure) });
}
export function parseHealth(value: unknown): RetentionHealthResponse {
  const item = closed(value, ["catalog_revision", "total_generations", ...STATES, "provider_config_bytes",
    "referenced_artifact_bytes", "catalog_active_generation", "runtime_phase", "runtime_generation", "runtime_durable_head", "runtime_has_error"]);
  const phase = item.runtime_phase;
  if (typeof phase !== "string" || !["unavailable", "opening", "active", "fenced"].includes(phase)) return invalid();
  return Object.freeze({ catalogRevision: uint(item.catalog_revision), totalGenerations: uint(item.total_generations),
    building: uint(item.building), ready: uint(item.ready), active: uint(item.active), retired: uint(item.retired),
    reclaimed: uint(item.reclaimed), failed: uint(item.failed), providerConfigBytes: uint(item.provider_config_bytes),
    referencedArtifactBytes: uint(item.referenced_artifact_bytes), catalogActiveGeneration: nullable(item.catalog_active_generation),
    runtimePhase: phase as RetentionRuntimePhase, runtimeGeneration: nullable(item.runtime_generation),
    runtimeDurableHead: nullable(item.runtime_durable_head), runtimeHasError: boolean(item.runtime_has_error) });
}
export function parsePage(value: unknown, request: RetentionGenerationsRequest): RetentionGenerationsResponse {
  const item = closed(value, ["rows", "revision", "examined", "continuation"]);
  const revision = uint(item.revision);
  const examined = uint(item.examined);
  if (!Array.isArray(item.rows) || item.rows.length > (request.limit ?? 64) || examined < BigInt(item.rows.length) ||
      examined > BigInt(request.maximumExamined ?? 256)) return invalid();
  const old = previous(request);
  const start = old === null ? 0n : uint(old.after_generation);
  let after = start;
  const rows = item.rows.map((row: unknown) => parseMetadata(row));
  for (const row of rows) {
    if (row.generation <= after || (request.state !== undefined && row.state !== request.state)) return invalid();
    after = row.generation;
  }
  let continuation: string | null = null;
  if (item.continuation !== null) {
    const next = token(item.continuation);
    if (examined === 0n || next.revision !== revision || next.state !== (request.state ?? null) ||
        uint(next.after_generation) < after || uint(next.after_generation) <= start) return invalid();
    if (old !== null && encodeExactJson(next.catalog_epoch) !== encodeExactJson(old.catalog_epoch)) return invalid();
    continuation = encodeExactJson(next);
  }
  if (old !== null && old.revision !== revision) return invalid();
  return Object.freeze({ rows: Object.freeze(rows), revision, examined: Number(examined), continuation });
}
