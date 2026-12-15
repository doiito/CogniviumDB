import type { Endpoint } from "./endpoints.js";
import { encodePathSegment } from "./endpoints.js";
import { InvalidRequestError, ProtocolError } from "./errors.js";
import { encodeExactJson, parseExactJson } from "./exact-json.js";
import type { JsonObject } from "./models.js";
import { boolean, closed, generationId, nullable, uint } from "./retention.js";
import { snapshot, validTrace } from "./retention-contract.js";

const encoder = new TextEncoder();
const U64_MAX = 18446744073709551615n;
const STATES = ["building", "ready", "active", "retired", "reclaimed", "failed"] as const;

export type IndexLifecycleState = typeof STATES[number];

export interface IndexBuildRequest {
  readonly indexId: string;
  readonly provider: string;
  readonly config?: JsonObject;
}

export interface IndexActivationRequest {
  readonly generation: bigint | string | number;
  readonly expectedActiveGeneration?: bigint | string | number | null;
}

export interface IndexRollbackRequest {
  readonly targetGeneration: bigint | string | number;
  readonly expectedActiveGeneration: bigint | string | number;
}

export interface IndexReclaimRequest {
  readonly retainRetiredGenerations?: bigint;
  readonly minimumRetiredCommits?: bigint;
  readonly maxReclaims?: bigint;
  readonly quarantineGraceSeconds?: bigint;
}

export interface IndexWriteResponse {
  readonly id: string;
  readonly version: bigint;
  readonly commitSeq: bigint;
  readonly traceId: string;
  readonly idempotentReplay: boolean;
}

export interface IndexGenerationMetadata {
  readonly indexId: string;
  readonly provider: string;
  readonly generation: bigint;
  readonly state: IndexLifecycleState;
  readonly targetSeq: bigint;
  readonly baseSeq: bigint;
  readonly deltaSeq: bigint;
  readonly artifactBytes: bigint | null;
  readonly activatedAt: bigint | null;
  readonly retiredAt: bigint | null;
  readonly reclaimedAt: bigint | null;
}

export interface IndexReclaimResponse {
  readonly transaction: IndexWriteResponse;
  readonly reclaimedGenerations: readonly bigint[];
  readonly leasedGenerations: readonly bigint[];
  readonly retainedByPolicy: bigint;
  readonly physicalPending: bigint;
  readonly quarantinedBytes: bigint;
  readonly quarantinePurged: bigint;
  readonly purgedBytes: bigint;
}

export function buildIndexEndpoint(): Endpoint {
  return endpoint("build_index_generation", "/v1/indexes/generations", "POST", true, "required");
}

export function activeIndexEndpoint(indexId: string): Endpoint {
  return indexEndpoint(indexId, "active-generation", "GET", false, "forbidden");
}

export function exactIndexEndpoint(indexId: string, generation: bigint | string | number): Endpoint {
  return indexEndpoint(indexId, `generations/${generationId(generation)}`, "GET", false, "forbidden");
}

export function buildIndexBody(request: IndexBuildRequest): JsonObject {
  const fields = snapshot(request, ["indexId", "provider", "config"]);
  const indexId = boundedIdentifier(fields.indexId, "index ID");
  const provider = boundedIdentifier(fields.provider, "index provider");
  const config = fields.config ?? {};
  if (!plainObject(config)) throw new InvalidRequestError("index config must be a JSON object");
  return Object.freeze({ index_id: indexId, provider, config: config as JsonObject });
}

export function activationCommand(indexId: string, request: IndexActivationRequest): readonly [Endpoint, Uint8Array] {
  const fields = snapshot(request, ["generation", "expectedActiveGeneration"]);
  const expected = fields.expectedActiveGeneration;
  return [
    indexEndpoint(indexId, "activate", "POST", true, "required"),
    exactBody({
      generation: generationId(fields.generation as bigint | string | number),
      expected_active_generation: expected === undefined || expected === null
        ? null : generationId(expected as bigint | string | number),
    }),
  ];
}

export function rollbackCommand(indexId: string, request: IndexRollbackRequest): readonly [Endpoint, Uint8Array] {
  const fields = snapshot(request, ["targetGeneration", "expectedActiveGeneration"]);
  const target = generationId(fields.targetGeneration as bigint | string | number);
  const expected = generationId(fields.expectedActiveGeneration as bigint | string | number);
  if (target === expected) throw new InvalidRequestError("index rollback target must differ from active generation");
  return [indexEndpoint(indexId, "rollback", "POST", true, "required"), exactBody({
    target_generation: target, expected_active_generation: expected,
  })];
}

export function reclaimCommand(indexId: string, request: IndexReclaimRequest): readonly [Endpoint, Uint8Array] {
  const fields = snapshot(request, ["retainRetiredGenerations", "minimumRetiredCommits", "maxReclaims", "quarantineGraceSeconds"]);
  const wire: Record<string, bigint> = Object.create(null) as Record<string, bigint>;
  for (const [name, field] of [
    ["retainRetiredGenerations", "retain_retired_generations"],
    ["minimumRetiredCommits", "minimum_retired_commits"],
    ["maxReclaims", "max_reclaims"],
    ["quarantineGraceSeconds", "quarantine_grace_seconds"],
  ] as const) {
    const value = fields[name];
    if (value === undefined) continue;
    if (typeof value !== "bigint" || value < 0n || value > U64_MAX) {
      throw new InvalidRequestError("index reclaim value must be an unsigned 64-bit integer");
    }
    wire[field] = value;
  }
  return [indexEndpoint(indexId, "reclaim", "POST", true, "required"), exactBody(wire)];
}

export function parseIndexWrite(body: Uint8Array): IndexWriteResponse {
  const item = closed(parseExactJson(body), ["id", "version", "commit_seq", "trace_id", "idempotent_replay"]);
  const id = text(item.id), version = uint(item.version), commitSeq = uint(item.commit_seq);
  if (version === 0n || commitSeq === 0n || !validTrace(item.trace_id)) return invalid();
  return Object.freeze({ id, version, commitSeq, traceId: item.trace_id, idempotentReplay: boolean(item.idempotent_replay) });
}

export function parseIndexMetadata(body: Uint8Array): IndexGenerationMetadata {
  const item = closed(parseExactJson(body), ["index_id", "provider", "generation", "state", "target_seq", "base_seq", "delta_seq", "artifact_bytes", "activated_at", "retired_at", "reclaimed_at"]);
  const state = item.state;
  if (typeof state !== "string" || !STATES.includes(state as IndexLifecycleState)) return invalid();
  const generation = uint(item.generation);
  if (generation === 0n) return invalid();
  return Object.freeze({
    indexId: text(item.index_id), provider: text(item.provider), generation,
    state: state as IndexLifecycleState, targetSeq: uint(item.target_seq), baseSeq: uint(item.base_seq),
    deltaSeq: uint(item.delta_seq), artifactBytes: nullable(item.artifact_bytes),
    activatedAt: nullable(item.activated_at), retiredAt: nullable(item.retired_at), reclaimedAt: nullable(item.reclaimed_at),
  });
}

export function parseIndexReclaim(body: Uint8Array): IndexReclaimResponse {
  const item = closed(parseExactJson(body), ["transaction", "reclaimed_generations", "leased_generations", "retained_by_policy", "physical_pending", "quarantined_bytes", "quarantine_purged", "purged_bytes"]);
  return Object.freeze({
    transaction: parseIndexWrite(encoder.encode(encodeExactJson(item.transaction))),
    reclaimedGenerations: generations(item.reclaimed_generations),
    leasedGenerations: generations(item.leased_generations),
    retainedByPolicy: uint(item.retained_by_policy), physicalPending: uint(item.physical_pending),
    quarantinedBytes: uint(item.quarantined_bytes), quarantinePurged: uint(item.quarantine_purged),
    purgedBytes: uint(item.purged_bytes),
  });
}

function endpoint(name: string, pathAndQuery: string, method: "GET" | "POST",
  requiresIdempotency: boolean, body: "required" | "forbidden"): Endpoint {
  return Object.freeze({ name, method, pathAndQuery, body, requiresIdempotency,
    requiresApproval: false, response: "json", maxResponseBytes: 64 * 1024 });
}

function indexEndpoint(indexId: string, suffix: string, method: "GET" | "POST",
  keyed: boolean, body: "required" | "forbidden"): Endpoint {
  return endpoint(`index_${suffix.replaceAll("/", "_")}`, `/v1/indexes/${encodePathSegment(indexId)}/${suffix}`, method, keyed, body);
}

function exactBody(value: unknown): Uint8Array { return encoder.encode(encodeExactJson(value)); }
function boundedIdentifier(value: unknown, label: string): string {
  if (typeof value !== "string" || value.length === 0 || encoder.encode(value).byteLength > 4096 || /[\u0000-\u001f\u007f]/u.test(value)) {
    throw new InvalidRequestError(`${label} is invalid`);
  }
  return value;
}
function plainObject(value: unknown): boolean {
  return typeof value === "object" && value !== null && !Array.isArray(value) &&
    (Object.getPrototypeOf(value) === null || Object.getPrototypeOf(value) === Object.prototype);
}
function text(value: unknown): string { return typeof value === "string" && value.length > 0 ? value : invalid(); }
function generations(value: unknown): readonly bigint[] {
  if (!Array.isArray(value)) return invalid();
  const output = value.map((entry) => { const generation = uint(entry); return generation === 0n ? invalid() : generation; });
  for (let index = 1; index < output.length; index += 1) if ((output[index - 1] ?? 0n) >= (output[index] ?? 0n)) return invalid();
  return Object.freeze(output);
}
function invalid(): never { throw new ProtocolError("invalid encrypted index response"); }
