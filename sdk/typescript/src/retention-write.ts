import type { Endpoint } from "./endpoints.js";
import { InvalidRequestError, ProtocolError } from "./errors.js";
import { encodeExactJson, parseExactJson } from "./exact-json.js";
import { boolean, bound, closed, generationId, uint } from "./retention.js";
import type { RetentionBuildRequest, RetentionFailRequest, RetentionRegisterRequest, RetentionWriteResponse } from "./retention-write-models.js";

const encoder = new TextEncoder();
const invalid = (): never => { throw new InvalidRequestError("invalid retention management request"); };
const LIMITS = [
  ["maximumWorkspaceBytes", "maximum_workspace_bytes", 64n * 1024n**3n],
  ["maximumExternalScratchBytes", "maximum_external_scratch_bytes", 64n * 1024n**3n],
  ["maximumCombinedDeviceBytes", "maximum_combined_device_bytes", 128n * 1024n**3n],
  ["maximumOperationMemoryBytes", "maximum_operation_memory_bytes", 512n * 1024n**2n],
  ["maximumCandidates", "maximum_candidates", 10_000_000n],
  ["maximumLogicalIoBytes", "maximum_logical_io_bytes", 128n * 1024n**3n],
  ["maximumDeviceIoBytes", "maximum_device_io_bytes", 256n * 1024n**3n],
  ["maximumMetadataOperations", "maximum_metadata_operations", 1_000_000n],
] as const;

export function snapshot(value: unknown, fields: readonly string[]): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return invalid();
  const prototype: unknown = Object.getPrototypeOf(value);
  if (prototype !== null && prototype !== Object.prototype) return invalid();
  const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== "string" || !fields.includes(key)) return invalid();
    const descriptor = Object.getOwnPropertyDescriptor(value, key);
    if (descriptor === undefined || !("value" in descriptor)) return invalid();
    result[key] = descriptor.value as unknown;
  }
  return result;
}
export function endpoint(operation: string, generation?: bigint): Endpoint {
  const path = "/v1/retention/generations" + (generation === undefined ? "" : `/${generation}/${operation}`);
  return Object.freeze({ name:`retention_${operation}`, method:"POST", pathAndQuery:path,
    body:"required", requiresIdempotency:true, response:"json", maxResponseBytes:4096 });
}
export function deadline(value: unknown, fallback: number, maximum: number): bigint {
  if (value === undefined) value = fallback;
  if (typeof value !== "number") return invalid();
  return BigInt(bound(value, 1, maximum));
}
function rawObject(raw: unknown): string {
  if (typeof raw !== "string" || raw.length === 0 || raw.length > 65536) return invalid();
  const bytes = encoder.encode(raw);
  if (bytes.byteLength > 65536 || new TextDecoder("utf-8", { fatal:true, ignoreBOM:true }).decode(bytes) !== raw) return invalid();
  let depth = 0, quoted = false, escaped = false;
  for (const char of raw) {
    if (quoted) {
      if (escaped) escaped = false;
      else if (char === "\\") escaped = true;
      else if (char === '"') quoted = false;
    } else if (char === '"') quoted = true;
    else if (char === "{" || char === "[") { if (++depth > 128) return invalid(); }
    else if (char === "}" || char === "]") depth -= 1;
  }
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return invalid();
  } catch { return invalid(); }
  return raw;
}
export function validateWriteKey(key: unknown): void {
  if (typeof key !== "string" || key.trim() !== key || !/^[\x20-\x7e]{1,512}$/u.test(key)) return invalid();
}
export function registerCommand(request: RetentionRegisterRequest): readonly [Endpoint, Uint8Array] {
  const fields = snapshot(request, ["provider", "optionsJson", "deadlineMs"]);
  const provider = fields.provider;
  if (typeof provider !== "string" || !/^[A-Za-z0-9_.-]{1,128}$/u.test(provider)) return invalid();
  const raw = rawObject(fields.optionsJson);
  const body = encoder.encode(`{"provider":${JSON.stringify(provider)},"options":${raw},"deadline_ms":${deadline(fields.deadlineMs,1000,30000)}}`);
  if (body.byteLength > 66048) return invalid();
  return [endpoint("register"), body];
}
export function buildCommand(generation: bigint | string | number, request: RetentionBuildRequest): readonly [Endpoint, Uint8Array] {
  const id = generationId(generation);
  const fields = snapshot(request, ["deadlineMs", ...LIMITS.map(([name]) => name)]);
  const wire: Record<string, bigint> = { deadline_ms:deadline(fields.deadlineMs,3600000,604800000) };
  for (const [name, field, fallback] of LIMITS) {
    const value = fields[name] === undefined ? fallback : fields[name];
    if (typeof value !== "bigint" || value < (name === "maximumExternalScratchBytes" ? 0n : 1n) || value > 18446744073709551615n) return invalid();
    wire[field] = value;
  }
  return [endpoint("build",id), encoder.encode(encodeExactJson(wire))];
}
export function failCommand(generation: bigint | string | number, request: RetentionFailRequest): readonly [Endpoint, Uint8Array] {
  const id = generationId(generation);
  const fields = snapshot(request, ["failureCode", "deadlineMs"]);
  const code = fields.failureCode;
  if (typeof code !== "string" || !/^[A-Z][A-Z0-9_]{0,63}$/u.test(code)) return invalid();
  return [endpoint("fail",id), encoder.encode(encodeExactJson({failure_code:code,deadline_ms:deadline(fields.deadlineMs,1000,30000)}))];
}
export function parseReceipt(body: Uint8Array, state: RetentionWriteResponse["state"], generation?: bigint): RetentionWriteResponse {
  if (body.byteLength > 2048) throw new ProtocolError("retention receipt byte limit");
  const item = closed(parseExactJson(body), ["generation", "state", "commit_seq", "trace_id", "idempotent_replay"]);
  const id = uint(item.generation), commit = uint(item.commit_seq), trace = item.trace_id;
  if (id === 0n || commit === 0n || item.state !== state || (generation !== undefined && generation !== id) ||
      typeof trace !== "string" || trace.length === 0 || encoder.encode(trace).byteLength > 128 || trace.trim() !== trace ||
      /[\u0000-\u001f\u007f]/u.test(trace) || new TextDecoder("utf-8",{ignoreBOM:true}).decode(encoder.encode(trace)) !== trace) {
    throw new ProtocolError("invalid original retention receipt");
  }
  return Object.freeze({generation:id,state,commitSeq:commit,traceId:trace,idempotentReplay:boolean(item.idempotent_replay)});
}
