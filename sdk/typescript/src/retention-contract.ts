/** Shared closed data snapshots and exact resource budgets for retention commands. */
import { InvalidRequestError } from "./errors.js";
import { bound } from "./retention.js";
import type { RequestOptions } from "./core.js";

const invalid = (): never => { throw new InvalidRequestError("invalid retention command fields"); };
export const RESOURCE_LIMITS = [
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
export function deadline(value: unknown, fallback: number, maximum: number): bigint {
  if (value === undefined) value = fallback;
  if (typeof value !== "number") return invalid();
  return BigInt(bound(value, 1, maximum));
}
export type InspectionWireLimits = Readonly<Record<"deadline_ms" | typeof RESOURCE_LIMITS[number][1], bigint>>;
export function resourceLimits(fields: Readonly<Record<string, unknown>>): InspectionWireLimits {
  const wire: Record<string, bigint> = { deadline_ms: deadline(fields.deadlineMs, 30000, 604800000) };
  for (const [name, field, fallback] of RESOURCE_LIMITS) {
    const value = fields[name] === undefined ? fallback : fields[name];
    if (typeof value !== "bigint" || value < 1n || value > 18446744073709551615n) return invalid();
    wire[field] = value;
  }
  return wire as InspectionWireLimits;
}

export function inspectionOptions(options: unknown): RequestOptions {
  const fields = snapshot(options, ["timeoutMs", "signal"]);
  if (fields.timeoutMs !== undefined && (typeof fields.timeoutMs !== "number" || !Number.isFinite(fields.timeoutMs))) {
    throw new InvalidRequestError("invalid retention transport timeout");
  }
  if (fields.signal !== undefined && !(fields.signal instanceof AbortSignal)) {
    throw new InvalidRequestError("invalid retention cancellation signal");
  }
  return { ...(fields.timeoutMs === undefined ? {} : { timeoutMs: fields.timeoutMs }),
    ...(fields.signal === undefined ? {} : { signal: fields.signal }) };
}

export function validTrace(trace: unknown): trace is string {
  return typeof trace === "string" && trace.length > 0 && new TextEncoder().encode(trace).byteLength <= 128 &&
    trace.trim() === trace && !/[\u0000-\u001f\u007f]/u.test(trace) &&
    new TextDecoder("utf-8", {ignoreBOM:true}).decode(new TextEncoder().encode(trace)) === trace;
}
