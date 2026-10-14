/** Fixed single commands and complete parameter persistence, never automatic recovery. */
import type { Endpoint } from "./endpoints.js";
import type { RequestOptions } from "./core.js";
import { InvalidRequestError } from "./errors.js";
import { encodeExactJson, parseExactJson } from "./exact-json.js";
import { closed, uint } from "./retention.js";
import { inspectionOptions, resourceLimits, RESOURCE_LIMITS, snapshot, type InspectionWireLimits } from "./retention-contract.js";
import { validateWriteKey } from "./retention-write.js";
import type { RetentionDiscardFailedRequest, RetentionReclaimRequest, RetentionTerminalKind } from "./retention-reclamation-models.js";

const encoder = new TextEncoder();
const invalid = (): never => { throw new InvalidRequestError("invalid retention terminal request"); };
export function exactText(value: unknown, maximum: number): Uint8Array {
  if (typeof value !== "string" || value.length === 0 || value.length > maximum) return invalid();
  const bytes = encoder.encode(value);
  if (bytes.byteLength > maximum || new TextDecoder("utf-8", {ignoreBOM:true}).decode(bytes) !== value) return invalid();
  return bytes;
}
export function positive(value: unknown, fallback?: bigint): bigint {
  if (value === undefined) value = fallback;
  if (typeof value !== "bigint" || value < 1n || value > 18446744073709551615n) return invalid();
  return value;
}
export function limits(value: unknown): InspectionWireLimits {
  return Object.freeze(resourceLimits(snapshot(value === undefined ? {} : value,
    ["deadlineMs", ...RESOURCE_LIMITS.map(([name]) => name)])));
}
export function reclamationEndpoint(path: string, cap: number, keyed: boolean): Endpoint {
  return Object.freeze({name:`retention_${path}`,method:"POST",pathAndQuery:`/v1/retention/${path}`,
    body:"required",requiresIdempotency:keyed,requiresApproval:false,response:"json",maxResponseBytes:cap});
}
function generationSet(value: unknown): readonly bigint[] {
  if (!Array.isArray(value) || Object.getPrototypeOf(value) !== Array.prototype) return invalid();
  // Read descriptors, not array getters; reject holes, extra properties and symbols.
  const descriptor = Object.getOwnPropertyDescriptor(value, "length");
  const length: unknown = descriptor?.value;
  if (typeof length !== "number" || length < 1 || length > 256 || Reflect.ownKeys(value).length !== length + 1) return invalid();
  const result: bigint[] = [];
  let previous = 0n;
  for (let i = 0; i < length; i++) {
    const field = Object.getOwnPropertyDescriptor(value, String(i));
    if (field === undefined || !("value" in field)) return invalid();
    const generation = positive(field.value as unknown);
    if (generation <= previous) return invalid();
    result.push(generation); previous = generation;
  }
  return Object.freeze(result);
}
export interface TerminalCommand {
  readonly endpoint: Endpoint;
  readonly body: Uint8Array;
  readonly operation: RetentionTerminalKind;
  readonly generations: readonly bigint[];
}
export function terminalCommand(request: RetentionReclaimRequest | RetentionDiscardFailedRequest, reclaim: boolean): TerminalCommand {
  const fields = snapshot(request, ["generations", "expectedCatalogRevision", "limits", ...(reclaim ? ["minimumRetiredCommits"] : [])]);
  const generations = generationSet(fields.generations);
  const wire = {generations,expected_catalog_revision:positive(fields.expectedCatalogRevision),limits:limits(fields.limits),
    ...(reclaim ? {minimum_retired_commits:positive(fields.minimumRetiredCommits,1n)} : {})};
  return Object.freeze({endpoint:reclamationEndpoint(reclaim ? "reclaim" : "discard-failed",8192,true),
    body:encoder.encode(encodeExactJson(wire)),operation:reclaim ? "reclaim_retired" : "discard_failed",generations});
}
export function terminalOptions(value: unknown): RequestOptions {
  const fields = snapshot(value, ["idempotencyKey", "timeoutMs", "signal"]);
  validateWriteKey(fields.idempotencyKey);
  return {...inspectionOptions({...(fields.timeoutMs === undefined ? {} : {timeoutMs:fields.timeoutMs}),
    ...(fields.signal === undefined ? {} : {signal:fields.signal})}),idempotencyKey:fields.idempotencyKey as string};
}
export function encodeRetentionReclaimRequest(request: RetentionReclaimRequest): string {
  return new TextDecoder().decode(terminalCommand(request,true).body);
}
export function encodeRetentionDiscardFailedRequest(request: RetentionDiscardFailedRequest): string {
  return new TextDecoder().decode(terminalCommand(request,false).body);
}
function decodeRequest(text: string, reclaim: boolean): RetentionReclaimRequest | RetentionDiscardFailedRequest {
  try {
    const wire = closed(parseExactJson(exactText(text,8192)), ["generations","expected_catalog_revision","limits",...(reclaim ? ["minimum_retired_commits"] : [])]);
    const rawLimits = closed(wire.limits, ["deadline_ms",...RESOURCE_LIMITS.map(([,field]) => field)]);
    const deadline = uint(rawLimits.deadline_ms);
    if (deadline < 1n || deadline > 604800000n) return invalid();
    const result = Object.freeze({generations:generationSet(wire.generations),expectedCatalogRevision:positive(wire.expected_catalog_revision),
      limits:Object.freeze({deadlineMs:Number(deadline),...Object.fromEntries(RESOURCE_LIMITS.map(([name,field]) => [name,positive(rawLimits[field])]))}),
      ...(reclaim ? {minimumRetiredCommits:positive(wire.minimum_retired_commits)} : {})});
    terminalCommand(result,reclaim);
    return result;
  } catch (error) {
    if (error instanceof InvalidRequestError) throw error;
    return invalid();
  }
}
export function decodeRetentionReclaimRequest(text: string): RetentionReclaimRequest {
  return decodeRequest(text,true);
}
export function decodeRetentionDiscardFailedRequest(text: string): RetentionDiscardFailedRequest {
  return decodeRequest(text,false);
}
