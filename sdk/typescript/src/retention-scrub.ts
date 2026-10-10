import type { Endpoint } from "./endpoints.js";
import { InvalidRequestError, ProtocolError } from "./errors.js";
import { encodeExactJson, parseExactJson } from "./exact-json.js";
import { boolean, closed, generationId, uint } from "./retention.js";
import { resourceLimits, RESOURCE_LIMITS, snapshot, type InspectionWireLimits } from "./retention-contract.js";
import type { RetentionScrubRequest, RetentionScrubResponse } from "./retention-scrub-models.js";
import type { RequestOptions } from "./core.js";

const UINTS = [
  ["generation", "generation"], ["baseSeq", "base_seq"], ["catalogRevision", "catalog_revision"],
  ["checkedArtifacts", "checked_artifacts"], ["checkedDependencies", "checked_dependencies"],
  ["checkedPages", "checked_pages"], ["checkedBytes", "checked_bytes"],
  ["examinedCandidates", "examined_candidates"], ["logicalIoBytes", "logical_io_bytes"],
  ["deviceReadBytes", "device_read_bytes"], ["deviceWriteBytes", "device_write_bytes"],
  ["deviceMetadataOperations", "device_metadata_operations"],
] as const;
export interface ScrubCommand {
  readonly endpoint: Endpoint;
  readonly body: Uint8Array;
  readonly generation: bigint;
  readonly limits: InspectionWireLimits;
}
export function scrubCommand(generation: bigint | string | number, request: RetentionScrubRequest): ScrubCommand {
  const id = generationId(generation);
  const fields = snapshot(request, ["limits"]);
  const limits = Object.freeze(resourceLimits(snapshot(fields.limits === undefined ? {} : fields.limits,
    ["deadlineMs", ...RESOURCE_LIMITS.map(([name]) => name)])));
  const endpoint: Endpoint = Object.freeze({ name:"retention_scrub", method:"POST",
    pathAndQuery:`/v1/retention/generations/${id}/scrub`, body:"required", requiresIdempotency:false,
    response:"json", maxResponseBytes:4096 });
  return { endpoint, body:new TextEncoder().encode(encodeExactJson({limits})), generation:id, limits };
}
export function scrubOptions(options: unknown): RequestOptions {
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
export function parseScrub(body: Uint8Array, command: ScrubCommand): RetentionScrubResponse {
  if (body.byteLength > 2048) throw new ProtocolError("retention scrub proof byte limit");
  const item = closed(parseExactJson(body), ["state", "scope", "full_artifact", ...UINTS.map(([, name]) => name)]);
  const values = Object.fromEntries(UINTS.map(([name, field]) => [name, uint(item[field])])) as
    { [K in typeof UINTS[number][0]]: bigint };
  if (values.generation !== command.generation || !["ready", "active", "retired"].includes(item.state as string) ||
      item.scope !== "base_artifact" || !boolean(item.full_artifact) || values.checkedArtifacts === 0n || values.deviceWriteBytes !== 0n ||
      values.examinedCandidates > command.limits.maximum_candidates || values.logicalIoBytes > command.limits.maximum_logical_io_bytes ||
      values.deviceReadBytes > command.limits.maximum_device_io_bytes || values.deviceMetadataOperations > command.limits.maximum_metadata_operations) {
    throw new ProtocolError("incomplete or over-budget retention base proof");
  }
  return Object.freeze({ ...values, state:item.state as RetentionScrubResponse["state"], scope:"base_artifact", fullArtifact:true });
}
