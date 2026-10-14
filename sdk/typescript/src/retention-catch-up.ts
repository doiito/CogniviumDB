/** Snapshot before await; strict exact responses do not confer native authority. */
import type { Endpoint } from "./endpoints.js";
import type { RequestOptions } from "./core.js";
import { InvalidRequestError, ProtocolError } from "./errors.js";
import { encodeExactJson, parseExactJson } from "./exact-json.js";
import { boolean, closed, generationId, uint } from "./retention.js";
import { deadline, inspectionOptions, resourceLimits, RESOURCE_LIMITS, snapshot } from "./retention-contract.js";
import { parseReceipt, validateWriteKey } from "./retention-write.js";
import type { RetentionWriteResponse } from "./retention-write-models.js";
import type { RetentionCatchUpCancelled, RetentionCatchUpRequest, RetentionCatchUpResponse,
  RetentionCatchUpSessionRequest, RetentionCatchUpSessionResponse, RetentionCatchUpSessionSwitchRequest } from "./retention-catch-up-models.js";

const UINTS = [
  ["generation","generation"], ["baseSeq","base_seq"], ["catalogRevision","catalog_revision"],
  ["observedHead","observed_head"], ["checkedArtifacts","checked_artifacts"],
  ["checkedDependencies","checked_dependencies"], ["checkedPages","checked_pages"],
  ["checkedBytes","checked_bytes"], ["examinedCommits","examined_commits"],
  ["appliedCommits","applied_commits"], ["appliedMutations","applied_mutations"],
  ["examinedCandidates","examined_candidates"], ["logicalIoBytes","logical_io_bytes"],
  ["deviceReadBytes","device_read_bytes"], ["deviceWriteBytes","device_write_bytes"],
  ["deviceMetadataOperations","device_metadata_operations"],
] as const;
export interface CatchUpCommand<T> {
  readonly endpoint: Endpoint;
  readonly body: Uint8Array;
  readonly decode: (body: Uint8Array) => T;
}
function invalid(): never { throw new InvalidRequestError("invalid retention catch-up request"); }
function sessionId(value: unknown, response = false): string {
  if (typeof value !== "string" || !/^[0-9a-f]{32}$/u.test(value)) {
    if (response) throw new ProtocolError("invalid retention catch-up session");
    return invalid();
  }
  return value;
}
function command<T>(action: string, wire: object, decode: (body: Uint8Array) => T): CatchUpCommand<T> {
  return {endpoint:Object.freeze({name:`retention_catch_up_${action}`, method:"POST",
    pathAndQuery:"/v1/retention/catch-up"+(action === "prepare" ? "" : `/${action}`),
    body:"required", requiresIdempotency:action === "activate" || action === "rollback", requiresApproval:false,
    response:"json", maxResponseBytes:4096}),body:new TextEncoder().encode(encodeExactJson(wire)),decode};
}
function parsed(body: Uint8Array): unknown {
  if (body.byteLength > 4096) throw new ProtocolError("retention catch-up response byte limit");
  return parseExactJson(body);
}
function observation(raw: unknown): RetentionCatchUpResponse {
  const item = closed(raw,[...UINTS.map(([,name]) => name),"state","full_artifact"]);
  const values = Object.fromEntries(UINTS.map(([name,field]) => [name,uint(item[field])])) as
    { [K in typeof UINTS[number][0]]: bigint };
  const minimum = values.examinedCommits + values.appliedMutations;
  if (values.generation === 0n || !["ready","active","retired"].includes(item.state as string) ||
      !boolean(item.full_artifact) || values.checkedArtifacts === 0n || values.deviceWriteBytes !== 0n ||
      values.observedHead - values.baseSeq !== values.examinedCommits || values.appliedCommits > values.examinedCommits ||
      minimum > 18446744073709551615n || minimum > values.examinedCandidates) {
    throw new ProtocolError("invalid retention catch-up observation");
  }
  return Object.freeze({...values,state:item.state as RetentionCatchUpResponse["state"],fullArtifact:true});
}
function sessionResponse(body: Uint8Array): RetentionCatchUpSessionResponse {
  const item = closed(parsed(body),["session","observation"]);
  return Object.freeze({session:sessionId(item.session,true),observation:observation(item.observation)});
}
export function prepareCommand(request: RetentionCatchUpRequest): CatchUpCommand<RetentionCatchUpSessionResponse> {
  const fields = snapshot(request,["generation","limits"]), generation = generationId(fields.generation as bigint);
  const raw = snapshot(fields.limits === undefined ? {} : fields.limits,
    ["deadlineMs","maximumTailCommits",...RESOURCE_LIMITS.map(([name]) => name)]);
  const limits = Object.freeze({...resourceLimits(raw),maximum_tail_commits:deadline(raw.maximumTailCommits,64,64)});
  return command("prepare",{generation,limits},body => {
    const result = sessionResponse(body), value = result.observation;
    if (value.generation !== generation || value.examinedCandidates > limits.maximum_candidates ||
        value.logicalIoBytes > limits.maximum_logical_io_bytes || value.deviceReadBytes > limits.maximum_device_io_bytes ||
        value.deviceMetadataOperations > limits.maximum_metadata_operations) {
      throw new ProtocolError("invalid or over-budget retention catch-up response");
    }
    return result;
  });
}
export function observeCommand(action: "status" | "advance", request: RetentionCatchUpSessionRequest): CatchUpCommand<RetentionCatchUpSessionResponse> {
  const session = sessionId(snapshot(request,["session"]).session);
  return command(action,{session},body => {
    const result = sessionResponse(body);
    if (result.session !== session) throw new ProtocolError("retention catch-up response session differs");
    return result;
  });
}
export function refreshCommand(request: RetentionCatchUpSessionRequest): CatchUpCommand<RetentionCatchUpResponse> {
  const session = sessionId(snapshot(request,["session"]).session);
  return command("refresh",{session},body => {
    const result = observation(parsed(body));
    if (result.state !== "active") throw new ProtocolError("retention refresh requires Active observation");
    return result;
  });
}
export function cancelCommand(request: RetentionCatchUpSessionRequest): CatchUpCommand<RetentionCatchUpCancelled> {
  const session = sessionId(snapshot(request,["session"]).session);
  return command("cancel",{session},body => {
    const item = closed(parsed(body),["released"]);
    if (!boolean(item.released)) throw new ProtocolError("retention cancellation did not confirm release");
    return Object.freeze({released:true});
  });
}
export function catchSwitchCommand(request: RetentionCatchUpSessionSwitchRequest, rollback: boolean): CatchUpCommand<RetentionWriteResponse> {
  const fields = snapshot(request,["session","expectedActive"]), session = sessionId(fields.session);
  if (fields.expectedActive === undefined || (rollback && fields.expectedActive === null)) return invalid();
  const expected = fields.expectedActive === null ? null : generationId(fields.expectedActive as bigint);
  return command(rollback ? "rollback" : "activate",{session,expected_active:expected},body => {
    const result = parseReceipt(body,"active");
    if (result.generation === expected) throw new ProtocolError("retention catch-up switch returned expected active generation");
    return result;
  });
}
export function catchOptions(options: unknown, keyed: boolean): RequestOptions {
  if (!keyed) return inspectionOptions(options);
  const fields = snapshot(options,["idempotencyKey","timeoutMs","signal"]);
  validateWriteKey(fields.idempotencyKey);
  const {idempotencyKey,...rest} = fields;
  return {...inspectionOptions(rest),idempotencyKey:idempotencyKey as string};
}
