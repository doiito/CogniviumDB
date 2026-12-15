/** Frozen-head advisory pages; lifecycle eligibility is not a lease or health proof. */
import { InvalidRequestError, ProtocolError } from "./errors.js";
import { encodeExactJson, parseExactJson } from "./exact-json.js";
import { bound, closed, nullable, state, token, uint } from "./retention.js";
import { snapshot } from "./retention-contract.js";
import { exactText, limits, positive, reclamationEndpoint } from "./retention-reclamation.js";
import type { Endpoint } from "./endpoints.js";
import type { RetentionReclamationDisposition, RetentionReclamationPlanRequest, RetentionReclamationPlanResponse,
  RetentionReclamationPlanRow, RetentionTerminalKind } from "./retention-reclamation-models.js";

const invalid = (): never => { throw new ProtocolError("invalid retention reclamation plan"); };
type Token = Readonly<{cursor:Readonly<Record<string,unknown>>;observedHead:bigint;wire:Readonly<Record<string,unknown>>}>;
function planToken(value: unknown): Token {
  const wire = closed(value,["cursor","observed_head"]), cursor = token(wire.cursor);
  if (cursor.state !== null || new TextEncoder().encode(encodeExactJson(wire)).byteLength > 512) return invalid();
  return {cursor,observedHead:uint(wire.observed_head),wire};
}
function previous(value: unknown): Token | null {
  if (value === undefined || value === null) return null;
  try { return planToken(parseExactJson(exactText(value,512))); }
  catch { throw new InvalidRequestError("invalid retention plan continuation"); }
}
export interface PlanCommand {
  readonly endpoint: Endpoint;
  readonly body: Uint8Array;
  readonly operation: RetentionTerminalKind;
  readonly grace: bigint;
  readonly limit: number;
  readonly maximumExamined: number;
  readonly previous: Token | null;
}
function count(value: unknown, fallback: number, min: number, max: number): number {
  if (value === undefined) value = fallback;
  if (typeof value !== "number") throw new InvalidRequestError("plan count must be a safe number");
  return bound(value,min,max);
}
export function planCommand(request: RetentionReclamationPlanRequest): PlanCommand {
  const fields = snapshot(request,["operation","minimumRetiredCommits","continuation","limit","maximumExamined","maximumOutputBytes","limits"]);
  const operation = fields.operation;
  if (operation !== "reclaim_retired" && operation !== "discard_failed") throw new InvalidRequestError("explicit plan operation required");
  const grace = positive(fields.minimumRetiredCommits,1n);
  if (operation === "discard_failed" && grace !== 1n) throw new InvalidRequestError("discard plan grace must remain 1");
  const old = previous(fields.continuation), limit = count(fields.limit,64,1,256);
  const maximumExamined = count(fields.maximumExamined,256,1,4096), cap = count(fields.maximumOutputBytes,32768,4096,131072);
  const wire = {operation,minimum_retired_commits:grace,continuation:fields.continuation ?? null,limit:BigInt(limit),
    maximum_examined:BigInt(maximumExamined),maximum_output_bytes:BigInt(cap),limits:limits(fields.limits)};
  return Object.freeze({endpoint:reclamationEndpoint("reclamation-plan",cap,false),body:new TextEncoder().encode(encodeExactJson(wire)),
    operation,grace,limit,maximumExamined,previous:old});
}
export function parsePlan(body: Uint8Array, command: PlanCommand): RetentionReclamationPlanResponse {
  const item = closed(parseExactJson(body),["operation","revision","observed_head","minimum_retired_commits","examined","rows","continuation"]);
  const revision = uint(item.revision), head = uint(item.observed_head), grace = uint(item.minimum_retired_commits), examined = uint(item.examined);
  const old = command.previous;
  if (item.operation !== command.operation || grace !== command.grace || !Array.isArray(item.rows) || item.rows.length > command.limit ||
      examined < BigInt(item.rows.length) || examined > BigInt(command.maximumExamined) ||
      (old !== null && (old.observedHead !== head || old.cursor.revision !== revision))) return invalid();
  const start = old === null ? 0n : uint(old.cursor.after_generation);
  let after = start;
  const rows: RetentionReclamationPlanRow[] = [];
  for (const raw of item.rows as unknown[]) {
    const row = closed(raw,["generation","state","retired_at","artifact_bytes","disposition"]);
    const generation = uint(row.generation), lifecycle = state(row.state), retiredAt = nullable(row.retired_at);
    if (generation <= after || lifecycle === null) return invalid();
    after = generation;
    const expected = command.operation === "reclaim_retired" ? "retired" : "failed";
    let valid: boolean;
    if (lifecycle !== expected) valid = row.disposition === "incompatible_lifecycle";
    else if (lifecycle === "retired") {
      if (retiredAt === null || retiredAt > head) return invalid();
      valid = head - retiredAt < grace ? row.disposition === "grace_pending" : row.disposition === "eligible" || row.disposition === "busy";
    } else valid = row.disposition === "eligible" || row.disposition === "busy";
    if (!valid) return invalid();
    rows.push(Object.freeze({generation,state:lifecycle,retiredAt,artifactBytes:nullable(row.artifact_bytes),
      disposition:row.disposition as RetentionReclamationDisposition}));
  }
  let continuation: string | null = null;
  if (item.continuation !== null) {
    const next = planToken(item.continuation);
    if (examined === 0n || next.observedHead !== head || next.cursor.revision !== revision || uint(next.cursor.after_generation) < after ||
        uint(next.cursor.after_generation) <= start || (old !== null && encodeExactJson(next.cursor.catalog_epoch) !== encodeExactJson(old.cursor.catalog_epoch))) return invalid();
    continuation = encodeExactJson(next.wire);
  }
  return Object.freeze({operation:command.operation,revision,observedHead:head,minimumRetiredCommits:grace,
    examined:Number(examined),rows:Object.freeze(rows),continuation});
}
