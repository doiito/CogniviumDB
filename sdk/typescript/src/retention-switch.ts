import type { Endpoint } from "./endpoints.js";
import { InvalidRequestError } from "./errors.js";
import { encodeExactJson } from "./exact-json.js";
import { generationId } from "./retention.js";
import { endpoint } from "./retention-write.js";
import { deadline, resourceLimits, RESOURCE_LIMITS, snapshot } from "./retention-contract.js";
import type { RetentionSwitchRequest } from "./retention-write-models.js";

const invalid = (): never => { throw new InvalidRequestError("invalid retention switch request"); };

/** Snapshot all nested fields before await; never refresh CAS or retry. */
export function switchCommand(generation: bigint | string | number, request: RetentionSwitchRequest, rollback: boolean): readonly [Endpoint, Uint8Array] {
  const id = generationId(generation);
  const fields = snapshot(request, ["expectedActive", "limits"]);
  const expected = fields.expectedActive;
  if (expected === undefined || (rollback && expected === null)) return invalid();
  const active = expected === null ? null : generationId(expected as bigint | string | number);
  if (active === id) return invalid();
  const limits = snapshot(fields.limits === undefined ? {} : fields.limits,
    ["deadlineMs", "maximumTailCommits", ...RESOURCE_LIMITS.map(([name]) => name)]);
  const wire: Record<string, bigint> = {
    ...resourceLimits(limits),
    maximum_tail_commits: deadline(limits.maximumTailCommits, 64, 64),
  };
  return [endpoint(rollback ? "rollback" : "activate", id),
    new TextEncoder().encode(encodeExactJson({ expected_active: active, limits: wire }))];
}
