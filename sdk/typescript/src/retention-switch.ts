import type { Endpoint } from "./endpoints.js";
import { InvalidRequestError } from "./errors.js";
import { encodeExactJson } from "./exact-json.js";
import { generationId } from "./retention.js";
import { deadline, endpoint, snapshot } from "./retention-write.js";
import type { RetentionSwitchRequest } from "./retention-write-models.js";

const LIMITS = [
  ["maximumCandidates", "maximum_candidates", 10_000_000n],
  ["maximumLogicalIoBytes", "maximum_logical_io_bytes", 128n * 1024n**3n],
  ["maximumDeviceIoBytes", "maximum_device_io_bytes", 256n * 1024n**3n],
  ["maximumMetadataOperations", "maximum_metadata_operations", 1_000_000n],
] as const;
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
    ["deadlineMs", "maximumTailCommits", ...LIMITS.map(([name]) => name)]);
  const wire: Record<string, bigint> = {
    deadline_ms: deadline(limits.deadlineMs, 30000, 604800000),
    maximum_tail_commits: deadline(limits.maximumTailCommits, 64, 64),
  };
  for (const [name, field, fallback] of LIMITS) {
    const value = limits[name] === undefined ? fallback : limits[name];
    if (typeof value !== "bigint" || value < 1n || value > 18446744073709551615n) return invalid();
    wire[field] = value;
  }
  return [endpoint(rollback ? "rollback" : "activate", id),
    new TextEncoder().encode(encodeExactJson({ expected_active: active, limits: wire }))];
}
