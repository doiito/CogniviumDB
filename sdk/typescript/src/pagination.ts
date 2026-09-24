import { InvalidRequestError, ProtocolError } from "./errors.js";
import type { JsonValue } from "./models.js";

export interface QueryPage {
  readonly rows: JsonValue[];
  readonly continuation: string | null;
  readonly complete: boolean;
}

export function validateIteratorLimits(
  pageRows: number,
  maxPages: number,
  maxRows: number,
  totalTimeoutMs: number,
): void {
  bounded("pageRows", pageRows, 1, 4096);
  bounded("maxPages", maxPages, 1, 10_000);
  bounded("maxRows", maxRows, 1, 10_000_000);
  if (!Number.isFinite(totalTimeoutMs) || totalTimeoutMs <= 0) {
    throw new InvalidRequestError("totalTimeoutMs must be positive and finite");
  }
}

export function parseQueryPage(value: JsonValue): QueryPage {
  if (!isRecord(value)) throw new ProtocolError("query page response is not an object");
  const rows = value.rows;
  const continuation = value.continuation;
  const complete = value.complete;
  if (
    !Array.isArray(rows) ||
    typeof complete !== "boolean" ||
    (continuation !== null && typeof continuation !== "string")
  ) {
    throw new ProtocolError("query page response has invalid rows or continuation");
  }
  if (complete && continuation !== null) {
    throw new ProtocolError("complete query page unexpectedly returned a continuation");
  }
  if (!complete && (typeof continuation !== "string" || continuation.length < 1 || continuation.length > 128)) {
    throw new ProtocolError("incomplete query page omitted a bounded continuation");
  }
  return Object.freeze({ rows: [...rows], continuation, complete });
}

function bounded(name: string, value: number, minimum: number, maximum: number): void {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new InvalidRequestError(`${name} must be within ${minimum}..=${maximum}`);
  }
}

function isRecord(value: JsonValue): value is { readonly [key: string]: JsonValue } {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
