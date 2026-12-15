import { parseBuildProgress } from "./retention-progress.js";
import type { RetentionBuildProgress } from "./retention-write-models.js";

export class CogniviumError extends Error {
  override readonly name: string;

  constructor(message: string) {
    super(message);
    this.name = new.target.name;
  }
}

export class ConfigurationError extends CogniviumError {}

export class InvalidRequestError extends CogniviumError {}

export class RequestTooLargeError extends CogniviumError {
  constructor(readonly limit: number) {
    super(`request exceeded the configured ${limit}-byte limit`);
  }
}

export class ResponseTooLargeError extends CogniviumError {
  constructor(readonly limit: number) {
    super(`response exceeded the configured ${limit}-byte limit`);
  }
}

export class TransportError extends CogniviumError {}

export class RequestTimeoutError extends TransportError {}

export class RequestCancelledError extends TransportError {}

export class ProtocolError extends CogniviumError {}

export type GrpcStatus =
  | "CANCELLED"
  | "UNKNOWN"
  | "INVALID_ARGUMENT"
  | "DEADLINE_EXCEEDED"
  | "NOT_FOUND"
  | "ALREADY_EXISTS"
  | "PERMISSION_DENIED"
  | "RESOURCE_EXHAUSTED"
  | "FAILED_PRECONDITION"
  | "ABORTED"
  | "OUT_OF_RANGE"
  | "UNIMPLEMENTED"
  | "INTERNAL"
  | "UNAVAILABLE"
  | "DATA_LOSS"
  | "UNAUTHENTICATED";

export class GrpcServerError extends CogniviumError {
  constructor(
    readonly status: GrpcStatus,
    readonly retryable: boolean,
    readonly resourceCode: string | null = null,
  ) {
    super(`CogniviumDB gRPC ${status}${resourceCode === null ? "" : ` (${resourceCode})`}`);
  }
}

export class ServerError extends CogniviumError {
  retentionBuildProgress(): RetentionBuildProgress | null {
    const raw = this.details.retention_build_progress_v1;
    return raw === undefined ? null : parseBuildProgress(raw);
  }
  constructor(
    readonly status: number,
    readonly code: string,
    readonly retryable: boolean,
    readonly serverMessage: string,
    readonly traceId: string,
    readonly details: Readonly<Record<string, string>>,
    readonly raw: Readonly<Record<string, unknown>>,
    readonly rawBody: Uint8Array,
  ) {
    super(`CogniviumDB HTTP ${status} ${code} (trace ${traceId})`);
  }
}
