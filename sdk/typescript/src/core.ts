import type { ClientConfig } from "./config.js";
import type { Endpoint } from "./endpoints.js";
import { isBearerCredential } from "./credentials.js";
import {
  InvalidRequestError,
  ProtocolError,
  RequestTooLargeError,
  ServerError,
} from "./errors.js";
import type { ApiResponse, JsonObject, JsonValue, SemanticExport } from "./models.js";
import { TransportRequest, type TransportResponse } from "./transport.js";

export const PROTOCOL_VERSION = "1";
export const PROTOCOL_VERSION_HEADER = "x-cognivium-protocol-version";

export interface RequestOptions {
  readonly idempotencyKey?: string;
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

const APPROVAL_BEARER_TOKEN: unique symbol = Symbol("approvalBearerToken");

interface ApprovalRequestOptions extends RequestOptions {
  readonly [APPROVAL_BEARER_TOKEN]?: string;
}

export function approvedRequestOptions(
  approvalBearerToken: string,
  options: RequestOptions = {},
): RequestOptions {
  const approved: ApprovalRequestOptions = { ...options };
  Object.defineProperty(approved, APPROVAL_BEARER_TOKEN, {
    value: approvalBearerToken,
    enumerable: false,
    writable: false,
    configurable: false,
  });
  return Object.freeze(approved);
}

export function prepareRequest(
  config: ClientConfig,
  endpoint: Endpoint,
  body: JsonObject | undefined,
  options: RequestOptions = {},
): TransportRequest {
  const timeoutMs = validateOptions(config, endpoint, body !== undefined, options);
  return preparedRequest(config, endpoint, body === undefined ? null : encodeJson(body), options, timeoutMs);
}

/** Private typed-codec port. Never bypasses ordinary options or byte limits. */
export function prepareEncodedRequest(config: ClientConfig, endpoint: Endpoint,
  body: Uint8Array, options: RequestOptions): TransportRequest {
  const timeoutMs = validateOptions(config, endpoint, true, options);
  if (!(body instanceof Uint8Array)) throw new InvalidRequestError("encoded body must be bytes");
  return preparedRequest(config, endpoint, body, options, timeoutMs);
}

function validateOptions(config: ClientConfig, endpoint: Endpoint, hasBody: boolean,
  options: RequestOptions): number {
  if (endpoint.body === "required" && !hasBody) {
    throw new InvalidRequestError("this endpoint requires a JSON body");
  }
  if (endpoint.body === "forbidden" && hasBody) {
    throw new InvalidRequestError("this endpoint does not accept a body");
  }
  if (endpoint.requiresIdempotency && options.idempotencyKey === undefined) {
    throw new InvalidRequestError("this endpoint requires an idempotency key");
  }
  if (!endpoint.requiresIdempotency && options.idempotencyKey !== undefined) {
    throw new InvalidRequestError("idempotency key is not accepted by this endpoint");
  }
  if (options.idempotencyKey !== undefined) {
    validateAscii("idempotency key", options.idempotencyKey, 1, 512);
  }
  const approval = approvalBearerToken(options);
  if (endpoint.requiresApproval && approval === undefined) {
    throw new InvalidRequestError("this endpoint requires an approval bearer token");
  }
  if (!endpoint.requiresApproval && approval !== undefined) {
    throw new InvalidRequestError("approval bearer token is not accepted by this endpoint");
  }
  if (approval !== undefined && !isBearerCredential(approval)) {
    throw new InvalidRequestError(
      "approval bearer token must be within 8..=16384 bytes and use the portable alphabet",
    );
  }
  const timeoutMs = options.timeoutMs ?? config.requestTimeoutMs;
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0 || timeoutMs > config.requestTimeoutMs) {
    throw new InvalidRequestError(
      "request timeout must be positive and no greater than configured",
    );
  }
  return timeoutMs;
}

function preparedRequest(config: ClientConfig, endpoint: Endpoint, encoded: Uint8Array | null,
  options: RequestOptions, timeoutMs: number): TransportRequest {
  if (encoded !== null && encoded.byteLength > config.maxRequestBytes) {
    throw new RequestTooLargeError(config.maxRequestBytes);
  }
  const headers: Record<string, string> = {
    authorization: config.authorizationHeader(),
    accept: endpoint.response === "bytes" ? "application/ld+json, application/n-quads" : "application/json",
    [PROTOCOL_VERSION_HEADER]: PROTOCOL_VERSION,
    "user-agent": config.userAgent,
  };
  if (encoded !== null) headers["content-type"] = "application/json";
  if (options.idempotencyKey !== undefined) headers["idempotency-key"] = options.idempotencyKey;
  const approval = approvalBearerToken(options);
  if (approval !== undefined) {
    headers["x-cognivium-approval-authorization"] = `Bearer ${approval}`;
  }
  return new TransportRequest({
    method: endpoint.method,
    url: config.baseUrl + endpoint.pathAndQuery,
    headers,
    body: encoded,
    timeoutMs,
    maxResponseBytes: responseLimit(config, endpoint),
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  });
}

function approvalBearerToken(options: RequestOptions): string | undefined {
  return (options as ApprovalRequestOptions)[APPROVAL_BEARER_TOKEN];
}

export function responseLimit(config: ClientConfig, endpoint: Endpoint): number {
  const cap = endpoint.maxResponseBytes;
  if (cap === undefined) return config.maxResponseBytes;
  if (!Number.isSafeInteger(cap) || cap < 1) throw new InvalidRequestError("invalid endpoint response bound");
  return Math.min(config.maxResponseBytes, cap);
}

export function decodeResponse(endpoint: Endpoint, response: TransportResponse): ApiResponse | SemanticExport;
export function decodeResponse<Value>(endpoint: Endpoint, response: TransportResponse,
  decodeSuccess: (body: Uint8Array) => Value): ApiResponse<Value> | SemanticExport;
export function decodeResponse(
  endpoint: Endpoint,
  response: TransportResponse,
  decodeSuccess: (body: Uint8Array) => unknown = (body) => decodeJson(body, "success response"),
): ApiResponse<unknown> | SemanticExport {
  const version = response.headers[PROTOCOL_VERSION_HEADER];
  if (version !== PROTOCOL_VERSION) {
    throw new ProtocolError(`unsupported or missing response protocol version ${String(version)}`);
  }
  const traceId = response.headers["x-request-id"] ?? null;
  if (response.status < 200 || response.status >= 300) raiseServerError(response);
  if (endpoint.response === "bytes") return decodeExport(response, version, traceId);
  if (mediaType(response.headers["content-type"]) !== "application/json") {
    throw new ProtocolError("JSON endpoint response is not application/json");
  }
  return Object.freeze({
    status: response.status,
    protocolVersion: version,
    traceId,
    value: decodeSuccess(response.body),
    rawBody: response.body.slice(),
  });
}

export function encodeJson(value: JsonObject): Uint8Array {
  const seen = new WeakSet<object>();
  let nodes = 0;
  function normalize(item: JsonValue, depth: number): JsonValue {
    nodes += 1;
    if (nodes > 1_000_000 || depth > 128) {
      throw new InvalidRequestError("request JSON exceeds structural limits");
    }
    if (item === null || typeof item === "string" || typeof item === "boolean") return item;
    if (typeof item === "number") {
      if (!Number.isFinite(item)) throw new InvalidRequestError("request body is not finite JSON");
      return item;
    }
    if (typeof item !== "object") throw new InvalidRequestError("request body is not JSON");
    if (seen.has(item)) throw new InvalidRequestError("request body contains a cycle");
    seen.add(item);
    try {
      if (Array.isArray(item)) return item.map((entry) => normalize(entry, depth + 1));
      const output: Record<string, JsonValue> = {};
      for (const key of Object.keys(item).sort()) {
        const descriptor = Object.getOwnPropertyDescriptor(item, key);
        if (descriptor === undefined || !("value" in descriptor)) {
          throw new InvalidRequestError("request body must not contain accessors");
        }
        output[key] = normalize(descriptor.value as JsonValue, depth + 1);
      }
      return output;
    } finally {
      seen.delete(item);
    }
  }
  let text: string;
  try {
    text = JSON.stringify(normalize(value, 0));
  } catch (error: unknown) {
    if (error instanceof InvalidRequestError) throw error;
    throw new InvalidRequestError("request body is not JSON");
  }
  return new TextEncoder().encode(text);
}

function raiseServerError(response: TransportResponse): never {
  if (mediaType(response.headers["content-type"]) !== "application/json") {
    throw new ProtocolError(`HTTP ${response.status} error response is not application/json`);
  }
  const value = decodeJson(response.body, `HTTP ${response.status} error response`);
  if (!isRecord(value)) throw new ProtocolError("server error response is not an object");
  const { code, retryable, message, trace_id: traceId, details = {} } = value;
  if (
    typeof code !== "string" || code.length === 0 ||
    typeof retryable !== "boolean" ||
    typeof message !== "string" || message.length === 0 ||
    typeof traceId !== "string" || traceId.length === 0 ||
    !isStringRecord(details)
  ) {
    throw new ProtocolError(`HTTP ${response.status} response has an invalid error envelope`);
  }
  throw new ServerError(
    response.status,
    code,
    retryable,
    message,
    traceId,
    details,
    value,
    response.body.slice(),
  );
}

function decodeExport(
  response: TransportResponse,
  version: string,
  traceId: string | null,
): SemanticExport {
  const type = mediaType(response.headers["content-type"]);
  if (type !== "application/ld+json" && type !== "application/n-quads") {
    throw new ProtocolError("semantic export has an unsupported media type");
  }
  const declared = requiredInteger(response.headers, "content-length");
  if (declared !== response.body.byteLength) {
    throw new ProtocolError("semantic export content-length does not match the body");
  }
  return Object.freeze({
    status: response.status,
    protocolVersion: version,
    traceId,
    mediaType: type,
    content: response.body.slice(),
    profile: requiredHeader(response.headers, "x-cognivium-export-profile"),
    datasetDigest: requiredHeader(response.headers, "x-cognivium-dataset-digest"),
    contentDigest: requiredHeader(response.headers, "x-cognivium-content-digest"),
    contextHash: requiredHeader(response.headers, "x-cognivium-context-hash"),
    documentVersion: requiredInteger(response.headers, "x-cognivium-document-version"),
    snapshotSeq: requiredInteger(response.headers, "x-cognivium-snapshot-seq"),
    contextGeneration: requiredInteger(response.headers, "x-cognivium-context-generation"),
    headers: response.headers,
  });
}

function decodeJson(body: Uint8Array, context: string): JsonValue {
  try {
    const text = new TextDecoder("utf-8", { fatal: true }).decode(body);
    return JSON.parse(text) as JsonValue;
  } catch {
    throw new ProtocolError(`${context} is not valid UTF-8 JSON`);
  }
}

function requiredHeader(headers: Readonly<Record<string, string>>, name: string): string {
  const value = headers[name];
  if (value === undefined || value.length === 0 || /[\u0000-\u001f\u007f]/u.test(value)) {
    throw new ProtocolError(`semantic export omitted or malformed ${name}`);
  }
  return value;
}

function requiredInteger(headers: Readonly<Record<string, string>>, name: string): number {
  const value = requiredHeader(headers, name);
  if (!/^(0|[1-9][0-9]*)$/u.test(value)) {
    throw new ProtocolError(`semantic export ${name} is not a non-negative integer`);
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) throw new ProtocolError(`semantic export ${name} is too large`);
  return parsed;
}

function mediaType(value: string | undefined): string | null {
  return value?.split(";", 1)[0]?.trim().toLowerCase() ?? null;
}

function validateAscii(name: string, value: string, minimum: number, maximum: number): void {
  if (!/^[\x20-\x7e]+$/u.test(value) || value.length < minimum || value.length > maximum) {
    throw new InvalidRequestError(`${name} must be within ${minimum}..=${maximum} printable ASCII bytes`);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isStringRecord(value: unknown): value is Record<string, string> {
  return isRecord(value) && Object.values(value).every((entry) => typeof entry === "string");
}
