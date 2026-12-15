import {
  connect,
  constants,
  type ClientHttp2Session,
  type ClientHttp2Stream,
  type IncomingHttpHeaders,
  type IncomingHttpStatusHeader,
  type OutgoingHttpHeaders,
  type SecureClientSessionOptions,
} from "node:http2";

import type { ClientConfig } from "./config.js";
import { validateHeader } from "./config.js";
import { encodeJson } from "./core.js";
import {
  CogniviumError,
  ConfigurationError,
  GrpcServerError,
  type GrpcStatus,
  InvalidRequestError,
  ProtocolError,
  RequestCancelledError,
  RequestTimeoutError,
  RequestTooLargeError,
  ResponseTooLargeError,
  TransportError,
} from "./errors.js";
import {
  GRPC_METHOD_PATH,
  GrpcFrameDecoder,
  decodeQueryPageMessage,
  encodeGrpcFrame,
  encodeStreamPagesRequest,
} from "./grpc-codec.js";
import { parseGrpcQueryPageJson } from "./grpc-json.js";
import type { JsonObject, QueryPageExecution } from "./models.js";
import { validateIteratorLimits, type QueryPage } from "./pagination.js";
import { tlsMaterial } from "./tls.js";

const DEFAULT_MAXIMUM_STREAMS = 32;
const MAXIMUM_STREAMS = 128;
const DEFAULT_CLOSE_TIMEOUT_MS = 3000;
const MAXIMUM_CLOSE_TIMEOUT_MS = 30_000;
const MAXIMUM_MESSAGE_BYTES = 256 * 1024 * 1024;
const MAXIMUM_CONTEXT_BYTES = 256;
const MAXIMUM_HEADER_PAIRS = 64;
const MAXIMUM_HEADER_VALUE_BYTES = 8192;
const GRPC_PROTOBUF_OVERHEAD = 10;

const STATUS_NAMES: Readonly<Record<number, GrpcStatus | "OK">> = Object.freeze({
  0: "OK",
  1: "CANCELLED",
  2: "UNKNOWN",
  3: "INVALID_ARGUMENT",
  4: "DEADLINE_EXCEEDED",
  5: "NOT_FOUND",
  6: "ALREADY_EXISTS",
  7: "PERMISSION_DENIED",
  8: "RESOURCE_EXHAUSTED",
  9: "FAILED_PRECONDITION",
  10: "ABORTED",
  11: "OUT_OF_RANGE",
  12: "UNIMPLEMENTED",
  13: "INTERNAL",
  14: "UNAVAILABLE",
  15: "DATA_LOSS",
  16: "UNAUTHENTICATED",
});

const RETRYABLE_STATUS = new Set<GrpcStatus>([
  "ABORTED",
  "RESOURCE_EXHAUSTED",
  "UNAVAILABLE",
]);

const RESOURCE_CODES = new Set([
  "QUERY_RESULT_MEMORY",
  "QUERY_WIRE_MEMORY",
  "QUERY_GRPC_FRAME_MEMORY",
  "SECURITY_QUERY_BUDGET",
  "SECURITY_QUERY_ROWS",
  "QUERY_PAGE_CAPACITY",
  "ORDERED_IDENTITY_STALE",
  "OBJECT_POLICY_READ_BUSY",
  "OBJECT_LABEL_READ_BUSY",
  "OBJECT_SECURITY_HEALTH_BUSY",
]);

export interface GrpcQueryClientOptions {
  readonly maxConcurrentStreams?: number;
  readonly closeTimeoutMs?: number;
}

export interface GrpcStreamOptions {
  readonly purpose?: string;
  readonly workspace?: string;
  readonly pageRows?: number;
  readonly execution?: QueryPageExecution;
  readonly maxPages?: number;
  readonly maxRows?: number;
  readonly maxStreamBytes?: number;
  readonly totalTimeoutMs?: number;
  readonly signal?: AbortSignal;
}

export interface PreparedGrpcStream {
  readonly headers: OutgoingHttpHeaders;
  readonly frame: Buffer;
  readonly maxPages: number;
  readonly maxRows: number;
  readonly maxStreamBytes: number;
  readonly maxPageBytes: number;
  readonly timeoutMs: number;
  readonly signal?: AbortSignal;
}

interface Deferred<T> {
  readonly promise: Promise<T>;
  readonly resolve: (value: T) => void;
}

type ResponseHeaders = IncomingHttpHeaders & IncomingHttpStatusHeader;

class StreamLimits {
  #pages = 0;
  #rows = 0;
  #bytes = 0;
  #complete = false;

  constructor(private readonly prepared: PreparedGrpcStream) {}

  accept(pageJson: Uint8Array): QueryPage {
    if (this.#complete) throw new ProtocolError("gRPC query stream returned data after its complete page");
    const projectedBytes = this.#bytes + pageJson.byteLength;
    if (projectedBytes > this.prepared.maxStreamBytes) {
      throw new ResponseTooLargeError(this.prepared.maxStreamBytes);
    }
    if (this.#pages + 1 > this.prepared.maxPages) {
      throw new InvalidRequestError("gRPC query stream exceeded maxPages");
    }
    const page = parseGrpcQueryPageJson(pageJson, this.prepared.maxPageBytes);
    const projectedRows = this.#rows + page.rows.length;
    if (projectedRows > this.prepared.maxRows) {
      throw new InvalidRequestError("gRPC query stream exceeded maxRows");
    }
    this.#pages += 1;
    this.#rows = projectedRows;
    this.#bytes = projectedBytes;
    this.#complete = page.complete;
    return page;
  }

  finish(): void {
    if (this.#pages === 0 || !this.#complete) {
      throw new ProtocolError("gRPC query stream ended without a complete page");
    }
  }
}

export interface GrpcPageStream extends AsyncIterableIterator<QueryPage> {
  close(): void;
}

class NodeGrpcPageStream implements GrpcPageStream {
  readonly #stream: ClientHttp2Stream;
  readonly #prepared: PreparedGrpcStream;
  readonly #response = deferred<ResponseHeaders | null>();
  readonly #limits: StreamLimits;
  readonly #iterator: AsyncGenerator<QueryPage, void, void>;
  readonly #onFinished: () => void;
  readonly #timer: NodeJS.Timeout;
  #responseSettled = false;
  #trailers: IncomingHttpHeaders | null = null;
  #finished = false;
  #ownershipReleased = false;
  #explicitlyClosed = false;
  #timedOut = false;
  #aborted = false;

  constructor(stream: ClientHttp2Stream, prepared: PreparedGrpcStream, onFinished: () => void) {
    this.#stream = stream;
    this.#prepared = prepared;
    this.#limits = new StreamLimits(prepared);
    this.#onFinished = onFinished;
    stream.once("response", (headers: ResponseHeaders) => {
      this.#responseSettled = true;
      this.#response.resolve(headers);
    });
    stream.once("trailers", (headers: IncomingHttpHeaders) => {
      this.#trailers = headers;
    });
    stream.once("error", () => {
      if (!this.#responseSettled) {
        this.#responseSettled = true;
        this.#response.resolve(null);
      }
    });
    stream.once("aborted", () => {
      if (!this.#explicitlyClosed && !this.#timedOut) this.#aborted = true;
    });
    stream.once("close", () => {
      if (!this.#responseSettled) {
        this.#responseSettled = true;
        this.#response.resolve(null);
      }
      this.#settle();
      this.#releaseOwnership();
    });
    this.#timer = setTimeout(() => {
      this.#timedOut = true;
      this.#cancelTransport();
    }, prepared.timeoutMs);
    this.#timer.unref();
    prepared.signal?.addEventListener("abort", this.#abort, { once: true });
    if (prepared.signal?.aborted === true) this.#abort();
    this.#iterator = this.#consume();
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<QueryPage> {
    return this;
  }

  next(): Promise<IteratorResult<QueryPage, void>> {
    return this.#iterator.next();
  }

  async return(): Promise<IteratorResult<QueryPage, void>> {
    this.close();
    return this.#iterator.return();
  }

  close(): void {
    if (this.#finished) return;
    this.#explicitlyClosed = true;
    this.#cancelTransport();
    this.#settle();
  }

  async *#consume(): AsyncGenerator<QueryPage, void, void> {
    try {
      const response = await this.#response.promise;
      if (response === null) throw new TransportError("gRPC HTTP/2 stream closed before response headers");
      validateGrpcResponseHeaders(response);
      const decoder = new GrpcFrameDecoder(this.#prepared.maxPageBytes + GRPC_PROTOBUF_OVERHEAD);
      for await (const chunk of this.#stream) {
        if (!(chunk instanceof Uint8Array)) throw new ProtocolError("gRPC DATA chunk is not bytes");
        for (const message of decoder.push(chunk)) {
          const pageJson = decodeQueryPageMessage(message, this.#prepared.maxPageBytes);
          yield this.#limits.accept(pageJson);
        }
      }
      decoder.finish();
      if (this.#timedOut) throw new RequestTimeoutError("gRPC query request deadline expired");
      if (this.#aborted) throw new RequestCancelledError("gRPC query request was cancelled");
      if (this.#explicitlyClosed) return;
      raiseGrpcTerminalStatus(response, this.#trailers);
      this.#limits.finish();
    } catch (error: unknown) {
      if (this.#timedOut) throw new RequestTimeoutError("gRPC query request deadline expired");
      if (this.#aborted) throw new RequestCancelledError("gRPC query request was cancelled");
      if (this.#explicitlyClosed) return;
      if (error instanceof CogniviumError) throw error;
      throw new TransportError("gRPC HTTP/2 transport failed");
    } finally {
      if (!this.#stream.closed && !this.#stream.destroyed) this.#cancelTransport();
      this.#settle();
    }
  }

  readonly #abort = (): void => {
    if (this.#finished) return;
    this.#aborted = true;
    this.#cancelTransport();
  };

  #cancelTransport(): void {
    if (!this.#stream.closed && !this.#stream.destroyed) {
      this.#stream.close(constants.NGHTTP2_CANCEL);
    }
  }

  #settle(): void {
    if (this.#finished) return;
    this.#finished = true;
    clearTimeout(this.#timer);
    this.#prepared.signal?.removeEventListener("abort", this.#abort);
  }

  #releaseOwnership(): void {
    if (this.#ownershipReleased) return;
    this.#ownershipReleased = true;
    this.#onFinished();
  }
}

export class GrpcQueryClient {
  readonly #config: ClientConfig;
  readonly #session: ClientHttp2Session;
  readonly #maximumStreams: number;
  readonly #closeTimeoutMs: number;
  readonly #active = new Set<NodeGrpcPageStream>();
  #closed = false;
  #closePromise: Promise<void> | null = null;
  #sessionFailed = false;

  constructor(config: ClientConfig, options: GrpcQueryClientOptions = {}) {
    this.#config = config;
    this.#maximumStreams = boundedInteger(
      "maxConcurrentStreams",
      options.maxConcurrentStreams ?? DEFAULT_MAXIMUM_STREAMS,
      1,
      MAXIMUM_STREAMS,
    );
    this.#closeTimeoutMs = boundedInteger(
      "closeTimeoutMs",
      options.closeTimeoutMs ?? DEFAULT_CLOSE_TIMEOUT_MS,
      1,
      MAXIMUM_CLOSE_TIMEOUT_MS,
    );
    const material = tlsMaterial(config);
    if (material?.ca === undefined || material.certificate === undefined || material.privateKey === undefined) {
      throw new ConfigurationError("production gRPC requires CA and mutual TLS client identity");
    }
    const origin = new URL(config.baseUrl);
    if (origin.protocol !== "https:") throw new ConfigurationError("production gRPC requires HTTPS");
    const connectOptions: SecureClientSessionOptions = {
      ca: material.ca,
      cert: material.certificate,
      key: material.privateKey,
      servername: material.serverName,
      ALPNProtocols: ["h2"],
      minVersion: "TLSv1.3",
      maxVersion: "TLSv1.3",
      rejectUnauthorized: true,
      maxHeaderListPairs: MAXIMUM_HEADER_PAIRS,
      maxOutstandingPings: 2,
      maxSessionMemory: 16,
      settings: {
        enablePush: false,
        maxConcurrentStreams: this.#maximumStreams,
      },
    };
    try {
      this.#session = connect(origin, connectOptions);
    } catch {
      throw new TransportError("gRPC HTTP/2 session could not be started");
    }
    this.#session.on("error", () => { this.#sessionFailed = true; });
  }

  streamPages(query: JsonObject, options: GrpcStreamOptions = {}): GrpcPageStream {
    if (this.#closed) throw new TransportError("gRPC client is closed");
    if (this.#sessionFailed || this.#session.closed || this.#session.destroyed) {
      throw new TransportError("gRPC HTTP/2 session is unavailable");
    }
    if (this.#active.size >= this.#maximumStreams) {
      throw new InvalidRequestError("gRPC client concurrent stream limit reached");
    }
    const prepared = prepareGrpcStream(this.#config, query, options);
    let transport: ClientHttp2Stream;
    try {
      transport = this.#session.request(prepared.headers, { endStream: false });
      transport.end(prepared.frame);
    } catch {
      throw new TransportError("gRPC HTTP/2 request could not be started");
    }
    const stream = new NodeGrpcPageStream(transport, prepared, () => this.#active.delete(stream));
    this.#active.add(stream);
    return stream;
  }

  close(): Promise<void> {
    if (this.#closePromise !== null) return this.#closePromise;
    this.#closed = true;
    this.#closePromise = this.#closeSession();
    return this.#closePromise;
  }

  async #closeSession(): Promise<void> {
    for (const stream of [...this.#active]) stream.close();
    if (this.#session.closed || this.#session.destroyed) return;
    const closed = new Promise<void>((resolve) => this.#session.once("close", resolve));
    try {
      this.#session.close();
    } catch {
      this.#session.destroy();
      return;
    }
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<"timeout">((resolve) => {
      timer = setTimeout(() => resolve("timeout"), this.#closeTimeoutMs);
      timer.unref();
    });
    const result = await Promise.race([closed.then(() => "closed" as const), timeout]);
    if (timer !== undefined) clearTimeout(timer);
    if (result === "timeout") {
      this.#session.destroy();
    }
  }
}

/** Internal protocol seam used by strict contract tests; not exported from the package root. */
export function prepareGrpcStream(
  config: ClientConfig,
  query: JsonObject,
  options: GrpcStreamOptions,
): PreparedGrpcStream {
  if (typeof query !== "object" || query === null || Array.isArray(query)) {
    throw new InvalidRequestError("gRPC query must be a JSON object");
  }
  if (options.signal?.aborted === true) {
    throw new RequestCancelledError("gRPC query request was cancelled");
  }
  const pageRows = options.pageRows ?? 1000;
  const maxPages = options.maxPages ?? 100;
  const maxRows = options.maxRows ?? 100_000;
  const timeoutMs = options.totalTimeoutMs ?? config.requestTimeoutMs;
  validateIteratorLimits(pageRows, maxPages, maxRows, timeoutMs);
  if (timeoutMs > config.requestTimeoutMs) {
    throw new InvalidRequestError("totalTimeoutMs cannot exceed the configured request timeout");
  }
  const maxStreamBytes = options.maxStreamBytes ?? config.maxResponseBytes;
  boundedInteger("maxStreamBytes", maxStreamBytes, 1, MAXIMUM_MESSAGE_BYTES);
  const queryJson = encodeJson(query);
  if (queryJson.byteLength > config.maxRequestBytes) throw new RequestTooLargeError(config.maxRequestBytes);
  const execution = executionValue(options.execution ?? "materialized");
  const request = encodeStreamPagesRequest(queryJson, pageRows, execution);
  const headers: OutgoingHttpHeaders = {
    [constants.HTTP2_HEADER_METHOD]: "POST",
    [constants.HTTP2_HEADER_PATH]: GRPC_METHOD_PATH,
    [constants.HTTP2_HEADER_SCHEME]: "https",
    [constants.HTTP2_HEADER_CONTENT_TYPE]: "application/grpc+proto",
    [constants.HTTP2_HEADER_TE]: "trailers",
    authorization: config.authorizationHeader(),
    "grpc-encoding": "identity",
    "grpc-timeout": `${Math.ceil(timeoutMs)}m`,
    "user-agent": config.userAgent,
  };
  if (options.purpose !== undefined) headers["x-cognivium-purpose"] = contextValue("purpose", options.purpose);
  if (options.workspace !== undefined) {
    headers["x-cognivium-workspace"] = contextValue("workspace", options.workspace);
  }
  return {
    headers,
    frame: encodeGrpcFrame(request),
    maxPages,
    maxRows,
    maxStreamBytes,
    maxPageBytes: config.maxResponseBytes,
    timeoutMs,
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  };
}

/** Internal protocol seam used by strict contract tests; not exported from the package root. */
export function validateGrpcResponseHeaders(headers: ResponseHeaders): void {
  validateHeaderBlock(headers);
  if (headers[":status"] !== 200) {
    throw new ProtocolError("gRPC response did not use HTTP status 200");
  }
  const contentType = singleHeader(headers, constants.HTTP2_HEADER_CONTENT_TYPE, true);
  const mediaType = contentType?.split(";", 1)[0]?.trim().toLowerCase();
  if (mediaType !== "application/grpc" && mediaType !== "application/grpc+proto") {
    throw new ProtocolError("gRPC response has an invalid content type");
  }
  const encoding = singleHeader(headers, "grpc-encoding", false);
  if (encoding !== undefined && encoding !== "identity") {
    throw new ProtocolError("compressed gRPC responses are not accepted");
  }
}

/** Internal protocol seam used by strict contract tests; not exported from the package root. */
export function raiseGrpcTerminalStatus(
  response: ResponseHeaders,
  trailers: IncomingHttpHeaders | null,
): void {
  if (trailers !== null) validateHeaderBlock(trailers);
  const initialStatus = singleHeader(response, "grpc-status", false);
  const trailerStatus = trailers === null ? undefined : singleHeader(trailers, "grpc-status", false);
  if (initialStatus !== undefined && trailerStatus !== undefined) {
    throw new ProtocolError("gRPC response repeated its terminal status");
  }
  const text = trailerStatus ?? initialStatus;
  if (text === undefined || !/^(0|[1-9]|1[0-6])$/u.test(text)) {
    throw new ProtocolError("gRPC response omitted a canonical terminal status");
  }
  const code = Number(text);
  const status = STATUS_NAMES[code];
  if (status === undefined) throw new ProtocolError("gRPC response status is unknown");
  if (status === "OK") return;
  if (status === "CANCELLED") throw new RequestCancelledError("gRPC query request was cancelled");
  if (status === "DEADLINE_EXCEEDED") throw new RequestTimeoutError("gRPC query request deadline expired");
  const source = trailers ?? response;
  const message = singleHeader(source, "grpc-message", false);
  const resourceCode = status === "RESOURCE_EXHAUSTED" ? acceptedResourceCode(message) : null;
  throw new GrpcServerError(status, RETRYABLE_STATUS.has(status), resourceCode);
}

function validateHeaderBlock(headers: IncomingHttpHeaders): void {
  const entries = Object.entries(headers) as Array<[
    string,
    string | string[] | number | undefined,
  ]>;
  if (entries.length > MAXIMUM_HEADER_PAIRS) throw new ProtocolError("gRPC header count exceeded its boundary");
  for (const [name, value] of entries) {
    if (value === undefined) continue;
    if (typeof value === "number") {
      if (name !== ":status" || !Number.isSafeInteger(value)) {
        throw new ProtocolError("gRPC header value is invalid");
      }
      continue;
    }
    if (Array.isArray(value) || Buffer.byteLength(value, "utf8") > MAXIMUM_HEADER_VALUE_BYTES) {
      throw new ProtocolError("gRPC header value exceeded its boundary");
    }
  }
}

function singleHeader(
  headers: IncomingHttpHeaders,
  name: string,
  required: boolean,
): string | undefined {
  const value = headers[name];
  if (value === undefined) {
    if (required) throw new ProtocolError(`gRPC response omitted ${name}`);
    return undefined;
  }
  if (typeof value !== "string" || value.length === 0 || /[\u0000-\u001f\u007f]/u.test(value)) {
    throw new ProtocolError(`gRPC response has invalid ${name}`);
  }
  return value;
}

function acceptedResourceCode(value: string | undefined): string | null {
  if (value === undefined || value.length > 256) return null;
  let decoded: string;
  try {
    decoded = decodeURIComponent(value);
  } catch {
    return null;
  }
  return RESOURCE_CODES.has(decoded) ? decoded : null;
}

function executionValue(value: QueryPageExecution): number {
  if (value === "materialized") return 1;
  if (value === "streaming") return 2;
  if (value === "auto") return 3;
  throw new InvalidRequestError("execution must be materialized, streaming or auto");
}

function contextValue(name: string, value: string): string {
  validateHeader(name, value, 1, MAXIMUM_CONTEXT_BYTES);
  if (value.trim() !== value) throw new InvalidRequestError(`${name} must be bounded canonical ASCII`);
  return value;
}

function boundedInteger(name: string, value: number, minimum: number, maximum: number): number {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new InvalidRequestError(`${name} must be within ${minimum}..=${maximum}`);
  }
  return value;
}

function deferred<T>(): Deferred<T> {
  let resolvePromise: ((value: T) => void) | undefined;
  const promise = new Promise<T>((resolve) => {
    resolvePromise = resolve;
  });
  return {
    promise,
    resolve: (value) => resolvePromise?.(value),
  };
}
