import {
  RequestCancelledError,
  RequestTimeoutError,
  ResponseTooLargeError,
  TransportError,
} from "./errors.js";

const MAX_RESPONSE_CHUNKS = 1_048_576;

export class TransportRequest {
  readonly method: string;
  readonly url: string;
  readonly timeoutMs: number;
  readonly maxResponseBytes: number;
  readonly signal: AbortSignal | undefined;
  #headers: Readonly<Record<string, string>>;
  #body: Uint8Array | null;

  constructor(options: {
    readonly method: string;
    readonly url: string;
    readonly headers: Readonly<Record<string, string>>;
    readonly body: Uint8Array | null;
    readonly timeoutMs: number;
    readonly maxResponseBytes: number;
    readonly signal?: AbortSignal;
  }) {
    this.method = options.method;
    this.url = options.url;
    this.timeoutMs = options.timeoutMs;
    this.maxResponseBytes = options.maxResponseBytes;
    this.signal = options.signal;
    this.#headers = Object.freeze({ ...options.headers });
    this.#body = options.body === null ? null : options.body.slice();
  }

  headers(): Readonly<Record<string, string>> {
    return Object.freeze({ ...this.#headers });
  }

  body(): Uint8Array | null {
    return this.#body === null ? null : this.#body.slice();
  }

  toJSON(): Readonly<Record<string, unknown>> {
    return Object.freeze({
      method: this.method,
      url: this.url,
      headerNames: Object.keys(this.#headers).sort(),
      bodyBytes: this.#body?.byteLength ?? null,
      timeoutMs: this.timeoutMs,
      maxResponseBytes: this.maxResponseBytes,
    });
  }
}

export class TransportResponse {
  readonly status: number;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: Uint8Array;

  constructor(status: number, headers: Readonly<Record<string, string>>, body: Uint8Array) {
    this.status = status;
    this.headers = Object.freeze({ ...headers });
    this.body = body.slice();
  }
}

export interface Transport {
  execute(request: TransportRequest): Promise<TransportResponse>;
  close?(): void;
}

export type FetchImplementation = (input: string | URL | Request, init?: RequestInit) => Promise<Response>;

export class FetchTransport implements Transport {
  readonly #fetch: FetchImplementation;

  constructor(fetchImplementation: FetchImplementation = globalThis.fetch) {
    if (typeof fetchImplementation !== "function") {
      throw new TransportError("a fetch implementation is required");
    }
    this.#fetch = fetchImplementation;
  }

  async execute(request: TransportRequest): Promise<TransportResponse> {
    if (request.signal?.aborted === true) {
      throw new RequestCancelledError("request was cancelled");
    }
    const controller = new AbortController();
    let abortKind: "cancelled" | "timeout" | null = null;
    const cancel = (): void => {
      if (abortKind === null) abortKind = "cancelled";
      controller.abort();
    };
    request.signal?.addEventListener("abort", cancel, { once: true });
    const timer = setTimeout(() => {
      if (abortKind === null) abortKind = "timeout";
      controller.abort();
    }, request.timeoutMs);
    try {
      const body = request.body();
      const init: RequestInit = {
        method: request.method,
        headers: request.headers(),
        redirect: "manual",
        signal: controller.signal,
      };
      if (body !== null) init.body = Uint8Array.from(body).buffer;
      const response = await this.#fetch(request.url, init);
      const bytes = await readBounded(response, request.maxResponseBytes);
      const headers: Record<string, string> = {};
      response.headers.forEach((value, key) => {
        headers[key.toLowerCase()] = value;
      });
      return new TransportResponse(response.status, headers, bytes);
    } catch (error: unknown) {
      if (abortKind === "cancelled") throw new RequestCancelledError("request was cancelled");
      if (abortKind === "timeout") throw new RequestTimeoutError("request deadline expired");
      if (error instanceof ResponseTooLargeError || error instanceof TransportError) throw error;
      throw new TransportError(`HTTP transport failed: ${errorName(error)}`);
    } finally {
      clearTimeout(timer);
      request.signal?.removeEventListener("abort", cancel);
    }
  }
}

async function readBounded(response: Response, maximum: number): Promise<Uint8Array> {
  const declared = response.headers.get("content-length");
  let declaredLength: number | null = null;
  if (declared !== null) {
    if (!/^(0|[1-9][0-9]*)$/u.test(declared)) {
      throw new TransportError("response content-length is invalid");
    }
    declaredLength = Number(declared);
    if (!Number.isSafeInteger(declaredLength)) {
      throw new TransportError("response content-length is invalid");
    }
    if (declaredLength > maximum) throw new ResponseTooLargeError(maximum);
  }
  if (response.body === null) {
    if (declaredLength !== null && declaredLength !== 0) {
      throw new TransportError("response ended before its declared content-length");
    }
    return new Uint8Array();
  }
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  try {
    for (;;) {
      const result = await reader.read();
      if (result.done) break;
      const chunk = result.value;
      if (chunk.byteLength === 0) continue;
      if (chunks.length >= MAX_RESPONSE_CHUNKS) {
        await reader.cancel();
        throw new TransportError("response has excessive chunk fragmentation");
      }
      if (chunk.byteLength > maximum - total) {
        await reader.cancel();
        throw new ResponseTooLargeError(maximum);
      }
      chunks.push(chunk);
      total += chunk.byteLength;
    }
  } finally {
    reader.releaseLock();
  }
  if (declaredLength !== null && declaredLength !== total) {
    throw new TransportError("response length does not match content-length");
  }
  const body = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return body;
}

function errorName(error: unknown): string {
  return error instanceof Error && error.name.length > 0 ? error.name : "UnknownError";
}
