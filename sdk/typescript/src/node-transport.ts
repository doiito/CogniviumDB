import https from "node:https";
import type { IncomingHttpHeaders, IncomingMessage } from "node:http";

import type { ClientConfig } from "./config.js";
import {
  RequestCancelledError,
  RequestTimeoutError,
  ResponseTooLargeError,
  TransportError,
} from "./errors.js";
import { tlsMaterial } from "./tls.js";
import { TransportResponse } from "./transport.js";
import type { Transport, TransportRequest } from "./transport.js";

const MAX_RESPONSE_CHUNKS = 1_048_576;

export class NodeHttpsTransport implements Transport {
  readonly #agent: https.Agent;
  readonly #serverName: string | undefined;
  #closed = false;

  constructor(config: ClientConfig) {
    const material = tlsMaterial(config);
    this.#serverName = material?.serverName;
    this.#agent = new https.Agent({
      keepAlive: true,
      maxSockets: 100,
      maxFreeSockets: 16,
      minVersion: "TLSv1.3",
      maxVersion: "TLSv1.3",
      ...(material?.ca === undefined ? {} : { ca: material.ca }),
      ...(material?.certificate === undefined
        ? {}
        : { cert: material.certificate, key: material.privateKey }),
    });
  }

  execute(request: TransportRequest): Promise<TransportResponse> {
    if (this.#closed) return Promise.reject(new TransportError("transport is closed"));
    if (request.signal?.aborted === true) {
      return Promise.reject(new RequestCancelledError("request was cancelled"));
    }
    return new Promise<TransportResponse>((resolve, reject) => {
      let settled = false;
      let abortKind: "cancelled" | "timeout" | null = null;
      const body = request.body();
      const headers: Record<string, string> = { ...request.headers() };
      if (body !== null) headers["content-length"] = String(body.byteLength);
      const finish = (error: Error | null, response?: TransportResponse): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        request.signal?.removeEventListener("abort", cancel);
        if (error !== null) reject(error);
        else if (response !== undefined) resolve(response);
      };
      const outgoing = https.request(request.url, {
        method: request.method,
        headers,
        agent: this.#agent,
        ...(this.#serverName === undefined ? {} : { servername: this.#serverName }),
      });
      const cancel = (): void => {
        if (abortKind === null) abortKind = "cancelled";
        outgoing.destroy();
      };
      const timer = setTimeout(() => {
        if (abortKind === null) abortKind = "timeout";
        outgoing.destroy();
      }, request.timeoutMs);
      request.signal?.addEventListener("abort", cancel, { once: true });
      outgoing.once("response", (incoming) => {
        readBounded(incoming, request.maxResponseBytes)
          .then((body) => finish(null, new TransportResponse(
            incoming.statusCode ?? 0,
            responseHeaders(incoming.headers),
            body,
          )))
          .catch((error: unknown) => {
            if (abortKind === "cancelled") finish(new RequestCancelledError("request was cancelled"));
            else if (abortKind === "timeout") finish(new RequestTimeoutError("request deadline expired"));
            else finish(asTransportError(error));
          });
      });
      outgoing.once("error", (error: Error) => {
        if (abortKind === "cancelled") finish(new RequestCancelledError("request was cancelled"));
        else if (abortKind === "timeout") finish(new RequestTimeoutError("request deadline expired"));
        else finish(new TransportError(`HTTP transport failed: ${error.name || "Error"}`));
      });
      if (body !== null) outgoing.write(body);
      outgoing.end();
    });
  }

  close(): void {
    if (!this.#closed) {
      this.#closed = true;
      this.#agent.destroy();
    }
  }
}

function readBounded(response: IncomingMessage, maximum: number): Promise<Uint8Array> {
  const declared = response.headers["content-length"];
  let declaredLength: number | null = null;
  if (declared !== undefined) {
    if (Array.isArray(declared) || !/^(0|[1-9][0-9]*)$/u.test(declared)) {
      response.destroy();
      return Promise.reject(new TransportError("response content-length is invalid"));
    }
    declaredLength = Number(declared);
    if (!Number.isSafeInteger(declaredLength)) {
      response.destroy();
      return Promise.reject(new TransportError("response content-length is invalid"));
    }
    if (declaredLength > maximum) {
      response.destroy();
      return Promise.reject(new ResponseTooLargeError(maximum));
    }
  }
  return new Promise<Uint8Array>((resolve, reject) => {
    const chunks: Buffer[] = [];
    let total = 0;
    let settled = false;
    const fail = (error: Error): void => {
      if (settled) return;
      settled = true;
      response.destroy();
      reject(error);
    };
    response.on("data", (value: Buffer | string) => {
      if (settled) return;
      const chunk = typeof value === "string" ? Buffer.from(value) : value;
      if (chunk.byteLength === 0) return;
      if (chunks.length >= MAX_RESPONSE_CHUNKS) {
        fail(new TransportError("response has excessive chunk fragmentation"));
        return;
      }
      if (chunk.byteLength > maximum - total) {
        fail(new ResponseTooLargeError(maximum));
        return;
      }
      chunks.push(chunk);
      total += chunk.byteLength;
    });
    response.once("aborted", () => fail(new TransportError("HTTP response was aborted")));
    response.once("error", () => fail(new TransportError("HTTP response failed")));
    response.once("end", () => {
      if (settled) return;
      if (declaredLength !== null && declaredLength !== total) {
        fail(new TransportError("response length does not match content-length"));
        return;
      }
      settled = true;
      resolve(new Uint8Array(Buffer.concat(chunks, total)));
    });
  });
}

function responseHeaders(input: IncomingHttpHeaders): Readonly<Record<string, string>> {
  const output: Record<string, string> = {};
  for (const [name, value] of Object.entries(input)) {
    if (value !== undefined) output[name.toLowerCase()] = Array.isArray(value) ? value.join(", ") : value;
  }
  return output;
}

function asTransportError(error: unknown): Error {
  if (error instanceof ResponseTooLargeError || error instanceof TransportError) return error;
  return new TransportError(`HTTP transport failed: ${error instanceof Error ? error.name : "UnknownError"}`);
}
