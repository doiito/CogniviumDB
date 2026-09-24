import assert from "node:assert/strict";
import test from "node:test";

import {
  Client,
  ClientConfig,
  FetchTransport,
  RequestCancelledError,
  RequestTimeoutError,
  ResponseTooLargeError,
  ServerError,
  TransportError,
} from "../src/index.js";

function config(maxResponseBytes = 4096): ClientConfig {
  return new ClientConfig({
    baseUrl: "http://127.0.0.1:8080",
    bearerToken: "secret-token",
    allowInsecureLoopback: true,
    maxResponseBytes,
    requestTimeoutMs: 50,
  });
}

const headers = { "content-type": "application/json", "x-cognivium-protocol-version": "1" };

test("fetch transport never follows redirects", async () => {
  let calls = 0;
  const transport = new FetchTransport((_input, init) => {
    calls += 1;
    assert.equal(init?.redirect, "manual");
    return Promise.resolve(
      Response.json(
        {
          code: "REDIRECT_REJECTED",
          retryable: false,
          message: "redirects disabled",
          trace_id: "fetch-test",
          details: {},
        },
        { status: 302, headers: { ...headers, location: "https://untrusted.example/" } },
      ),
    );
  });
  await assert.rejects(new Client(config(), { transport }).query({ cypher: "RETURN 1" }), ServerError);
  assert.equal(calls, 1);
});

test("fetch transport bounds unknown length and rejects malformed content-length", async () => {
  const oversized = new FetchTransport(() =>
    Promise.resolve(
      new Response(new ReadableStream({ start(controller) { controller.enqueue(new Uint8Array(10)); controller.close(); } }), {
        status: 200,
        headers,
      }),
    ),
  );
  await assert.rejects(
    new Client(config(8), { transport: oversized }).query({ cypher: "RETURN 1" }),
    ResponseTooLargeError,
  );

  const malformed = new FetchTransport(() =>
    Promise.resolve(new Response("{}", { headers: { ...headers, "content-length": "+2" } })),
  );
  await assert.rejects(
    new Client(config(), { transport: malformed }).query({ cypher: "RETURN 1" }),
    TransportError,
  );
});

test("fetch timeout and caller cancellation have stable classifications", async () => {
  const blocked = new FetchTransport((_input, init) =>
    new Promise<Response>((_resolve, reject) => {
      init?.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError")), {
        once: true,
      });
    }),
  );
  await assert.rejects(
    new Client(config(), { transport: blocked }).query({ cypher: "RETURN 1" }),
    RequestTimeoutError,
  );

  const controller = new AbortController();
  controller.abort();
  await assert.rejects(
    new Client(config(), { transport: blocked }).query(
      { cypher: "RETURN 1" },
      { signal: controller.signal },
    ),
    RequestCancelledError,
  );
});
