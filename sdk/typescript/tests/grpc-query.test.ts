import assert from "node:assert/strict";
import type { IncomingHttpHeaders, IncomingHttpStatusHeader } from "node:http2";
import test from "node:test";

import {
  ClientConfig,
  ConfigurationError,
  GrpcQueryClient,
  GrpcServerError,
  InvalidRequestError,
  ProtocolError,
  RequestCancelledError,
  RequestTimeoutError,
} from "../src/index.js";
import {
  prepareGrpcStream,
  raiseGrpcTerminalStatus,
  validateGrpcResponseHeaders,
} from "../src/grpc-query.js";

type ResponseHeaders = IncomingHttpHeaders & IncomingHttpStatusHeader;

function config(options: { readonly maxRequestBytes?: number } = {}): ClientConfig {
  return new ClientConfig({
    baseUrl: "https://db.example:8443",
    bearerToken: "secret-token",
    requestTimeoutMs: 30_000,
    ...options,
  });
}

function response(
  overrides: Readonly<Record<string, string | number | readonly string[] | undefined>> = {},
): ResponseHeaders {
  return {
    ":status": 200,
    "content-type": "application/grpc+proto",
    ...overrides,
  } as unknown as ResponseHeaders;
}

test("gRPC request metadata and options are fixed and bounded", () => {
  const prepared = prepareGrpcStream(
    config(),
    { deadline_ms: 30_000, cypher: "RETURN 1" },
    {
      purpose: "research",
      workspace: "space-a",
      pageRows: 7,
      execution: "streaming",
      maxPages: 8,
      maxRows: 9,
      maxStreamBytes: 4096,
      totalTimeoutMs: 1234,
    },
  );
  assert.deepEqual(prepared.headers, {
    ":method": "POST",
    ":path": "/cognivium.query.v1.QueryService/StreamPages",
    ":scheme": "https",
    "content-type": "application/grpc+proto",
    te: "trailers",
    authorization: "Bearer secret-token",
    "grpc-encoding": "identity",
    "grpc-timeout": "1234m",
    "user-agent": "cognivium-typescript/0.1.0",
    "x-cognivium-purpose": "research",
    "x-cognivium-workspace": "space-a",
  });
  assert.equal(prepared.frame[0], 0);
  assert.equal(prepared.frame.readUInt32BE(1), prepared.frame.byteLength - 5);
  assert.equal(prepared.maxPages, 8);
  assert.equal(prepared.maxRows, 9);
});

test("gRPC request validation fails before HTTP/2 transport", () => {
  const clientConfig = config({ maxRequestBytes: 16 });
  assert.throws(() => new GrpcQueryClient(clientConfig), ConfigurationError);
  assert.throws(
    () => prepareGrpcStream(clientConfig, { cypher: "RETURN a very long query" }, {}),
    /configured 16-byte limit/u,
  );
  for (const options of [
    { execution: "invalid" as never },
    { purpose: " leading" },
    { workspace: "trailing " },
    { totalTimeoutMs: 30_001 },
    { maxStreamBytes: 0 },
  ]) {
    assert.throws(() => prepareGrpcStream(config(), { cypher: "RETURN 1" }, options), InvalidRequestError);
  }
  assert.throws(() => prepareGrpcStream(config(), { value: Number.NaN }, {}), InvalidRequestError);
  const controller = new AbortController();
  controller.abort();
  assert.throws(
    () => prepareGrpcStream(config(), { cypher: "RETURN 1" }, { signal: controller.signal }),
    RequestCancelledError,
  );
});

test("gRPC response headers and terminal status are canonical", () => {
  assert.doesNotThrow(() => validateGrpcResponseHeaders(response()));
  assert.doesNotThrow(() => validateGrpcResponseHeaders(response({ "content-type": "application/grpc" })));
  assert.doesNotThrow(() => raiseGrpcTerminalStatus(response(), { "grpc-status": "0" }));
  for (const headers of [
    response({ ":status": 503 }),
    response({ "content-type": "application/json" }),
    response({ "grpc-encoding": "gzip" }),
  ]) {
    assert.throws(() => validateGrpcResponseHeaders(headers), ProtocolError);
  }
  assert.throws(() => raiseGrpcTerminalStatus(response(), null), ProtocolError);
  assert.throws(
    () => raiseGrpcTerminalStatus(response({ "grpc-status": "0" }), { "grpc-status": "0" }),
    ProtocolError,
  );
});

test("gRPC server errors are low-cardinality and discard diagnostics", () => {
  assert.throws(
    () => raiseGrpcTerminalStatus(response(), {
      "grpc-status": "8",
      "grpc-message": "QUERY_RESULT_MEMORY",
    }),
    (error: unknown) => {
      assert.ok(error instanceof GrpcServerError);
      assert.equal(error.status, "RESOURCE_EXHAUSTED");
      assert.equal(error.retryable, true);
      assert.equal(error.resourceCode, "QUERY_RESULT_MEMORY");
      return true;
    },
  );
  const secret = "internal-secret-diagnostic";
  assert.throws(
    () => raiseGrpcTerminalStatus(response(), { "grpc-status": "14", "grpc-message": secret }),
    (error: unknown) => {
      assert.ok(error instanceof GrpcServerError);
      assert.equal(error.status, "UNAVAILABLE");
      assert.equal(error.resourceCode, null);
      assert.doesNotMatch(error.message, new RegExp(secret, "u"));
      return true;
    },
  );
  assert.throws(
    () => raiseGrpcTerminalStatus(response(), { "grpc-status": "1" }),
    RequestCancelledError,
  );
  assert.throws(
    () => raiseGrpcTerminalStatus(response(), { "grpc-status": "4" }),
    RequestTimeoutError,
  );
});
