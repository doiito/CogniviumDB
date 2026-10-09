import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";

import { Client, ClientConfig, FetchTransport, InvalidRequestError, ProtocolError,
  RequestCancelledError, ResponseTooLargeError, ServerError, TransportResponse,
  type Transport, type TransportRequest, type RetentionGenerationsRequest } from "../src/index.js";
import { encodeExactJson, parseExactJson } from "../src/exact-json.js";
import { generationsEndpoint, parseHealth, parseMetadata, parsePage } from "../src/retention.js";

const encoder = new TextEncoder();
const bytes = readFileSync(new URL("../../../contract/v1-retention-read.json", import.meta.url));
const corpus = (): Record<string, unknown> => parseExactJson(bytes) as Record<string, unknown>;
const max = 18446744073709551615n;
const config = (maximum = 16 * 1024 * 1024): ClientConfig => new ClientConfig({
  baseUrl: "http://127.0.0.1:8080", bearerToken: "secret-token", allowInsecureLoopback: true,
  maxResponseBytes: maximum,
});
function response(value: unknown, status = 200): TransportResponse {
  return raw(encodeExactJson(value), status);
}
function raw(text: string, status = 200): TransportResponse {
  return new TransportResponse(status, { "content-type": "application/json", "x-cognivium-protocol-version": "1" }, encoder.encode(text));
}
class FakeTransport implements Transport {
  readonly requests: TransportRequest[] = [];
  constructor(readonly responses: TransportResponse[]) {}
  execute(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    const result = this.responses.shift();
    if (result === undefined) throw new Error("unexpected request");
    return Promise.resolve(result);
  }
}

test("shared exact u64 models, GET paths and bounds", async () => {
  const fixture = corpus();
  const transport = new FakeTransport([response(fixture.metadata), response(fixture.health)]);
  const client = new Client(config(), { transport });
  const metadata = await client.retentionGeneration(max);
  assert.equal(metadata.generation, max);
  assert.equal(metadata.targetSeq, max);
  assert.equal((await client.retentionHealth()).providerConfigBytes, max);
  assert.ok(Object.isFrozen(metadata));
  const paths = fixture.endpoints as Array<{ path_and_query: string }>;
  assert.equal(generationsEndpoint({}).pathAndQuery, paths[0]?.path_and_query);
  for (const [i, request] of transport.requests.entries()) {
    const url = new URL(request.url);
    assert.equal(url.pathname + url.search, paths[i + 1]?.path_and_query);
    assert.equal(request.maxResponseBytes, 2048);
    assert.equal(request.method, "GET");
    assert.equal(request.body(), null);
    assert.equal(request.headers()["idempotency-key"], undefined);
  }
});

test("empty filtered page returns exact opaque continuation and can finish", async () => {
  const transport = new FakeTransport([response(corpus().empty_filtered_page), raw(`{"rows":[],"revision":${max},"examined":0,"continuation":null}`)]);
  const client = new Client(config(), { transport });
  const page = await client.retentionGenerations({ state: "retired", maximumExamined: 1 });
  assert.equal(page.rows.length, 0);
  assert.equal(page.revision, max);
  assert.ok(page.continuation);
  const token = parseExactJson(encoder.encode(page.continuation)) as Record<string, unknown>;
  assert.equal(token.revision, max);
  const next = await client.retentionGenerations({ state: "retired", continuation: page.continuation });
  assert.equal(next.continuation, null);
  assert.equal(new URL(transport.requests[1]?.url ?? "").searchParams.get("continuation"), page.continuation);
  assert.ok(Object.isFrozen(page.rows));
});

test("bad requests and unsafe generations fail before any transport call", async () => {
  const transport = new FakeTransport([]);
  const client = new Client(config(), { transport });
  for (const request of [
    { limit: 0 }, { limit: 257 }, { limit: true }, { limit: null }, { maximumExamined: 4097 },
    { maximumOutputBytes: 2047 }, { maximumOutputBytes: 131073 }, { deadlineMs: 0 }, { deadlineMs: null },
    { state: "unknown" }, { state: null }, { continuation: "{}" }, { continuation: " ".repeat(513) }, { private: 1 },
  ]) await assert.rejects(client.retentionGenerations(request as RetentionGenerationsRequest), InvalidRequestError);
  for (const id of [0n, max + 1n, -1, Number.MAX_SAFE_INTEGER + 1, "01", "1/2", "18446744073709551616"]) {
    await assert.rejects(client.retentionGeneration(id), InvalidRequestError);
  }
  await assert.rejects(client.retentionHealth({ deadlineMs: 30001 }), InvalidRequestError);
  assert.equal(transport.requests.length, 0);
});

test("safe numbers and canonical strings are accepted without truncation", async () => {
  const transport = new FakeTransport([response(corpus().metadata)]);
  const metadata = await new Client(config(), { transport }).retentionGeneration(max.toString());
  assert.equal(metadata.generation, max);
  const input = corpus().metadata as Record<string, unknown>;
  input.generation = 1n;
  assert.equal((await new Client(config(), { transport: new FakeTransport([response(input)]) }).retentionGeneration(1)).generation, 1n);
});

test("integer lexer rejects malformed, duplicate, excessive and non-integer JSON", () => {
  for (const text of [
    '{"a":1,"a":2}', '{"a":1,"\\u0061":2}', "-0", "1.0", "1e2", "01", "[1,]", "true false",
    "18446744073709551616", "[".repeat(17) + "0" + "]".repeat(17), "[" + "0,".repeat(16384) + "0]",
    '"unclosed', '{"x":"bad\\q"}', "\ufeff0",
  ]) assert.throws(() => parseExactJson(encoder.encode(text)), ProtocolError);
  assert.throws(() => parseExactJson(Uint8Array.from([255])), ProtocolError);
  assert.equal(parseExactJson(encoder.encode(max.toString())), max);
  assert.equal(parseExactJson(encoder.encode('"18446744073709551615"')), max.toString());
  const escaped = { key: 'x"\\\n{}', value: max };
  assert.deepEqual(Object.entries(parseExactJson(encoder.encode(encodeExactJson(escaped))) as object), Object.entries(escaped));
});

test("metadata and health are closed and cannot confuse strings with integers", () => {
  for (const [field, value] of [["generation", 0n], ["generation", true], ["target_seq", max.toString()],
    ["state", null], ["has_failure", 1n], ["artifact_bytes", -1n], ["private", "x"]] as const) {
    assert.throws(() => parseMetadata({ ...(corpus().metadata as object), [field]: value }), ProtocolError);
  }
  assert.throws(() => parseMetadata(corpus().metadata, 1n), ProtocolError);
  assert.throws(() => parseHealth({ ...(corpus().health as object), runtime_phase: "unknown" }), ProtocolError);
});

test("cursor version, arrays, revision, state and progress are enforced", () => {
  for (const mutation of ["revision", "state", "version", "position", "epoch", "authentication", "work", "fields"]) {
    const page = corpus().empty_filtered_page as Record<string, unknown>;
    const token = page.continuation as Record<string, unknown>;
    if (mutation === "revision") token.revision = max - 1n;
    else if (mutation === "state") token.state = null;
    else if (mutation === "version") token.version = 2n;
    else if (mutation === "position") token.after_generation = 0n;
    else if (mutation === "epoch") token.catalog_epoch = [1n];
    else if (mutation === "authentication") token.authentication = [1n];
    else if (mutation === "work") page.examined = 0n;
    else page.private = true;
    assert.throws(() => parsePage(page, { state: "retired" }), ProtocolError);
  }
});

test("row ordering, work budget and catalog identity cannot change", () => {
  const metadata = { ...(corpus().metadata as object), generation: 1n };
  for (const [rows, examined] of [[[metadata, metadata], 2n], [[metadata], 0n], [[metadata], 257n]] as const) {
    assert.throws(() => parsePage({ rows, examined, revision: max, continuation: null }, {}), ProtocolError);
  }
  const first = parsePage(corpus().empty_filtered_page, { state: "retired" });
  assert.ok(first.continuation);
  const request = { state: "retired" as const, continuation: first.continuation };
  for (const mutation of ["epoch", "revision", "position"]) {
    const page = corpus().empty_filtered_page as Record<string, unknown>;
    const token = page.continuation as Record<string, unknown>;
    token.after_generation = mutation === "position" ? 7n : 8n;
    if (mutation === "epoch") token.catalog_epoch = Array<bigint>(16).fill(2n);
    if (mutation === "revision") page.revision = token.revision = max - 1n;
    assert.throws(() => parsePage(page, request), ProtocolError);
  }
});

test("custom transport cannot exceed operation or config byte bound before decoding", async () => {
  for (const status of [200, 409]) {
    const transport = new FakeTransport([new TransportResponse(status, {}, new Uint8Array(2049))]);
    await assert.rejects(new Client(config(), { transport }).retentionHealth(), ResponseTooLargeError);
    assert.equal(transport.requests[0]?.maxResponseBytes, 2048);
  }
  const transport = new FakeTransport([response(corpus().health)]);
  await assert.rejects(new Client(config(32), { transport }).retentionHealth(), ResponseTooLargeError);
  assert.equal(transport.requests[0]?.maxResponseBytes, 32);
});

test("server errors are not retried, closure and abort are respected", async () => {
  const transport = new FakeTransport([response(corpus().cursor_error, 409)]);
  const client = new Client(config(), { transport });
  await assert.rejects(client.retentionHealth(), (error: unknown) => error instanceof ServerError && error.code === "RETENTION_CATALOG_CURSOR" && !error.retryable);
  assert.equal(transport.requests.length, 1);
  client.close();
  await assert.rejects(client.retentionHealth(), InvalidRequestError);
  const controller = new AbortController();
  controller.abort();
  const cancelled = new Client(config(), { transport: new FetchTransport(() => Promise.reject(new Error("must not fetch"))) });
  await assert.rejects(cancelled.retentionHealth({}, { signal: controller.signal }), RequestCancelledError);
});

test("maximum legal page remains within structural limits with exact integer values", async () => {
  const rows = Array.from({ length: 256 }, (_, index) => ({ ...(corpus().metadata as object), generation: BigInt(index + 1) }));
  const transport = new FakeTransport([response({ rows, revision: max, examined: 4096n, continuation: null })]);
  const page = await new Client(config(), { transport }).retentionGenerations({ limit: 256, maximumExamined: 4096, maximumOutputBytes: 131072 });
  assert.equal(page.rows.length, 256);
  assert.equal(page.rows[255]?.targetSeq, max);
  assert.equal(transport.requests[0]?.maxResponseBytes, 131072);
  assert.throws(() => parseExactJson(encoder.encode("[".repeat(17) + "]".repeat(17))), ProtocolError);
});
