import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import test from "node:test";

import { Client, ClientConfig, InvalidRequestError, ProtocolError, TransportResponse,
  type SchemaCatalogKind, type SchemaPageRequest, type Transport, type TransportRequest } from "../src/index.js";

const encoder = new TextEncoder();

interface Contract {
  readonly valid_context: {
    readonly continuation: string;
    readonly limit: number;
    readonly maximum_output_bytes: number;
    readonly deadline_ms: number;
    readonly path_and_query: string;
    readonly body: string;
  };
  readonly invalid_responses: ReadonlyArray<{
    readonly name: string;
    readonly body: string;
  }>;
}

class FakeTransport implements Transport {
  readonly requests: TransportRequest[] = [];

  constructor(readonly responses: TransportResponse[]) {}

  execute(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    const response = this.responses.shift();
    if (response === undefined) throw new Error("unexpected transport call");
    return Promise.resolve(response);
  }
}

function config(maxResponseBytes = 16 * 1024 * 1024): ClientConfig {
  return new ClientConfig({
    baseUrl: "http://127.0.0.1:8080",
    bearerToken: "secret-token",
    allowInsecureLoopback: true,
    maxResponseBytes,
  });
}

function response(body: string): TransportResponse {
  return new TransportResponse(200, {
    "content-type": "application/json",
    "x-cognivium-protocol-version": "1",
  }, encoder.encode(body));
}

async function contract(): Promise<Contract> {
  return JSON.parse(await readFile(resolve(process.cwd(), "../contract/v1-schema-pages.json"), "utf8")) as Contract;
}

function request(value: Contract): SchemaPageRequest {
  return {
    continuation: value.valid_context.continuation,
    limit: value.valid_context.limit,
    maximumOutputBytes: value.valid_context.maximum_output_bytes,
    deadlineMs: value.valid_context.deadline_ms,
  };
}

test("schema page is one bounded authenticated GET with exact general JSON", async () => {
  const fixture = await contract();
  const transport = new FakeTransport([response(fixture.valid_context.body)]);
  const client = new Client(config(), { transport });
  const page = await client.contextPage(request(fixture));
  assert.equal(page.revision, 18446744073709551615n);
  assert.equal(page.examined, 2);
  assert.equal(page.continuation, "Ab_-09");
  const future = page.rows[0]?.future as Readonly<Record<string, unknown>>;
  assert.equal(future.large, 9007199254740993n);
  assert.equal(future.ratio, 1.25);
  assert.ok(Object.isFrozen(page) && Object.isFrozen(page.rows) && Object.isFrozen(future));
  assert.equal(transport.requests.length, 1);
  const sent = transport.requests[0];
  assert.ok(sent);
  assert.equal(new URL(sent.url).pathname + new URL(sent.url).search, fixture.valid_context.path_and_query);
  assert.equal(sent.method, "GET");
  assert.equal(sent.body(), null);
  assert.equal(sent.maxResponseBytes, fixture.valid_context.maximum_output_bytes);
  assert.equal(sent.headers()["idempotency-key"], undefined);
});

test("all four catalog kinds validate their own ordered identity", async () => {
  const cases: ReadonlyArray<readonly [SchemaCatalogKind, string, string]> = [
    ["context", "content_hash", "a"],
    ["shape_set", "shape_set_id", "shape-a"],
    ["ontology", "ontology_id", "ontology-a"],
    ["projection_set", "projection_set_id", "projection-a"],
  ];
  for (const [kind, field, identity] of cases) {
    const generation = kind === "context" ? "" : ",\"generation\":1";
    const body = `{"rows":[{"${field}":"${identity}"${generation}}],"revision":1,"examined":1,"continuation":null}`;
    const transport = new FakeTransport([response(body)]);
    const page = await new Client(config(), { transport }).schemaPage(kind, { maximumOutputBytes: 2048 });
    assert.equal(page.rows[0]?.[field], identity);
  }
});

test("invalid requests and kinds fail before transport", async () => {
  const inherited = Object.create({ limit: 2 }) as SchemaPageRequest;
  const getter = Object.defineProperty({}, "limit", { enumerable: true, get: () => 2 });
  const symbol = { [Symbol("private")]: true };
  const invalid: unknown[] = [
    { continuation: "" },
    { continuation: "not+padded=" },
    { limit: 0 },
    { limit: 65 },
    { limit: true },
    { maximumOutputBytes: 2047 },
    { maximumOutputBytes: 16 * 1024 * 1024 + 1 },
    { deadlineMs: 0 },
    { deadlineMs: 30001 },
    { future: true },
    inherited,
    getter,
    symbol,
    null,
  ];
  const transport = new FakeTransport([]);
  const client = new Client(config(), { transport });
  for (const item of invalid) {
    await assert.rejects(client.contextPage(item as SchemaPageRequest), InvalidRequestError);
  }
  await assert.rejects(client.schemaPage("future" as SchemaCatalogKind), InvalidRequestError);
  assert.equal(transport.requests.length, 0);
});

test("request values are snapshotted before the transport await", async () => {
  const fixture = await contract();
  const mutable = {
    continuation: fixture.valid_context.continuation,
    limit: fixture.valid_context.limit,
    maximumOutputBytes: fixture.valid_context.maximum_output_bytes,
    deadlineMs: fixture.valid_context.deadline_ms,
  };
  const transport = new FakeTransport([response(fixture.valid_context.body)]);
  const pending = new Client(config(), { transport }).contextPage(mutable);
  mutable.limit = 1;
  mutable.maximumOutputBytes = 2048;
  const page = await pending;
  assert.equal(page.rows.length, 2);
  assert.equal(transport.requests[0]?.maxResponseBytes, fixture.valid_context.maximum_output_bytes);
});

test("duplicate, closed envelope, ordering, cursor and exact u64 violations fail closed", async () => {
  const fixture = await contract();
  for (const item of fixture.invalid_responses) {
    const transport = new FakeTransport([response(item.body)]);
    await assert.rejects(new Client(config(), { transport }).contextPage(request(fixture)), ProtocolError);
    assert.equal(transport.requests.length, 1, item.name);
  }
  const nonFinite = "{\"rows\":[{\"content_hash\":\"a\",\"future\":NaN}],\"revision\":1,\"examined\":1,\"continuation\":null}";
  await assert.rejects(new Client(config(), { transport: new FakeTransport([response(nonFinite)]) })
    .contextPage({ maximumOutputBytes: 2048 }), ProtocolError);
  const fractionalGeneration = "{\"rows\":[{\"shape_set_id\":\"a\",\"generation\":1.5}],\"revision\":1,\"examined\":1,\"continuation\":null}";
  await assert.rejects(new Client(config(), { transport: new FakeTransport([response(fractionalGeneration)]) })
    .shapeSetPage({ maximumOutputBytes: 2048 }), ProtocolError);
});

test("configured response cap remains stricter than the endpoint cap", async () => {
  const fixture = await contract();
  const transport = new FakeTransport([response(fixture.valid_context.body)]);
  const client = new Client(config(2048), { transport });
  await client.contextPage(request(fixture));
  assert.equal(transport.requests[0]?.maxResponseBytes, 2048);
});
