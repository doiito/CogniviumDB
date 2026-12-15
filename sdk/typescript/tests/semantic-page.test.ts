import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import test from "node:test";

import { Client, ClientConfig, InvalidRequestError, ProtocolError, TransportResponse,
  type SemanticDerivedPageRequest, type Transport, type TransportRequest } from "../src/index.js";

const encoder = new TextEncoder();

interface ValidPage {
  readonly continuation: string;
  readonly limit: number;
  readonly maximum_examined: number;
  readonly maximum_output_bytes: number;
  readonly deadline_ms: number;
  readonly path_and_query: string;
  readonly body: string;
}

interface Contract {
  readonly valid_derived: ValidPage & { readonly document_id: string };
  readonly valid_projection: ValidPage & { readonly projection_set_id: string };
  readonly invalid_responses: ReadonlyArray<{
    readonly kind: "derived" | "projection";
    readonly name: string;
    readonly body: string;
  }>;
}

class FakeTransport implements Transport {
  readonly requests: TransportRequest[] = [];

  constructor(readonly responses: TransportResponse[]) {}

  execute(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    const responseValue = this.responses.shift();
    if (responseValue === undefined) throw new Error("unexpected transport call");
    return Promise.resolve(responseValue);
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
  return JSON.parse(await readFile(resolve(process.cwd(), "../contract/v1-semantic-pages.json"), "utf8")) as Contract;
}

function common(value: ValidPage): Omit<SemanticDerivedPageRequest, "snapshotSeq"> {
  return {
    continuation: value.continuation,
    limit: value.limit,
    maximumExamined: value.maximum_examined,
    maximumOutputBytes: value.maximum_output_bytes,
    deadlineMs: value.deadline_ms,
  };
}

test("semantic derived page is one bounded exact authenticated GET", async () => {
  const fixture = await contract();
  const value = fixture.valid_derived;
  const transport = new FakeTransport([response(value.body)]);
  const page = await new Client(config(), { transport }).semanticDerivedPage(value.document_id, {
    ...common(value), snapshotSeq: 18446744073709551615n,
  });
  assert.equal(page.snapshotSeq, 18446744073709551615n);
  assert.equal(page.examined, 3);
  const statement = page.rows[0]?.statement as Readonly<Record<string, unknown>>;
  const future = statement.future as Readonly<Record<string, unknown>>;
  assert.equal(future.large, 9007199254740993n);
  assert.equal(future.ratio, 1.25);
  assert.ok(Object.isFrozen(page) && Object.isFrozen(page.rows) && Object.isFrozen(future));
  const sent = transport.requests[0];
  assert.ok(sent);
  assert.equal(new URL(sent.url).pathname + new URL(sent.url).search, value.path_and_query);
  assert.equal(sent.method, "GET");
  assert.equal(sent.body(), null);
  assert.equal(sent.maxResponseBytes, value.maximum_output_bytes);
});

test("projection row page preserves exact generation and unknown payload fields", async () => {
  const fixture = await contract();
  const value = fixture.valid_projection;
  const transport = new FakeTransport([response(value.body)]);
  const page = await new Client(config(), { transport }).projectionRowsPage(value.projection_set_id, {
    ...common(value), generation: 18446744073709551615n,
  });
  assert.equal(page.snapshotSeq, 18446744073709551615n);
  assert.equal(page.generation, 18446744073709551615n);
  const projected = page.rows[0]?.row as Readonly<Record<string, unknown>>;
  const future = projected.future as Readonly<Record<string, unknown>>;
  assert.equal(future.large, 9007199254740993n);
  assert.equal(future.ratio, 1.25);
  assert.equal(new URL(transport.requests[0]?.url ?? "").pathname +
    new URL(transport.requests[0]?.url ?? "").search, value.path_and_query);
});

test("semantic page requests fail closed before transport", async () => {
  const inherited = Object.create({ limit: 2 }) as SemanticDerivedPageRequest;
  const getter = Object.defineProperty({}, "limit", { enumerable: true, get: () => 2 });
  const invalid: unknown[] = [
    { snapshotSeq: 1 }, { snapshotSeq: -1n }, { generation: 0n }, { continuation: "" },
    { continuation: "bad=" }, { limit: 65 }, { maximumExamined: 65_537 },
    { maximumOutputBytes: 2047 }, { deadlineMs: 30_001 }, { future: true },
    inherited, getter, { [Symbol("private")]: true }, null,
  ];
  const transport = new FakeTransport([]);
  const client = new Client(config(), { transport });
  for (const item of invalid) {
    await assert.rejects(client.semanticDerivedPage("employee/a", item as SemanticDerivedPageRequest),
      InvalidRequestError);
  }
  await assert.rejects(client.projectionRowsPage("people/a", { generation: 0n }), InvalidRequestError);
  await assert.rejects(client.semanticDerivedPage("", {}), InvalidRequestError);
  await assert.rejects(client.semanticDerivedPage("\uD800", {}), InvalidRequestError);
  assert.equal(transport.requests.length, 0);
});

test("request bounds are snapshotted before the transport await", async () => {
  const fixture = await contract();
  const value = fixture.valid_derived;
  const mutable = { ...common(value), snapshotSeq: 18446744073709551615n };
  const transport = new FakeTransport([response(value.body)]);
  const pending = new Client(config(), { transport }).semanticDerivedPage(value.document_id, mutable);
  mutable.limit = 1;
  mutable.maximumOutputBytes = 2048;
  const page = await pending;
  assert.equal(page.rows.length, 1);
  assert.equal(transport.requests[0]?.maxResponseBytes, value.maximum_output_bytes);
});

test("invalid semantic envelopes and row visibility fail closed", async () => {
  const fixture = await contract();
  for (const item of fixture.invalid_responses) {
    const transport = new FakeTransport([response(item.body)]);
    const client = new Client(config(), { transport });
    const call = item.kind === "derived"
      ? client.semanticDerivedPage(fixture.valid_derived.document_id, common(fixture.valid_derived))
      : client.projectionRowsPage(fixture.valid_projection.projection_set_id,
        common(fixture.valid_projection));
    await assert.rejects(call, ProtocolError, item.name);
    assert.equal(transport.requests.length, 1, item.name);
  }
});

test("configured response cap remains stricter than semantic endpoint cap", async () => {
  const fixture = await contract();
  const transport = new FakeTransport([response(fixture.valid_derived.body)]);
  await new Client(config(2048), { transport }).semanticDerivedPage(
    fixture.valid_derived.document_id, common(fixture.valid_derived));
  assert.equal(transport.requests[0]?.maxResponseBytes, 2048);
});
