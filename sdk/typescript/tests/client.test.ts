import assert from "node:assert/strict";
import test from "node:test";

import type {
  TransportRequest} from "../src/index.js";
import {
  Client,
  ClientConfig,
  InvalidRequestError,
  ProtocolError,
  RequestTooLargeError,
  ServerError,
  TransportResponse,
  type Transport,
} from "../src/index.js";
import { approvedRequestOptions } from "../src/core.js";
import { QUERY, releaseDeletionHold } from "../src/endpoints.js";

const encoder = new TextEncoder();

function config(maxRequestBytes = 16 * 1024 * 1024): ClientConfig {
  return new ClientConfig({
    baseUrl: "http://127.0.0.1:8080",
    bearerToken: "secret-token",
    allowInsecureLoopback: true,
    maxRequestBytes,
  });
}

function jsonResponse(value: unknown, status = 200): TransportResponse {
  return new TransportResponse(
    status,
    {
      "content-type": "application/json; charset=utf-8",
      "x-cognivium-protocol-version": "1",
      "x-request-id": "request-1",
    },
    encoder.encode(JSON.stringify(value)),
  );
}

function retrievalBundle(withFact = false): Record<string, unknown> {
  const claim = {
    id: "claim-1",
    tenant_id: "tenant-a",
    subject: "entity:a",
    predicate: "status",
    object: { type: "string", value: "healthy" },
    status: "verified",
    valid_from: 0,
    valid_to: null,
    system_from: 7,
    system_to: null,
    evidence_ids: ["evidence-1"],
    confidence: 0.99,
    text: "healthy",
    embedding: [1, 0],
    observation_id: "observation-1",
    attributes: { region: "east" },
    superseded_by: null,
  };
  return {
    snapshot_seq: 7,
    valid_time: 1,
    facts: withFact
      ? [{ claim, score: 0.75, channels: ["learned_sparse"] }]
      : [],
    evidence: [],
    conflicts: [],
    conflict_relations: [],
    missing_evidence: [],
    truncated: false,
    degradation: ["fixture degradation"],
    trace: {
      trace_id: "trace-1",
      snapshot_seq: 7,
      text_candidates: 1,
      vector_candidates: 0,
      sparse_candidates: 1,
      expanded_candidates: 1,
      filtered_candidates: 1,
      elapsed_micros: 42,
      text_index_generation: 2,
      vector_index_generation: 3,
      sparse_index_generation: 4,
      sparse_index_watermark: 7,
      graph_index_generation: 5,
      graph_access_operator: "paged_csr",
      graph_adjacency_visits: 6,
      index_degradation_reason: "fixture degradation",
    },
    future_field: { preserved: true },
  };
}

class FakeTransport implements Transport {
  readonly requests: TransportRequest[] = [];
  constructor(readonly responses: TransportResponse[]) {}
  execute(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    const response = this.responses.shift();
    if (response === undefined) throw new Error("missing fake response");
    return Promise.resolve(response);
  }
}

test("client enforces headers, canonical JSON, redaction and lifecycle", async () => {
  const transport = new FakeTransport([jsonResponse({ commitSeq: 1 })]);
  const client = new Client(config(), { transport });
  assert.deepEqual(
    await client.ingest({ subject: "entity:a" }, { idempotencyKey: "ingest-1", timeoutMs: 1000 }),
    { commitSeq: 1 },
  );
  const request = transport.requests[0];
  assert.ok(request);
  assert.equal(request.headers().authorization, "Bearer secret-token");
  assert.equal(request.headers()["idempotency-key"], "ingest-1");
  assert.doesNotMatch(JSON.stringify(request), /secret-token|entity:a/u);
  client.close();
  await assert.rejects(client.query({ cypher: "RETURN 1" }), InvalidRequestError);

  const small = new Client(config(8), { transport: new FakeTransport([]) });
  await assert.rejects(small.query({ cypher: "RETURN 1" }), RequestTooLargeError);
  await assert.rejects(
    new Client(config(), { transport: new FakeTransport([]) }).query({ value: Number.NaN }),
    InvalidRequestError,
  );
});

test("governance credentials share bounds, remain private and fail before transport", async () => {
  const maximum = "a".repeat(16 * 1024);
  const transport = new FakeTransport([jsonResponse({ held: false })]);
  const client = new Client(new ClientConfig({
    baseUrl: "http://127.0.0.1:8080",
    bearerToken: maximum,
    allowInsecureLoopback: true,
  }), { transport });
  assert.deepEqual(
    await client.releaseDeletionHold(
      "deletion:1:a",
      { reason: "complete" },
      { approvalBearerToken: maximum },
    ),
    { held: false },
  );
  const sent = transport.requests[0];
  assert.ok(sent);
  assert.equal(sent.headers().authorization, `Bearer ${maximum}`);
  assert.equal(sent.headers()["x-cognivium-approval-authorization"], `Bearer ${maximum}`);
  assert.equal(JSON.stringify(sent).includes(maximum), false);

  const options = approvedRequestOptions("approval-token");
  assert.doesNotMatch(JSON.stringify(options), /approval-token/u);
  const rejected = new FakeTransport([]);
  const invalid = new Client(config(), { transport: rejected });
  await assert.rejects(
    invalid.execute(
      releaseDeletionHold("deletion:1:a"),
      { reason: "complete" },
      approvedRequestOptions("approval=token"),
    ),
    InvalidRequestError,
  );
  await assert.rejects(
    invalid.execute(QUERY, { cypher: "RETURN 1" }, options),
    InvalidRequestError,
  );
  assert.equal(rejected.requests.length, 0);
});

test("deletion record helper is a plain authenticated read", async () => {
  const transport = new FakeTransport([jsonResponse({ revision: 7, hold: null })]);
  const client = new Client(config(), { transport });
  assert.deepEqual(await client.getDeletionRecord("deletion:1:a"), { revision: 7, hold: null });
  const sent = transport.requests[0];
  assert.ok(sent);
  assert.equal(sent.method, "GET");
  assert.match(sent.url, /\/v1\/resources\/deletions\/deletion:1:a$/u);
  assert.equal(sent.headers()["x-cognivium-approval-authorization"], undefined);
});

test("memory TTL reaper requires and sends an idempotency key", async () => {
  const transport = new FakeTransport([jsonResponse({"batch_id":"batch-1","request_digest":"request-digest","candidate_digest":"candidate-digest","cutoff":100,"scanned":2,"reaped":1,"concurrent_skips":1,"commit_seq":10,"last_commit_seq":10,"next_after":{"expires_at":100,"memory_id":"memory-1"},"deadline_exhausted":false,"idempotent_replay":false})]);
  const client = new Client(config(), { transport });
  assert.deepEqual(
    (await client.reapExpiredMemories(
      { cutoff: 123, max_items: 2, deadline_ms: 1000 },
      { idempotencyKey: "ttl-batch-7" },
    )).raw,
    {"batch_id":"batch-1","request_digest":"request-digest","candidate_digest":"candidate-digest","cutoff":100,"scanned":2,"reaped":1,"concurrent_skips":1,"commit_seq":10,"last_commit_seq":10,"next_after":{"expires_at":100,"memory_id":"memory-1"},"deadline_exhausted":false,"idempotent_replay":false},
  );
  const request = transport.requests[0];
  assert.ok(request);
  assert.match(request.url, /\/v1\/memories\/maintenance\/reap-expired$/u);
  assert.equal(request.headers()["idempotency-key"], "ttl-batch-7");
  const body = request.body();
  assert.ok(body);
  assert.deepEqual(JSON.parse(new TextDecoder().decode(body)), {
    cutoff: 123,
    max_items: 2,
    deadline_ms: 1000,
  });

  await assert.rejects(
    client.reapExpiredMemories({ max_items: 1 }, { idempotencyKey: "" }),
    InvalidRequestError,
  );
});

test("server error preserves unknown fields without rendering its message", async () => {
  const transport = new FakeTransport([
    jsonResponse(
      {
        code: "STORAGE_BACKPRESSURE",
        retryable: true,
        message: "sensitive detail",
        trace_id: "trace-1",
        details: { class: "interactive" },
        future_field: "preserved",
      },
      503,
    ),
  ]);
  const client = new Client(config(), { transport });
  await assert.rejects(client.query({ cypher: "RETURN 1" }), (error: unknown) => {
    assert.ok(error instanceof ServerError);
    assert.equal(error.raw.future_field, "preserved");
    assert.doesNotMatch(error.message, /sensitive detail|preserved/u);
    return true;
  });
});

test("query iterator is bounded and only sends the opaque continuation", async () => {
  const continuation = "00000000-0000-0000-0000-000000000001";
  const transport = new FakeTransport([
    jsonResponse({ rows: [{ id: "a" }], continuation, complete: false }),
    jsonResponse({ rows: [{ id: "b" }], continuation: null, complete: true }),
  ]);
  const rows: unknown[] = [];
  for await (const row of new Client(config(), { transport }).iterateQueryRows(
    { cypher: "MATCH (c:Claim) RETURN c.id LIMIT 2" },
    { pageRows: 1, maxPages: 2, maxRows: 2 },
  )) rows.push(row);
  assert.deepEqual(rows, [{ id: "a" }, { id: "b" }]);
  const secondBody = transport.requests[1]?.body();
  assert.ok(secondBody);
  const second = JSON.parse(new TextDecoder().decode(secondBody)) as unknown;
  assert.deepEqual(second, { continuation });

  const repeated = new FakeTransport([
    jsonResponse({ rows: [], continuation, complete: false }),
    jsonResponse({ rows: [], continuation, complete: false }),
  ]);
  await assert.rejects(async () => {
    for await (const _row of new Client(config(), { transport: repeated }).iterateQueryRows(
      { cypher: "RETURN 1" },
      { maxPages: 2 },
    )) {
      // no rows
    }
  }, ProtocolError);
});

test("semantic export validates media and proof headers", async () => {
  const body = encoder.encode("<urn:a> <urn:b> <urn:c> .\n");
  const headers = {
    "content-type": "application/n-quads",
    "content-length": String(body.byteLength),
    "x-cognivium-protocol-version": "1",
    "x-cognivium-export-profile": "safe-v1",
    "x-cognivium-dataset-digest": "blake3:dataset",
    "x-cognivium-content-digest": "blake3:content",
    "x-cognivium-context-hash": "blake3:context",
    "x-cognivium-document-version": "2",
    "x-cognivium-snapshot-seq": "7",
    "x-cognivium-context-generation": "3",
  };
  const transport = new FakeTransport([new TransportResponse(200, headers, body)]);
  const exported = await new Client(config(), { transport }).semanticExport("document/a", {
    format: "n_quads",
  });
  assert.equal(exported.snapshotSeq, 7);
  assert.match(transport.requests[0]?.url ?? "", /document%2Fa/u);
});

test("GraphRAG returns typed sparse provenance and rejects malformed shapes", async () => {
  const transport = new FakeTransport([jsonResponse(retrievalBundle(true))]);
  const bundle = await new Client(config(), { transport }).graphRag({
    query: "healthy", maxCandidates: 25, maxIndexWork: 4096,
  });
  const sentBody = transport.requests[0]?.body();
  assert.ok(sentBody);
  const sent = JSON.parse(new TextDecoder().decode(sentBody)) as Record<string, unknown>;
  assert.equal(sent.max_candidates, 25);
  assert.equal(sent.max_index_work, 4096);
  assert.equal(bundle.facts[0]?.claim.object.value, "healthy");
  assert.deepEqual(bundle.facts[0]?.channels, ["learned_sparse"]);
  assert.equal(bundle.trace.sparseCandidates, 1);
  assert.equal(bundle.trace.sparseIndexGeneration, 4);
  assert.equal(bundle.trace.sparseIndexWatermark, 7);
  assert.deepEqual(bundle.raw.future_field, { preserved: true });

  const malformed = retrievalBundle();
  const trace = malformed.trace as Record<string, unknown>;
  malformed.trace = { ...trace, snapshot_seq: true };
  await assert.rejects(
    new Client(config(), { transport: new FakeTransport([jsonResponse(malformed)]) }).graphRag({
      query: "healthy",
    }),
    ProtocolError,
  );

  const unsafe = retrievalBundle();
  const unsafeTrace = unsafe.trace as Record<string, unknown>;
  unsafe.trace = { ...unsafeTrace, sparse_index_watermark: Number.MAX_SAFE_INTEGER + 1 };
  await assert.rejects(
    new Client(config(), { transport: new FakeTransport([jsonResponse(unsafe)]) }).graphRag({
      query: "healthy",
    }),
    ProtocolError,
  );
});
