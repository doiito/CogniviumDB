import assert from "node:assert/strict";
import test from "node:test";

import { Client, ClientConfig, type JsonValue } from "../src/index.js";

const baseUrl = process.env.COGNIVIUM_CLIENT_E2E_BASE_URL;
const token = process.env.COGNIVIUM_CLIENT_E2E_TOKEN;

test("live production service contract", { skip: baseUrl === undefined || token === undefined }, async () => {
  assert.ok(baseUrl);
  assert.ok(token);
  const client = new Client(
    new ClientConfig({ baseUrl, bearerToken: token, allowInsecureLoopback: baseUrl.startsWith("http://") }),
  );
  const committed = record(
    await client.ingest(
      {
        subject: "entity:typescript-sdk",
        predicate: "status",
        object: { type: "string", value: "healthy" },
        valid_from: 0,
        valid_to: null,
        confidence: 0.99,
        evidence: {
          artifact_uri: "urn:typescript-sdk:e2e",
          content_hash: "sha256:typescript-sdk-e2e",
          locator: "row:1",
          trust: 0.99,
        },
        embedding: [1, 0],
        text: "typescript sdk healthy",
      },
      { idempotencyKey: "typescript-sdk-e2e-ingest" },
    ),
  );
  assert.equal(typeof committed.commitSeq, "number");
  const bundle = record(await client.graphRag({ query: "typescript sdk", queryVector: [1, 0], maxCandidates: 10 }));
  assert.ok(Array.isArray(bundle.facts));
  const rows: JsonValue[] = [];
  for await (const row of client.iterateQueryRows(
    { cypher: "MATCH (c:Claim) RETURN c.id LIMIT 10" },
    { pageRows: 1, maxPages: 10, maxRows: 10 },
  )) rows.push(row);
  assert.ok(rows.length > 0);

  await client.upsertMemory(
    {
      id: "sdk-typescript-memory",
      kind: "episodic",
      agent_id: "sdk-typescript-agent",
      content: { result: "ok" },
      source_digest: "sha256:typescript-sdk-memory",
    },
    { idempotencyKey: "typescript-sdk-e2e-memory" },
  );
  const memories = await client.listMemories("sdk-typescript-agent");
  assert.ok(Array.isArray(memories));
  assert.equal(record(memories[0] as JsonValue).id, "sdk-typescript-memory");
  assert.ok(Array.isArray(await client.outbox({ limit: 10 })));

  const context = record(
    await client.registerContext(
      {
        context_id: "urn:cognivium:context:typescript-sdk:v1",
        document: { "@context": { label: "urn:typescript-sdk:label" } },
        actor: "typescript-sdk-e2e",
      },
      { idempotencyKey: "typescript-sdk-e2e-context" },
    ),
  );
  await client.upsertSemanticDocument(
    {
      id: "typescript-sdk-semantic-document",
      context_hash: context.resource_id as JsonValue,
      document: { "@id": "urn:typescript-sdk:subject", label: "healthy" },
      deadline_ms: 1000,
    },
    { idempotencyKey: "typescript-sdk-e2e-semantic-document" },
  );
  const compacted = await client.semanticExport("typescript-sdk-semantic-document");
  assert.equal(compacted.mediaType, "application/ld+json");
  assert.equal(record(JSON.parse(new TextDecoder().decode(compacted.content)) as JsonValue).label, "healthy");
  const nquads = await client.semanticExport("typescript-sdk-semantic-document", { format: "n_quads" });
  assert.match(new TextDecoder().decode(nquads.content), /urn:typescript-sdk:label/u);
  client.close();
});

function record(value: JsonValue): Readonly<Record<string, JsonValue>> {
  assert.equal(typeof value, "object");
  assert.notEqual(value, null);
  assert.ok(!Array.isArray(value));
  return value as Readonly<Record<string, JsonValue>>;
}
