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
  const bundle = await client.graphRag({ query: "typescript sdk", queryVector: [1, 0], maxCandidates: 10 });
  assert.ok(bundle.facts.length > 0);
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
  await client.upsertMemory(
    {
      id: "sdk-typescript-memory-second",
      kind: "episodic",
      agent_id: "sdk-typescript-agent",
      content: { result: "independently confirmed" },
      text: "typescript sdk independent confirmation",
      source_digest: "sha256:typescript-sdk-memory-second",
    },
    { idempotencyKey: "typescript-sdk-e2e-memory-second" },
  );
  const memories = await client.listMemories("sdk-typescript-agent");
  assert.ok(Array.isArray(memories));
  assert.equal(record(memories[0] as JsonValue).id, "sdk-typescript-memory");
  assert.equal(record(memories[1] as JsonValue).id, "sdk-typescript-memory-second");

  const ordinaryRequest = {
    target: { target_type: "memory", memory_id: "sdk-typescript-memory", version: 1 },
    actor_kind: "user",
    signal: "helpful",
    reason: "typescript sdk caller confirmed the result",
  };
  const ordinary = record(
    await client.recordMemoryFeedback(ordinaryRequest, {
      idempotencyKey: "typescript-sdk-e2e-feedback-ordinary",
    }),
  );
  const ordinaryRecord = record(await client.getMemoryFeedback(ordinary.id as string));
  assert.equal(ordinaryRecord.actor_subject, "client-sdk-e2e");
  assert.equal(ordinaryRecord.authority, "authenticated");
  const reviewedRequest = {
    target: { target_type: "memory", memory_id: "sdk-typescript-memory-second", version: 1 },
    actor_kind: "reviewer",
    signal: "correct",
    reason: "typescript sdk reviewer independently confirmed the result",
  };
  const reviewed = record(
    await client.recordReviewedMemoryFeedback(reviewedRequest, {
      idempotencyKey: "typescript-sdk-e2e-feedback-reviewed",
    }),
  );
  const reviewedRecord = record(await client.getMemoryFeedback(reviewed.id as string));
  assert.equal(reviewedRecord.actor_subject, "client-sdk-e2e");
  assert.equal(reviewedRecord.authority, "reviewed");
  const searchedFeedback = record(
    await client.searchMemoryFeedback({ target: ordinaryRequest.target, limit: 10, deadline_ms: 1000 }),
  );
  assert.deepEqual(
    (searchedFeedback.records as JsonValue[]).map((value) => record(value).id),
    [ordinary.id],
  );

  const consolidationRequest = {
    id: "sdk-typescript-lesson",
    mode: "derive_lesson",
    source_memories: [
      { memory_id: "sdk-typescript-memory", version: 1 },
      { memory_id: "sdk-typescript-memory-second", version: 1 },
    ],
    agent_id: "sdk-typescript-agent",
    content: { lesson: "independent feedback confirms the TypeScript workflow" },
    text: "typescript sdk durable lesson",
    deadline_ms: 5000,
  };
  const consolidation = record(
    await client.consolidateMemory(consolidationRequest, {
      idempotencyKey: "typescript-sdk-e2e-consolidation",
    }),
  );
  const replay = record(
    await client.consolidateMemory(consolidationRequest, {
      idempotencyKey: "typescript-sdk-e2e-consolidation",
    }),
  );
  assert.equal(replay.id, consolidation.id);
  assert.equal(replay.version, consolidation.version);
  assert.equal(replay.commit_seq, consolidation.commit_seq);
  assert.equal(replay.idempotent_replay, true);
  const proof = record(await client.getMemoryConsolidation(consolidation.id as string));
  assert.equal(proof.target_memory_id, "sdk-typescript-lesson");
  assert.deepEqual(proof.source_memories, consolidationRequest.source_memories);
  assert.deepEqual(new Set(proof.feedback_ids as JsonValue[]), new Set([ordinary.id, reviewed.id]));
  const derived = record(
    await client.searchMemories({ agent_id: "sdk-typescript-agent", text: "durable lesson" }),
  );
  const derivedRecords = derived.records as JsonValue[];
  assert.equal(record(derivedRecords[0] as JsonValue).id, "sdk-typescript-lesson");
  assert.equal(record(derivedRecords[0] as JsonValue).kind, "reflective");
  assert.equal(
    record(record(derivedRecords[0] as JsonValue).derivation as JsonValue).consolidation_id,
    consolidation.id,
  );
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
