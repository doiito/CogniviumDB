import assert from "node:assert/strict";
import test from "node:test";
import { setTimeout as delay } from "node:timers/promises";

import { Client, ClientConfig, type JsonValue } from "../src/index.js";

const baseUrl = process.env.COGNIVIUM_CLIENT_E2E_BASE_URL;
const token = process.env.COGNIVIUM_CLIENT_E2E_TOKEN;
const reviewerToken = process.env.COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN;
const expectedSubject = process.env.COGNIVIUM_CLIENT_E2E_SUBJECT ?? "client-sdk-e2e";

test("live production service contract", { skip: baseUrl === undefined || token === undefined }, async () => {
  assert.ok(baseUrl);
  assert.ok(token);
  const client = new Client(
    new ClientConfig({
      baseUrl,
      bearerToken: token,
      allowInsecureLoopback: baseUrl.startsWith("http://"),
      ...(process.env.COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE === undefined
        ? {} : { serverCaFile: process.env.COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE }),
      ...(process.env.COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE === undefined
        ? {} : { clientCertificateFile: process.env.COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE }),
      ...(process.env.COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE === undefined
        ? {} : { clientPrivateKeyFile: process.env.COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE }),
      ...(process.env.COGNIVIUM_CLIENT_E2E_SERVER_NAME === undefined
        ? {} : { serverName: process.env.COGNIVIUM_CLIENT_E2E_SERVER_NAME }),
    }),
  );
  const audit = await client.queryAuditHistory({}, "tenant-client-e2e");
  assert.deepEqual(audit.entries, []);
  assert.equal(audit.nextAfterSeq, null);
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
  assert.equal(memories.length, 2);
  assert.equal(memories[0]?.id, "sdk-typescript-memory");
  assert.equal(memories[1]?.id, "sdk-typescript-memory-second");

  const ordinaryRequest = {
    target: { target_type: "memory", memory_id: "sdk-typescript-memory", version: 1 },
    actor_kind: "user",
    signal: "helpful",
    reason: "typescript sdk caller confirmed the result",
  };
  const ordinary = await client.recordMemoryFeedback(ordinaryRequest, {
      idempotencyKey: "typescript-sdk-e2e-feedback-ordinary",
    });
  const ordinaryRecord = await client.getMemoryFeedback(ordinary.id);
  assert.equal(ordinaryRecord.actorSubject, expectedSubject);
  assert.equal(ordinaryRecord.authority, "authenticated");
  const reviewedRequest = {
    target: { target_type: "memory", memory_id: "sdk-typescript-memory-second", version: 1 },
    actor_kind: "reviewer",
    signal: "correct",
    reason: "typescript sdk reviewer independently confirmed the result",
  };
  const reviewed = await client.recordReviewedMemoryFeedback(reviewedRequest, {
      idempotencyKey: "typescript-sdk-e2e-feedback-reviewed",
    });
  const reviewedRecord = await client.getMemoryFeedback(reviewed.id);
  assert.equal(reviewedRecord.actorSubject, expectedSubject);
  assert.equal(reviewedRecord.authority, "reviewed");
  const searchedFeedback = await client.searchMemoryFeedback({ target: ordinaryRequest.target, limit: 10, deadline_ms: 1000 });
  assert.deepEqual(
    searchedFeedback.records.map((value) => value.id),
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
  const consolidation = await client.consolidateMemory(consolidationRequest, {
      idempotencyKey: "typescript-sdk-e2e-consolidation",
    });
  const replay = await client.consolidateMemory(consolidationRequest, {
      idempotencyKey: "typescript-sdk-e2e-consolidation",
    });
  assert.equal(replay.id, consolidation.id);
  assert.equal(replay.version, consolidation.version);
  assert.equal(replay.commitSeq, consolidation.commitSeq);
  assert.equal(replay.idempotentReplay, true);
  const proof = await client.getMemoryConsolidation(consolidation.id);
  assert.equal(proof.targetMemoryId, "sdk-typescript-lesson");
  assert.deepEqual(proof.sourceMemories.map((ref) => ref.raw), consolidationRequest.source_memories);
  assert.deepEqual(new Set(proof.feedbackIds), new Set([ordinary.id, reviewed.id]));
  const derived = await client.searchMemories({ agent_id: "sdk-typescript-agent", text: "durable lesson" });
  const derivedRecords = derived.records;
  assert.equal(derivedRecords[0]?.id, "sdk-typescript-lesson");
  assert.equal(derivedRecords[0]?.kind, "reflective");
  assert.equal(
    derivedRecords[0]?.derivation?.consolidationId,
    consolidation.id,
  );
  if (reviewerToken !== undefined) {
    const reviewer = new Client(
      new ClientConfig({
        baseUrl,
        bearerToken: reviewerToken,
        allowInsecureLoopback: baseUrl.startsWith("http://"),
        ...(process.env.COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE === undefined
          ? {} : { serverCaFile: process.env.COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE }),
        ...(process.env.COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE === undefined
          ? {} : { clientCertificateFile: process.env.COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE }),
        ...(process.env.COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE === undefined
          ? {} : { clientPrivateKeyFile: process.env.COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE }),
        ...(process.env.COGNIVIUM_CLIENT_E2E_SERVER_NAME === undefined
          ? {} : { serverName: process.env.COGNIVIUM_CLIENT_E2E_SERVER_NAME }),
      }),
    );
    const adjudication = await reviewer.adjudicateMemoryFeedback(
      ordinary.id,
      {
        disposition: "invalidated",
        expected_revision: 0,
        expected_revision_commit_seq: ordinary.commitSeq,
        reason: "TypeScript SDK independent review",
        deadline_ms: 5000,
      },
      { idempotencyKey: "typescript-sdk-e2e-feedback-adjudication" },
    );
    reviewer.close();
    const current = await client.getMemoryFeedbackAdjudication(ordinary.id);
    assert.equal(current.adjudicationId, adjudication.id);
    assert.equal(current.disposition, "invalidated");
    const history = await client.searchMemoryFeedbackAdjudications(
      ordinary.id,
      { limit: 1, deadline_ms: 5000 },
    );
    assert.deepEqual(history.records.map((record) => record.id), [adjudication.id]);
  }
  assert.ok(Array.isArray(await client.outbox({ limit: 10 })));
  const expiry = Date.now() + 5000;
  await client.upsertMemory({
    id: "sdk-typescript-expired", kind: "working", agent_id: "sdk-typescript-ttl",
    content: { retention: "expired" }, source_digest: "sha256:" + "01".repeat(32), expires_at: expiry,
  }, { idempotencyKey: "typescript-sdk-e2e-expired", timeoutMs: 2000 });
  const waitDeadline = performance.now() + 10_000;
  while (Date.now() <= expiry) {
    assert.ok(performance.now() < waitDeadline, "TTL fixture wall clock did not reach expiry");
    await delay(50);
  }
  const ttlRequest = { cutoff: expiry, max_items: 100, deadline_ms: 5000 };
  const ttl = await client.reapExpiredMemories(ttlRequest, { idempotencyKey: "typescript-sdk-e2e-reap" });
  assert.equal(ttl.reaped, 1);
  assert.equal(ttl.lastCommitSeq, ttl.commitSeq);
  assert.equal(ttl.idempotentReplay, false);
  const ttlReplay = await client.reapExpiredMemories(ttlRequest, { idempotencyKey: "typescript-sdk-e2e-reap" });
  assert.equal(ttlReplay.idempotentReplay, true);
  assert.equal(ttlReplay.batchId, ttl.batchId);
  const deleted = await client.deleteMemory("sdk-typescript-memory", { expected_version: 1, reason: "SDK lifecycle" }, { idempotencyKey: "typescript-sdk-e2e-delete" });
  assert.equal(deleted.version, 2);
  assert.ok((await client.listMemories("sdk-typescript-agent")).every((memory) => memory.id !== "sdk-typescript-memory"));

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
