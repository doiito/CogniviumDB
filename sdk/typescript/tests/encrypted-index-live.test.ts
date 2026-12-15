import assert from "node:assert/strict";
import test from "node:test";

import { Client, ClientConfig, ServerError } from "../src/index.js";

const baseUrl = process.env.COGNIVIUM_ENCRYPTED_INDEX_E2E_BASE_URL;
const token = process.env.COGNIVIUM_ENCRYPTED_INDEX_E2E_TOKEN;

test("encrypted index rollback and reclaim against the production daemon", {
  skip: baseUrl === undefined || token === undefined,
}, async () => {
  assert.ok(baseUrl !== undefined && token !== undefined);
  const client = new Client(new ClientConfig({
    baseUrl,
    bearerToken: token,
    allowInsecureLoopback: baseUrl.startsWith("http://"),
  }));
  const rolledBack = await client.rollbackIndexGeneration("claim-fulltext", {
    targetGeneration: 2n,
    expectedActiveGeneration: 3n,
  }, { idempotencyKey: "typescript-rollback-2" });
  assert.equal(rolledBack.version, 2n);
  assert.equal(rolledBack.commitSeq, 6n);
  const active = await client.activeIndexGeneration("claim-fulltext");
  assert.equal(active.generation, 2n);
  assert.equal(active.state, "active");
  const reclaimed = await client.reclaimIndexGenerations("claim-fulltext", {
    retainRetiredGenerations: 0n,
    minimumRetiredCommits: 0n,
    maxReclaims: 1n,
    quarantineGraceSeconds: 3600n,
  }, { idempotencyKey: "typescript-reclaim-3" });
  assert.deepEqual(reclaimed.reclaimedGenerations, [3n]);
  assert.equal(reclaimed.transaction.commitSeq, 7n);
  client.close();

  const unauthorized = new Client(new ClientConfig({
    baseUrl,
    bearerToken: "wrong-token",
    allowInsecureLoopback: baseUrl.startsWith("http://"),
  }));
  await assert.rejects(unauthorized.activeIndexGeneration("claim-fulltext"), (error: unknown) =>
    error instanceof ServerError && error.status === 401);
  unauthorized.close();
});
