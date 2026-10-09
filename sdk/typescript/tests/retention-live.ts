import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { Client, ClientConfig, ServerError } from "../src/index.js";

const [phase, base, filename] = process.argv.slice(2);
assert.ok(base && filename);
const client = (key = "read-key"): Client => new Client(new ClientConfig({
  baseUrl: base, bearerToken: key, allowInsecureLoopback: true, requestTimeoutMs: 5000,
}));
const sdk = client();
try {
  if (phase === "before") {
    const first = await sdk.retentionGenerations({ limit: 1 });
    assert.equal(first.revision, 3n);
    assert.equal(first.rows[0]?.generation, 1n);
    assert.ok(first.continuation);
    const next = await sdk.retentionGenerations({ continuation: first.continuation });
    assert.deepEqual(next.rows.map((row) => row.generation), [2n, 3n]);
    assert.equal(next.continuation, null);
    assert.equal((await sdk.retentionGeneration(3n)).generation, 3n);
    assert.equal((await sdk.retentionHealth()).totalGenerations, 3n);
    const empty = await sdk.retentionGenerations({ state: "retired", maximumExamined: 1 });
    assert.equal(empty.rows.length, 0);
    assert.ok(empty.continuation);
    const denied = client("tenant-owner");
    try {
      await assert.rejects(denied.retentionHealth(), (error: unknown) => error instanceof ServerError && error.status === 403 && error.code === "FORBIDDEN");
    } finally { denied.close(); }
    writeFileSync(filename, JSON.stringify({ continuation: first.continuation }), { flag: "wx" });
  } else {
    assert.equal(phase, "after");
    const input: unknown = JSON.parse(readFileSync(filename, "utf8"));
    assert.ok(typeof input === "object" && input !== null && "continuation" in input && typeof input.continuation === "string");
    await assert.rejects(sdk.retentionGenerations({ continuation: input.continuation }),
      (error: unknown) => error instanceof ServerError && error.status === 409 && error.code === "RETENTION_CATALOG_CURSOR" && !error.retryable);
    assert.equal((await sdk.retentionHealth()).catalogRevision, 3n);
  }
  console.log(`ACTUAL TYPESCRIPT RETENTION ${phase} PASS`);
} finally { sdk.close(); }
