import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { Client, ClientConfig, ServerError, type RetentionWriteResponse } from "../src/index.js";
const [phase, base, file] = process.argv.slice(2);
assert.ok((phase === "before" || phase === "after") && base && file);
const client = (token = "retention-admin"): Client => new Client(new ClientConfig({
  baseUrl: base, bearerToken: token, allowInsecureLoopback: true, requestTimeoutMs: 5000,
}));
const register = { provider: "retention.paged", optionsJson: '{"version":1}' };
const build = { deadlineMs: 30000 };
function saved(receipt: RetentionWriteResponse): Record<string, unknown> {
  return { ...receipt, generation: receipt.generation.toString(), commitSeq: receipt.commitSeq.toString() };
}
if (phase === "before") {
  for (const token of ["read-only-key", "tenant-admin"]) {
    const denied = client(token);
    await assert.rejects(denied.registerRetentionGeneration(register, { idempotencyKey: "encrypted-ts-denied" }),
      (error: unknown) => error instanceof ServerError && error.status === 403);
    denied.close();
  }
}
const sdk = client();
const registered = await sdk.registerRetentionGeneration(register, { idempotencyKey: "encrypted-ts-register" });
if (phase === "before") {
  await assert.rejects(sdk.buildRetentionGeneration(registered.generation, { ...build, maximumMetadataOperations: 1n }, { idempotencyKey: "encrypted-ts-build" }),
    (error: unknown) => {
      assert.ok(error instanceof ServerError);
      assert.equal(error.code, "IO_OPERATION_LIMIT");
      assert.equal(error.retentionBuildProgress()?.io?.metadataOperations, 1n);
      return true;
    });
}
const ready = await sdk.buildRetentionGeneration(registered.generation, build, { idempotencyKey: "encrypted-ts-build" });
assert.equal(ready.state, "ready");
const receipts = [registered, ready].map(saved);
if (phase === "before") writeFileSync(file, JSON.stringify(receipts));
else assert.deepEqual(receipts, (JSON.parse(readFileSync(file, "utf8")) as Array<Record<string, unknown>>).map(x => ({ ...x, idempotentReplay: true })));
sdk.close();
console.log(`ENCRYPTED RETENTION TypeScript ${phase} PASS`);
