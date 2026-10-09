import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { Client, ClientConfig, ServerError, type RetentionWriteResponse } from "../src/index.js";

const [phase, base, file] = process.argv.slice(2);
assert.ok((phase === "before" || phase === "after") && base && file);
const client = (token = "language-manager"): Client => new Client(new ClientConfig({
  baseUrl:base, bearerToken:token, allowInsecureLoopback:true, requestTimeoutMs:5000,
}));
const register = {provider:"retention.paged",optionsJson:'{"version":1}'};
const fail = {failureCode:"BUILD_FAILED"};
function snapshot(receipt: RetentionWriteResponse): Record<string, unknown> {
  return {...receipt,generation:receipt.generation.toString(),commitSeq:receipt.commitSeq.toString()};
}
let original: Array<Record<string,unknown>>;
if (phase === "before") {
  for (const token of ["read-key","tenant-manager"]) {
    const denied = client(token);
    await assert.rejects(denied.registerRetentionGeneration(register,{idempotencyKey:"ts-denied"}),
      (error:unknown) => error instanceof ServerError && error.status === 403);
    denied.close();
  }
  const sdk = client();
  const registered = await sdk.registerRetentionGeneration(register,{idempotencyKey:"ts-register"});
  assert.equal(registered.generation,3n); assert.equal(registered.commitSeq,8n);
  await assert.rejects(sdk.buildRetentionGeneration(3n,{maximumMetadataOperations:1n},{idempotencyKey:"ts-bounded"}),
    (error:unknown) => {
      assert.ok(error instanceof ServerError); assert.equal(error.code,"IO_OPERATION_LIMIT");
      assert.equal(error.retentionBuildProgress()?.io?.metadataOperations,1n);
      return true;
    });
  const ready = await sdk.buildRetentionGeneration(3n,{}, {idempotencyKey:"ts-build"});
  const failed = await sdk.failRetentionGeneration(3n,fail,{idempotencyKey:"ts-fail"});
  assert.equal(ready.commitSeq,9n); assert.equal(failed.commitSeq,10n);
  original = [registered,ready,failed].map(snapshot);
  writeFileSync(file,JSON.stringify(original)); sdk.close();
} else {
  original = JSON.parse(readFileSync(file,"utf8")) as Array<Record<string,unknown>>;
}
const sdk = client();
const receipts = [await sdk.registerRetentionGeneration(register,{idempotencyKey:"ts-register"}),
  await sdk.buildRetentionGeneration(3n,{}, {idempotencyKey:"ts-build"}),
  await sdk.failRetentionGeneration(3n,fail,{idempotencyKey:"ts-fail"})];
for (const [index,receipt] of receipts.entries()) assert.deepEqual(snapshot(receipt),{...original[index],idempotentReplay:true});
sdk.close();
console.log(`RETENTION MANAGEMENT TypeScript ${phase} PASS`);
