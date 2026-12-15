import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { Client, ClientConfig, ServerError, type RetentionWriteResponse } from "../src/index.js";

const [phase, base, file] = process.argv.slice(2);
assert.ok((phase === "before" || phase === "after") && base && file);
const client = (token = "language-manager"): Client => new Client(new ClientConfig({
  baseUrl:base, bearerToken:token, allowInsecureLoopback:true, requestTimeoutMs:5000,
}));
const first = {expectedActive:3n}, next = {expectedActive:5n}, back = {expectedActive:6n};
const register = {provider:"retention.paged",optionsJson:'{"version":1}'};
function snapshot(receipt: RetentionWriteResponse): Record<string, unknown> {
  return {...receipt,generation:receipt.generation.toString(),commitSeq:receipt.commitSeq.toString()};
}
const sdk = client();
let original: Array<Record<string,unknown>>;
try {
  if (phase === "before") {
    for (const token of ["read-key","tenant-manager"]) {
      const denied = client(token);
      try {
        await assert.rejects(denied.activateRetentionGeneration(5n,{expectedActive:999n},{idempotencyKey:"ts-denied"}),
          (error:unknown) => error instanceof ServerError && error.status === 403);
        await assert.rejects(denied.rollbackRetentionGeneration(5n,{expectedActive:999n},{idempotencyKey:"ts-denied"}),
          (error:unknown) => error instanceof ServerError && error.status === 403);
      } finally { denied.close(); }
    }
    const registered = await sdk.registerRetentionGeneration(register,{idempotencyKey:"ts-reg-5"});
    assert.equal(registered.generation,5n);
    await sdk.buildRetentionGeneration(5n,{}, {idempotencyKey:"ts-build-5"});
    await assert.rejects(sdk.activateRetentionGeneration(5n,{expectedActive:999n},{idempotencyKey:"ts-first"}),
      (error:unknown) => {
        assert.ok(error instanceof ServerError); assert.equal(error.status,409); assert.equal(error.code,"RETENTION_SWITCH_CAS");
        assert.equal(error.retentionBuildProgress(),null); return true;
      });
    const active = await sdk.activateRetentionGeneration(5n,first,{idempotencyKey:"ts-first"});
    const second = await sdk.registerRetentionGeneration(register,{idempotencyKey:"ts-reg-6"});
    assert.equal(second.generation,6n);
    await sdk.buildRetentionGeneration(6n,{}, {idempotencyKey:"ts-build-6"});
    const nextActive = await sdk.activateRetentionGeneration(6n,next,{idempotencyKey:"ts-next"});
    const observer = client("read-key");
    try { assert.equal((await observer.retentionGeneration(5n)).state,"retired"); }
    finally { observer.close(); }
    assert.deepEqual(snapshot(await sdk.activateRetentionGeneration(5n,first,{idempotencyKey:"ts-first"})),{...snapshot(active),idempotentReplay:true});
    const rolled = await sdk.rollbackRetentionGeneration(5n,back,{idempotencyKey:"ts-back"});
    assert.deepEqual([active.commitSeq,nextActive.commitSeq,rolled.commitSeq],[18n,21n,22n]);
    original = [active,nextActive,rolled].map(snapshot);
    writeFileSync(file,JSON.stringify(original));
  } else {
    original = JSON.parse(readFileSync(file,"utf8")) as Array<Record<string,unknown>>;
  }
  const receipts = [await sdk.activateRetentionGeneration(5n,first,{idempotencyKey:"ts-first"}),
    await sdk.activateRetentionGeneration(6n,next,{idempotencyKey:"ts-next"}),
    await sdk.rollbackRetentionGeneration(5n,back,{idempotencyKey:"ts-back"})];
  for (const [index,receipt] of receipts.entries()) assert.deepEqual(snapshot(receipt),{...original[index],idempotentReplay:true});
  await assert.rejects(sdk.activateRetentionGeneration(5n,{...first,limits:{deadlineMs:29999}},{idempotencyKey:"ts-first"}),
    (error:unknown) => error instanceof ServerError && error.status === 409 && error.code === "CONFLICT");
} finally { sdk.close(); }
console.log(`RETENTION SWITCH TypeScript ${phase} PASS`);
