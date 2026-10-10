import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { Client, ClientConfig, ServerError, encodeRetentionReclaimRequest, decodeRetentionReclaimRequest,
  encodeRetentionDiscardFailedRequest, decodeRetentionDiscardFailedRequest, type RetentionTerminalResponse } from "../src/index.js";
import { encodeExactJson, parseExactJson } from "../src/exact-json.js";

const [phase,base,file] = process.argv.slice(2);
assert.ok((phase === "before" || phase === "cross" || phase === "after") && base && file);
const client = (token = "language-terminal"): Client => new Client(new ClientConfig({
  baseUrl:base,bearerToken:token,allowInsecureLoopback:true,requestTimeoutMs:5000,
}));
interface RecordValue { operation:string; request:string; key:string; receipt:Record<string,unknown> }
interface Saved { records: RecordValue[]; continuation?: string }
function receipt(value: RetentionTerminalResponse): Record<string,unknown> {
  return {operation:value.operation,generations:value.generations,state:value.state,commit_seq:value.commitSeq,
    trace_id:value.traceId,idempotent_replay:value.idempotentReplay};
}
async function replay(sdk: Client, record: RecordValue): Promise<void> {
  const options = {idempotencyKey:record.key};
  const result = record.operation === "reclaim" ? await sdk.reclaimRetentionGenerations(decodeRetentionReclaimRequest(record.request),options) :
    await sdk.discardFailedRetentionGenerations(decodeRetentionDiscardFailedRequest(record.request),options);
  assert.equal(result.physicalProgress,null);
  assert.deepEqual(receipt(result.receipt),{...record.receipt,idempotent_replay:true});
}
const sdk = client();
let saved: Saved;
try {
  if (phase === "before") {
    for (const token of ["read-key","tenant-manager"]) {
      const denied = client(token);
      const forbidden = (error: unknown): boolean => error instanceof ServerError && error.status === 403;
      try {
        await assert.rejects(denied.planRetentionReclamation({operation:"reclaim_retired"}),forbidden);
        await assert.rejects(denied.reclaimRetentionGenerations({generations:[3n],expectedCatalogRevision:1n},{idempotencyKey:"ts-terminal-denied"}),forbidden);
        await assert.rejects(denied.discardFailedRetentionGenerations({generations:[7n],expectedCatalogRevision:1n},{idempotencyKey:"ts-terminal-denied"}),forbidden);
      } finally { denied.close(); }
    }
    saved = {records:[]};
    for (const reclaim of [true,false]) {
      const operation = reclaim ? "reclaim" : "discard", kind = reclaim ? "reclaim_retired" : "discard_failed";
      const page = await sdk.planRetentionReclamation({operation:kind,limit:1}); assert.ok(page.continuation);
      const next = await sdk.planRetentionReclamation({operation:kind,continuation:page.continuation});
      assert.equal(next.revision,page.revision); assert.equal(next.observedHead,page.observedHead);
      const request = {generations:reclaim ? [3n] : [7n,10n],expectedCatalogRevision:page.revision};
      const text = reclaim ? encodeRetentionReclaimRequest(request) : encodeRetentionDiscardFailedRequest(request);
      const key = "ts-terminal-" + operation;
      const result = reclaim ? await sdk.reclaimRetentionGenerations(decodeRetentionReclaimRequest(text),{idempotencyKey:key}) :
        await sdk.discardFailedRetentionGenerations(decodeRetentionDiscardFailedRequest(text),{idempotencyKey:key});
      assert.equal(result.receipt.idempotentReplay,false); assert.ok(result.physicalProgress);
      const record = {operation,request:text,key,receipt:receipt(result.receipt)}; saved.records.push(record);
      await replay(sdk,record);
      const drift = {...request,limits:{deadlineMs:29999}};
      const changed = reclaim ? sdk.reclaimRetentionGenerations(drift,{idempotencyKey:key}) : sdk.discardFailedRetentionGenerations(drift,{idempotencyKey:key});
      await assert.rejects(changed,(error: unknown) => error instanceof ServerError && error.status === 409 && error.code === "CONFLICT");
    }
  } else {
    saved = (parseExactJson(readFileSync(file)) as {ts:Saved}).ts;
  }
  if (phase === "cross") {
    const partner = parseExactJson(readFileSync(join(dirname(file),"python-terminal-cursor.json"))) as {async:Saved};
    for (const record of partner.async.records) await replay(sdk,record);
    const page = await sdk.planRetentionReclamation({operation:"reclaim_retired",limit:1}); assert.ok(page.continuation);
    saved.continuation=page.continuation;
  } else {
    for (const record of saved.records) await replay(sdk,record);
  }
  if (phase === "after") {
    assert.ok(saved.continuation);
    await assert.rejects(sdk.planRetentionReclamation({operation:"reclaim_retired",continuation:saved.continuation}),
      (error: unknown) => error instanceof ServerError && error.status === 409);
  } else writeFileSync(file,encodeExactJson({ts:saved}));
} finally { sdk.close(); }
console.log(`RETENTION TERMINAL TypeScript ${phase} PASS`);
