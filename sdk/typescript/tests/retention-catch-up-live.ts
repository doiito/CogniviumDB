import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { Client, ClientConfig, ServerError, type RetentionWriteResponse, type RetentionSwitchLimits } from "../src/index.js";
import { encodeExactJson, parseExactJson } from "../src/exact-json.js";

interface RecordReceipt {
  operation:"activate" | "rollback";
  generation:string;
  expected_active:string | null;
  key:string;
  receipt:object;
}
interface Saved {
  original_limits:Record<"deadline_ms" | "maximum_tail_commits" | "maximum_candidates" |
    "maximum_logical_io_bytes" | "maximum_device_io_bytes" | "maximum_metadata_operations",bigint>;
  session:string; head:bigint; receipts:RecordReceipt[];
}
const [phase,base,file] = process.argv.slice(2);
assert.ok((phase === "advance-activate" || phase === "rollback-refresh" || phase === "after") && base && file);
const saved = parseExactJson(readFileSync(file)) as Saved;
const client = (token = "language-catch"): Client => new Client(new ClientConfig({
  baseUrl:base,bearerToken:token,allowInsecureLoopback:true,requestTimeoutMs:5000,
}));
function snapshot(receipt: RetentionWriteResponse): object {
  return {generation:receipt.generation.toString(),state:receipt.state,commit_seq:receipt.commitSeq.toString(),
    trace_id:receipt.traceId,idempotent_replay:receipt.idempotentReplay};
}
function record(receipt: RetentionWriteResponse, operation:RecordReceipt["operation"], expected:string | null, key:string): void {
  saved.receipts.push({operation,generation:receipt.generation.toString(),expected_active:expected,key,receipt:snapshot(receipt)});
  saved.head=receipt.commitSeq;
}
const notFound = (error:unknown): boolean => error instanceof ServerError && error.status === 404;
const sdk = client();
try {
  if (phase === "advance-activate") {
    const locator = {session:saved.session};
    assert.equal((await sdk.retentionCatchUpStatus(locator)).observation.observedHead,saved.head);
    const next = await sdk.registerRetentionGeneration({provider:"retention.paged",optionsJson:'{"version":1}'},
      {idempotencyKey:"language-catch-register-3"});
    assert.equal(next.generation,3n);
    const advanced = await sdk.advanceRetentionCatchUpSession(locator);
    assert.equal(advanced.observation.observedHead,saved.head+1n);
    assert.deepEqual(await sdk.advanceRetentionCatchUpSession(locator),await sdk.retentionCatchUpStatus(locator));
    const receipt = await sdk.activateRetentionCatchUpSession({...locator,expectedActive:null},{idempotencyKey:"language-catch-activate-1"});
    assert.equal(receipt.generation,1n); assert.equal(receipt.commitSeq,saved.head+2n);
    record(receipt,"activate",null,"language-catch-activate-1");
    await assert.rejects(sdk.retentionCatchUpStatus(locator),notFound);
    saved.session=(await sdk.catchUpRetentionGeneration({generation:2n})).session;
  } else if (phase === "rollback-refresh") {
    const receipt = await sdk.rollbackRetentionCatchUpSession({session:saved.session,expectedActive:2n},
      {idempotencyKey:"language-catch-rollback"});
    assert.equal(receipt.generation,1n); assert.equal(receipt.commitSeq,saved.head+1n);
    record(receipt,"rollback","2","language-catch-rollback");
    const observer = client("read-key");
    try {
      const before = await observer.retentionHealth();
      const active = await sdk.catchUpRetentionGeneration({generation:1n});
      assert.equal(active.observation.state,"active");
      const refreshed = await sdk.refreshRetentionCatchUpSession({session:active.session});
      assert.equal(refreshed.observedHead,saved.head);
      assert.deepEqual(await observer.retentionHealth(),before);
    } finally { observer.close(); }
    const cancel = await sdk.catchUpRetentionGeneration({generation:2n});
    assert.deepEqual(await sdk.cancelRetentionCatchUpSession({session:cancel.session}),{released:true});
    await assert.rejects(sdk.retentionCatchUpStatus({session:cancel.session}),notFound);
    saved.session=(await sdk.catchUpRetentionGeneration({generation:2n})).session;
  } else {
    await assert.rejects(sdk.retentionCatchUpStatus({session:saved.session}),notFound);
    const fields = saved.original_limits;
    const limits:RetentionSwitchLimits = {deadlineMs:Number(fields.deadline_ms),maximumTailCommits:Number(fields.maximum_tail_commits),
      maximumCandidates:fields.maximum_candidates,maximumLogicalIoBytes:fields.maximum_logical_io_bytes,
      maximumDeviceIoBytes:fields.maximum_device_io_bytes,maximumMetadataOperations:fields.maximum_metadata_operations};
    for (const original of saved.receipts) {
      const request = {expectedActive:original.expected_active,limits}, options = {idempotencyKey:original.key};
      const replay = original.operation === "activate" ? await sdk.activateRetentionGeneration(original.generation,request,options) :
        await sdk.rollbackRetentionGeneration(original.generation,request,options);
      assert.deepEqual(snapshot(replay),{...original.receipt,idempotent_replay:true});
    }
    const fresh = await sdk.catchUpRetentionGeneration({generation:2n});
    await sdk.cancelRetentionCatchUpSession({session:fresh.session});
  }
  if (phase !== "after") writeFileSync(file,encodeExactJson(saved),{mode:0o600});
} finally { sdk.close(); }
console.log(`RETENTION CATCH UP TypeScript ${phase} PASS`);
