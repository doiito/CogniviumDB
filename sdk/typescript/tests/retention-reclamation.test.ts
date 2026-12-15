import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { Client, ClientConfig, FetchTransport, InvalidRequestError, ProtocolError, RequestCancelledError,
  RequestTimeoutError, RequestTooLargeError, ResponseTooLargeError, ServerError, TransportResponse,
  encodeRetentionReclaimRequest, decodeRetentionReclaimRequest, encodeRetentionDiscardFailedRequest, decodeRetentionDiscardFailedRequest,
  type Transport, type TransportRequest, type RetentionReclamationPlanRequest, type RetentionReclaimRequest,
  type CallOptions, type MutationOptions } from "../src/index.js";
import { encodeExactJson, parseExactJson } from "../src/exact-json.js";

const encoder = new TextEncoder(), max = 18446744073709551615n;
const fixture = parseExactJson(readFileSync(new URL("../../../contract/v1-retention-reclamation.json", import.meta.url))) as Record<string,Record<string,unknown>>;
const plan: RetentionReclamationPlanRequest = {operation:"reclaim_retired"};
const reclaim: RetentionReclaimRequest = {generations:[1n,max],expectedCatalogRevision:max};
const config = (maxResponseBytes = 65536): ClientConfig => new ClientConfig({baseUrl:"https://db.example",bearerToken:"secret-token",maxResponseBytes});
function raw(text: string, status = 200): TransportResponse {
  return new TransportResponse(status,{"content-type":"application/json","x-cognivium-protocol-version":"1"},encoder.encode(text));
}
function response(value: unknown, status = 200): TransportResponse { return raw(encodeExactJson(value),status); }
function copy(value: unknown): Record<string,unknown> { return parseExactJson(encoder.encode(encodeExactJson(value))) as Record<string,unknown>; }
class Recording implements Transport {
  readonly requests: TransportRequest[] = [];
  constructor(readonly replies: Array<TransportResponse | Error>) {}
  execute(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    const next = this.replies.shift();
    if (next instanceof Error) return Promise.reject(next);
    if (next === undefined) throw new Error("unexpected network");
    return Promise.resolve(next);
  }
}
function token(after: bigint, head = max, revision = max): Record<string,unknown> {
  return {cursor:{version:1n,catalog_epoch:Array<bigint>(16).fill(1n),revision,after_generation:after,state:null,
    authentication:Array<bigint>(32).fill(2n)},observed_head:head};
}
async function invoke(operation: string, value: unknown, status = 200): Promise<unknown> {
  const transport = new Recording([response(value,status)]), sdk = new Client(config(),{transport});
  if (operation === "plan") return sdk.planRetentionReclamation(plan);
  if (operation === "reclaim") return sdk.reclaimRetentionGenerations(reclaim,{idempotencyKey:"original-key"});
  return sdk.discardFailedRetentionGenerations(reclaim,{idempotencyKey:"original-key"});
}

test("three helpers send exact golden u64 fixed commands, bounded timeout and immutable results", async () => {
  for (const operation of ["plan","reclaim","discard"]) {
    const transport = new Recording([response(fixture[`${operation}_response`])]), sdk = new Client(config(),{transport});
    if (operation === "plan") {
      const result = await sdk.planRetentionReclamation(plan,{timeoutMs:1000});
      assert.equal(result.revision,max); assert.equal(result.observedHead,max); assert.equal(result.rows[0]?.artifactBytes,max);
      assert.ok(Object.isFrozen(result) && Object.isFrozen(result.rows) && Object.isFrozen(result.rows[0]));
    } else {
      const result = operation === "reclaim" ? await sdk.reclaimRetentionGenerations(reclaim,{idempotencyKey:"original-key",timeoutMs:1000}) :
        await sdk.discardFailedRetentionGenerations(reclaim,{idempotencyKey:"original-key",timeoutMs:1000});
      assert.equal(result.receipt.commitSeq,max); assert.deepEqual(result.receipt.generations,[1n,max]);
      assert.equal(result.physicalProgress?.quarantinedBytes,max);
      assert.ok(Object.isFrozen(result) && Object.isFrozen(result.receipt) && Object.isFrozen(result.receipt.generations) && Object.isFrozen(result.physicalProgress));
    }
    assert.equal(transport.requests.length,1);
    const sent = transport.requests[0]; assert.ok(sent);
    const suffix = ({plan:"reclamation-plan",reclaim:"reclaim",discard:"discard-failed"} as Record<string,string>)[operation]; assert.ok(suffix);
    assert.equal(sent.method,"POST"); assert.equal(sent.url,"https://db.example/v1/retention/" + suffix);
    assert.deepEqual({...parseExactJson(sent.body() ?? new Uint8Array()) as Record<string,unknown>},{...fixture[`${operation}_request`],limits:fixture.plan_request?.limits});
    assert.equal(sent.headers()["idempotency-key"],operation === "plan" ? undefined : "original-key");
    assert.equal(sent.headers()["x-cognivium-approval-authorization"],undefined);
    assert.equal(sent.timeoutMs,1000); assert.equal(sent.maxResponseBytes,operation === "plan" ? 32768 : 8192);
    assert.ok(!JSON.stringify(sent).includes("secret-token"));
  }
});

test("complete request persistence is exact, bounded, closed and deeply frozen", () => {
  for (const isReclaim of [true,false]) {
    const encode = isReclaim ? encodeRetentionReclaimRequest : encodeRetentionDiscardFailedRequest;
    const decode = isReclaim ? decodeRetentionReclaimRequest : decodeRetentionDiscardFailedRequest;
    const input = {...reclaim,...(isReclaim ? {minimumRetiredCommits:max} : {})};
    const text = encode(input), restored = decode(text);
    assert.equal(encode(restored),text); assert.equal(restored.expectedCatalogRevision,max);
    assert.deepEqual(restored.generations,[1n,max]);
    assert.ok(Object.isFrozen(restored) && Object.isFrozen(restored.generations) && Object.isFrozen(restored.limits));
    const wire = copy(parseExactJson(encoder.encode(text)));
    assert.deepEqual(wire.limits,fixture.plan_request?.limits);
    for (const bad of [{...wire,extra:1n},{...wire,generations:[]},{...wire,expected_catalog_revision:0n},{...wire,limits:{}}]) {
      assert.throws(() => decode(encodeExactJson(bad)),InvalidRequestError);
    }
    for (const field of Object.keys(wire)) {
      const bad = Object.fromEntries(Object.entries(wire).filter(([name]) => name !== field));
      assert.throws(() => decode(encodeExactJson(bad)),InvalidRequestError);
    }
    for (const bad of [""," ".repeat(8193),"\ud800",text.replace('"generations":','"generations":[],"generations":'),
      text.replace(max.toString(),(max+1n).toString()),text.replace(max.toString(),"1.0")]) {
      assert.throws(() => decode(bad),InvalidRequestError);
    }
  }
});

test("invalid exact sets, CAS, grace, counts, resource budgets, keys and options have zero network", async () => {
  const transport = new Recording([]), sdk = new Client(config(),{transport});
  for (const generations of [[],[0n],[max+1n],[true],[1],["1"],[2n,1n],[1n,1n],Array<bigint>(257).fill(1n)]) {
    await assert.rejects(sdk.reclaimRetentionGenerations({...reclaim,generations} as RetentionReclaimRequest,{idempotencyKey:"key"}),InvalidRequestError);
  }
  for (const value of [0n,-1n,max+1n,1,"1",true,null]) {
    await assert.rejects(sdk.reclaimRetentionGenerations({...reclaim,expectedCatalogRevision:value} as RetentionReclaimRequest,{idempotencyKey:"key"}),InvalidRequestError);
    await assert.rejects(sdk.reclaimRetentionGenerations({...reclaim,minimumRetiredCommits:value} as RetentionReclaimRequest,{idempotencyKey:"key"}),InvalidRequestError);
  }
  for (const [field,values] of Object.entries({operation:[null,"wrong"],minimumRetiredCommits:[0n,max+1n,true,1],
    limit:[0,257,1n,1.5],maximumExamined:[0,4097],maximumOutputBytes:[4095,131073],continuation:["","{}","\ud800"]})) {
    for (const value of values) await assert.rejects(sdk.planRetentionReclamation({...plan,[field]:value}),InvalidRequestError);
  }
  await assert.rejects(sdk.planRetentionReclamation({operation:"discard_failed",minimumRetiredCommits:2n}),InvalidRequestError);
  for (const field of ["maximumCandidates","maximumLogicalIoBytes","maximumDeviceIoBytes","maximumMetadataOperations","deadlineMs"]) {
    for (const value of [0n,-1n,max+1n,true,"1",null]) {
      await assert.rejects(sdk.planRetentionReclamation({...plan,limits:{[field]:value}}),InvalidRequestError);
      await assert.rejects(sdk.discardFailedRetentionGenerations({...reclaim,limits:{[field]:value}},{idempotencyKey:"key"}),InvalidRequestError);
    }
  }
  for (const key of [null,""," padded","nonascii中","key\n","x".repeat(513)]) {
    await assert.rejects(sdk.reclaimRetentionGenerations(reclaim,{idempotencyKey:key} as MutationOptions),InvalidRequestError);
  }
  for (const timeoutMs of [0,-1,30001,NaN,Infinity,true,"1",null]) {
    await assert.rejects(sdk.planRetentionReclamation(plan,{timeoutMs} as CallOptions),InvalidRequestError);
    await assert.rejects(sdk.reclaimRetentionGenerations(reclaim,{timeoutMs,idempotencyKey:"key"} as MutationOptions),InvalidRequestError);
  }
  assert.equal(transport.requests.length,0);
});

test("closed own-data snapshots reject getters, inherited fields, symbols, holes and extended arrays", async () => {
  const transport = new Recording([]), sdk = new Client(config(),{transport});
  let accessed = false;
  const bad: unknown[] = [null,[],Object.create({operation:"reclaim_retired"}) as unknown,{extra:1},
    {[Symbol("secret")]:1},{get limits() {accessed=true;return {};}}];
  for (const value of bad) {
    await assert.rejects(sdk.planRetentionReclamation(value as RetentionReclamationPlanRequest),InvalidRequestError);
    await assert.rejects(sdk.planRetentionReclamation({...plan,limits:value} as RetentionReclamationPlanRequest),InvalidRequestError);
    await assert.rejects(sdk.reclaimRetentionGenerations(reclaim,value as MutationOptions),InvalidRequestError);
  }
  const accessor = [1n]; Object.defineProperty(accessor,"0",{get() {accessed=true;return 1n;}});
  const inherited = [1n]; Object.setPrototypeOf(inherited,{"0":1n});
  for (const generations of [accessor,inherited,new Array<bigint>(1),Object.assign([1n],{extra:1}),Object.assign([1n],{[Symbol("secret")]:1})]) {
    await assert.rejects(sdk.reclaimRetentionGenerations({...reclaim,generations},{idempotencyKey:"key"}),InvalidRequestError);
  }
  await assert.rejects(sdk.reclaimRetentionGenerations(reclaim,{get idempotencyKey() {accessed=true;return "key";}}),InvalidRequestError);
  assert.equal(accessed,false); assert.equal(transport.requests.length,0);
});

test("nested request mutations after invocation cannot change bytes or response validation", async () => {
  const generations = [1n,max], limits = {maximumCandidates:max};
  const request = {...reclaim,generations,limits}, options = {idempotencyKey:"key",timeoutMs:1000};
  const transport = new Recording([response(fixture.reclaim_response),response(fixture.plan_response)]), sdk = new Client(config(),{transport});
  const pending = sdk.reclaimRetentionGenerations(request,options);
  generations[0]=2n; limits.maximumCandidates=1n; options.idempotencyKey="changed"; options.timeoutMs=2000;
  const result = await pending; assert.deepEqual(result.receipt.generations,[1n,max]);
  const sent = transport.requests[0]; assert.ok(sent);
  assert.equal(sent.headers()["idempotency-key"],"key"); assert.equal(sent.timeoutMs,1000);
  const wire = parseExactJson(sent.body() ?? new Uint8Array()) as {generations:bigint[];limits:Record<string,bigint>};
  assert.deepEqual(wire.generations,[1n,max]); assert.equal(wire.limits.maximum_candidates,max);
  const mutablePlan = {operation:"reclaim_retired" as const,limit:64,limits:{maximumCandidates:max}};
  const pagePending = sdk.planRetentionReclamation(mutablePlan);
  mutablePlan.limit=1; mutablePlan.limits.maximumCandidates=1n;
  const page = await pagePending; assert.equal(page.rows.length,2);
});

test("plan tokens preserve frozen head, catalog epoch, strict ordering and progress", async () => {
  const first = {...fixture.plan_response,continuation:token(2n)};
  const transport = new Recording([response(first)]), sdk = new Client(config(),{transport});
  const page = await sdk.planRetentionReclamation(plan); assert.ok(page.continuation);
  const next = {...fixture.plan_response,rows:[],examined:1n,continuation:token(3n)};
  const request = {...plan,continuation:page.continuation};
  for (const value of [next,{...next,observed_head:max-1n},{...next,revision:max-1n},{...next,examined:0n},
    {...next,continuation:token(2n)},{...next,rows:fixture.plan_response?.rows}]) {
    const client = new Client(config(),{transport:new Recording([response(value)])});
    if (value === next) assert.equal((await client.planRetentionReclamation(request)).examined,1);
    else await assert.rejects(client.planRetentionReclamation(request),ProtocolError);
  }
  const epoch = copy(next), continuation = epoch.continuation as {cursor:{catalog_epoch:bigint[]}};
  continuation.cursor.catalog_epoch[0]=9n;
  await assert.rejects(new Client(config(),{transport:new Recording([response(epoch)])}).planRetentionReclamation(request),ProtocolError);
  for (const [field,value] of [["state","retired"],["authentication",[0n]],["version",2n],["after_generation",0n]] as const) {
    const bad = copy(first), nextToken = bad.continuation as {cursor:Record<string,unknown>}; nextToken.cursor[field]=value;
    await assert.rejects(invoke("plan",bad),ProtocolError);
  }
});

test("plan policy, lifecycle/grace, row and scan bounds reject forged eligibility", async () => {
  for (const operation of ["reclaim_retired","discard_failed"] as const) {
    for (const [state,retired_at,disposition,accepted] of [
      ["retired",max-1n,"eligible",operation === "reclaim_retired"],
      ["retired",max,"grace_pending",operation === "reclaim_retired"],
      ["retired",max,"eligible",false],["retired",null,"busy",false],
      ["failed",null,"busy",operation === "discard_failed"],
      ["active",null,"eligible",false],["active",null,"incompatible_lifecycle",true],
    ] as const) {
      const value = {...fixture.plan_response,operation,examined:1n,rows:[{generation:1n,state,retired_at,artifact_bytes:null,disposition}]};
      const pending = new Client(config(),{transport:new Recording([response(value)])}).planRetentionReclamation({operation});
      if (accepted) await pending; else await assert.rejects(pending,ProtocolError);
    }
  }
  for (const value of [{...fixture.plan_response,operation:"discard_failed"},{...fixture.plan_response,minimum_retired_commits:2n},
    {...fixture.plan_response,examined:1n},{...fixture.plan_response,examined:4097n},{...fixture.plan_response,extra:1n}]) {
    await assert.rejects(invoke("plan",value),ProtocolError);
  }
});

test("terminal original-set receipt, replay-null and physical arithmetic are strict", async () => {
  for (const operation of ["reclaim","discard"]) {
    const original = fixture[`${operation}_response`]; assert.ok(original);
    const receipt = original.receipt as Record<string,unknown>;
    const replay = {...original,receipt:{...receipt,idempotent_replay:true},physical_progress:null};
    const accepted = await invoke(operation,replay) as {physicalProgress:unknown}; assert.equal(accepted.physicalProgress,null);
    const bad: Array<Record<string,unknown>> = [{...original,physical_progress:null},{...replay,physical_progress:original.physical_progress},{...original,extra:1n}];
    for (const [field,value] of [["generations",[max,1n]],["generations",[1n]],["operation","wrong"],["state","active"],
      ["commit_seq",0n],["commit_seq",true],["trace_id"," padded "],["trace_id","\u0000"],["trace_id","x".repeat(129)],
      ["idempotent_replay",1n],["extra",1n]] as const) bad.push({...original,receipt:{...receipt,[field]:value}});
    for (const field of Object.keys(receipt)) {
      const missing = Object.fromEntries(Object.entries(receipt).filter(([name]) => name !== field)); bad.push({...original,receipt:missing});
    }
    for (const progress of [{quarantined:max,quarantined_bytes:1n,physical_pending:1n},{quarantined:3n,quarantined_bytes:1n,physical_pending:0n},
      {quarantined:0n,quarantined_bytes:1n,physical_pending:2n},{quarantined:0n,quarantined_bytes:0n,physical_pending:0n}]) {
      if (operation === "discard" && Object.values(progress).every((value) => value === 0n)) await invoke(operation,{...original,physical_progress:progress});
      else bad.push({...original,physical_progress:progress});
    }
    for (const value of bad) await assert.rejects(invoke(operation,value),ProtocolError);
  }
});

test("exact JSON and all success/error byte caps precede parsing; errors stay single-shot", async () => {
  for (const operation of ["plan","reclaim","discard"]) {
    const text = encodeExactJson(fixture[`${operation}_response`]), field = operation === "plan" ? "revision" : "commit_seq";
    for (const bad of [text.replace(`"${field}":${max}`,`"${field}":${max},"${field}":1`),
      text.replace(max.toString(),"1.0"),text.replace(max.toString(),(max+1n).toString()),text.slice(0,-1)]) {
      const sdk = new Client(config(),{transport:new Recording([raw(bad)])});
      const pending = operation === "plan" ? sdk.planRetentionReclamation(plan) : operation === "reclaim" ?
        sdk.reclaimRetentionGenerations(reclaim,{idempotencyKey:"key"}) : sdk.discardFailedRetentionGenerations(reclaim,{idempotencyKey:"key"});
      await assert.rejects(pending,ProtocolError);
    }
    for (const status of [200,503]) {
      const sdk = new Client(config(1024),{transport:new Recording([raw("?".repeat(1025),status)])});
      const pending = operation === "plan" ? sdk.planRetentionReclamation(plan) : operation === "reclaim" ?
        sdk.reclaimRetentionGenerations(reclaim,{idempotencyKey:"key"}) : sdk.discardFailedRetentionGenerations(reclaim,{idempotencyKey:"key"});
      await assert.rejects(pending,ResponseTooLargeError);
    }
    await assert.rejects(invoke(operation,{code:"RETENTION_WRITE_BUSY",message:"busy",retryable:true,trace_id:"terminal-error-trace",details:{}},503),
      (error: unknown) => error instanceof ServerError && error.status === 503 && error.retryable);
  }
});

test("request caps, timeout, closed client and pre-abort never retry or rewrite business deadline", async () => {
  for (const operation of ["plan","reclaim","discard"]) {
    const transport = new Recording([new RequestTimeoutError("unknown outcome")]), sdk = new Client(config(),{transport});
    const controller = new AbortController();
    const options = {idempotencyKey:"key",timeoutMs:1000,signal:controller.signal};
    const action = (client: Client): Promise<unknown> => operation === "plan" ? client.planRetentionReclamation(plan,{timeoutMs:options.timeoutMs,signal:options.signal}) :
      operation === "reclaim" ? client.reclaimRetentionGenerations(reclaim,options) : client.discardFailedRetentionGenerations(reclaim,options);
    await assert.rejects(action(sdk),RequestTimeoutError);
    assert.equal(transport.requests.length,1); assert.equal(transport.requests[0]?.signal,controller.signal);
    sdk.close(); await assert.rejects(action(sdk),InvalidRequestError); assert.equal(transport.requests.length,1);
    controller.abort(); let network = 0;
    const fetch = new FetchTransport(() => {network++; throw new Error("unexpected fetch");});
    await assert.rejects(action(new Client(config(),{transport:fetch})),RequestCancelledError); assert.equal(network,0);
    const tiny = new Client(new ClientConfig({baseUrl:"https://db.example",bearerToken:"secret-token",maxRequestBytes:1}),{transport:new Recording([])});
    await assert.rejects(action(tiny),RequestTooLargeError);
  }
});
