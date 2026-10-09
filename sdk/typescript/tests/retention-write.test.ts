import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { Client, ClientConfig, FetchTransport, InvalidRequestError, ProtocolError, RequestCancelledError,
  RequestTimeoutError, RequestTooLargeError, ResponseTooLargeError, ServerError, TransportResponse,
  type Transport, type TransportRequest, type RetentionBuildRequest, type RetentionRegisterRequest,
  type RetentionFailRequest, type RetentionWriteResponse, type MutationOptions } from "../src/index.js";
import { parseExactJson, encodeExactJson } from "../src/exact-json.js";
import { buildCommand } from "../src/retention-write.js";

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const max = 18446744073709551615n;
const corpus = (): Record<string, unknown> => parseExactJson(readFileSync(new URL("../../../contract/v1-retention-write.json",import.meta.url))) as Record<string, unknown>;
const config = (maxResponseBytes = 65536, maxRequestBytes = 4*1024*1024): ClientConfig =>
  new ClientConfig({baseUrl:"https://db.example", bearerToken:"secret-token", maxResponseBytes, maxRequestBytes});
function raw(text: string, status = 200): TransportResponse {
  return new TransportResponse(status,{"content-type":"application/json","x-cognivium-protocol-version":"1"},encoder.encode(text));
}
function response(value: unknown,status = 200): TransportResponse { return raw(encodeExactJson(value),status); }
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
function write(client: Client, operation: number, options: MutationOptions = {idempotencyKey:"original"}): Promise<RetentionWriteResponse> {
  if (operation === 0) return client.registerRetentionGeneration({provider:"retention.paged",optionsJson:'{"version":1}'},options);
  if (operation === 1) return client.buildRetentionGeneration(max,{maximumCandidates:max,maximumExternalScratchBytes:0n},options);
  return client.failRetentionGeneration(max,{failureCode:"BUILD_FAILED"},options);
}

test("three typed writes preserve exact original receipts, required key and fixed POST route",async () => {
  const fixture = corpus();
  const endpoints = fixture.endpoints as Array<{path:string}>;
  for (const [operation,state] of ["building","ready","failed"].entries()) {
    const transport = new Recording([response(fixture[state])]);
    const receipt = await write(new Client(config(),{transport}),operation);
    assert.equal(receipt.generation,max); assert.equal(receipt.commitSeq,max);
    assert.equal(receipt.state,state); assert.equal(receipt.idempotentReplay,true);
    assert.equal(receipt.traceId,"retention-write-trace"); assert.ok(Object.isFrozen(receipt));
    assert.equal(transport.requests.length,1);
    const request = transport.requests[0]; assert.ok(request);
    const expected = endpoints[operation]; assert.ok(expected);
    assert.equal(request.url,"https://db.example"+expected.path);
    assert.equal(request.method,"POST"); assert.equal(request.headers()["idempotency-key"],"original");
    assert.equal(request.maxResponseBytes,4096); assert.equal(request.timeoutMs,30000);
    assert.ok(!JSON.stringify(request).includes("secret-token"));
    if (operation === 1) {
      const body = parseExactJson(request.body() ?? new Uint8Array()) as Record<string,unknown>;
      assert.equal(body.maximum_candidates,max); assert.equal(body.maximum_external_scratch_bytes,0n);
      assert.equal(body.deadline_ms,3600000n);
    }
  }
});

test("provider JSON integer, float, duplicate fields and whitespace remain verbatim",async () => {
  const original = '{ "version":1, "n":18446744073709551615, "n":2, "float":1.5e300 }';
  const transport = new Recording([response(corpus().building)]);
  await new Client(config(),{transport}).registerRetentionGeneration({provider:"retention.paged",optionsJson:original}, {idempotencyKey:"key",timeoutMs:1000});
  assert.ok(decoder.decode(transport.requests[0]?.body() ?? new Uint8Array()).includes(original));
  assert.equal(transport.requests[0]?.timeoutMs,1000);
});

test("nonexact limits, invalid keys, identifiers, timeouts and typed fields cause zero network",async () => {
  const transport = new Recording([]); const sdk = new Client(config(),{transport});
  for (const key of [""," key","key ","bad\n","x".repeat(513),null,1]) {
    await assert.rejects(write(sdk,1,{idempotencyKey:key} as MutationOptions),InvalidRequestError);
  }
  for (const generation of [0n,-1n,max+1n,Number.MAX_SAFE_INTEGER+1,"01","1/2","18446744073709551616"]) {
    await assert.rejects(sdk.buildRetentionGeneration(generation,{}, {idempotencyKey:"key"}),InvalidRequestError);
  }
  for (const timeoutMs of [0,-1,NaN,Infinity,30001]) await assert.rejects(write(sdk,1,{idempotencyKey:"key",timeoutMs}),InvalidRequestError);
  const limits = ["maximumWorkspaceBytes","maximumExternalScratchBytes","maximumCombinedDeviceBytes","maximumOperationMemoryBytes",
    "maximumCandidates","maximumLogicalIoBytes","maximumDeviceIoBytes","maximumMetadataOperations"];
  for (const name of limits) for (const value of [1,true,null,"1",-1n,max+1n,...(name === "maximumExternalScratchBytes" ? [] : [0n])]) {
    await assert.rejects(sdk.buildRetentionGeneration(1,{[name]:value},{idempotencyKey:"key"}),InvalidRequestError);
  }
  for (const deadlineMs of [0,604800001,1n,null,true]) await assert.rejects(sdk.buildRetentionGeneration(1,{deadlineMs} as RetentionBuildRequest,{idempotencyKey:"key"}),InvalidRequestError);
  for (const optionsJson of ["[]","{} trailing","x".repeat(65537),'{"x":NaN}','{"x":"\ud800"}','{"x":'+'['.repeat(128)+'0'+']'.repeat(128)+'}',"{", ""]) {
    await assert.rejects(sdk.registerRetentionGeneration({provider:"retention.paged",optionsJson},{idempotencyKey:"key"}),InvalidRequestError);
  }
  for (const provider of ["","x".repeat(129),"../path","中文",1]) await assert.rejects(sdk.registerRetentionGeneration({provider,optionsJson:"{}"} as RetentionRegisterRequest,{idempotencyKey:"key"}),InvalidRequestError);
  for (const failureCode of ["","bad","X".repeat(65),"BAD\n",1]) await assert.rejects(sdk.failRetentionGeneration(1,{failureCode} as RetentionFailRequest,{idempotencyKey:"key"}),InvalidRequestError);
  assert.equal(transport.requests.length,0);
});

test("closed plain requests reject unknown fields, prototypes, accessors and symbols before reading them",async () => {
  const transport = new Recording([]); const sdk = new Client(config(),{transport});
  let accessed = false;
  for (const request of [{tenant:"system"}, [],null,Object.create({maximumCandidates:1n}) as unknown,
    {get maximumCandidates() { accessed = true; return 1n; }},{[Symbol("secret")]:1n}]) {
    await assert.rejects(sdk.buildRetentionGeneration(1,request as RetentionBuildRequest,{idempotencyKey:"key"}),InvalidRequestError);
  }
  assert.equal(accessed,false); assert.equal(transport.requests.length,0);
});

test("malformed receipt cannot confuse target, state, precision, trace or current status",async () => {
  for (const [field,value] of [["generation",0n],["generation",1n],["commit_seq",0n],["state","failed"],
    ["trace_id",""],["trace_id","x".repeat(129)],["trace_id","bad\n"],["trace_id","\ud800"],
    ["extra",1n],["idempotent_replay",1n],["commit_seq",max.toString()],["generation",true]] as const) {
    const transport = new Recording([response({...corpus().ready as object,[field]:value})]);
    await assert.rejects(write(new Client(config(),{transport}),1),ProtocolError);
    assert.equal(transport.requests.length,1);
  }
  for (const text of ['{"generation":1,"generation":2}',"null","1.0"," ".repeat(2049)]) {
    await assert.rejects(write(new Client(config(),{transport:new Recording([raw(text)])}),1),ProtocolError);
  }
});

test("normal and encoded bodies retain original transport request and response caps",async () => {
  for (const status of [200,503]) {
    const transport = new Recording([raw("x".repeat(4097),status)]);
    await assert.rejects(write(new Client(config(),{transport}),1),ResponseTooLargeError);
    assert.equal(transport.requests[0]?.maxResponseBytes,4096);
  }
  const small = new Recording([response(corpus().ready)]);
  await assert.rejects(write(new Client(config(32),{transport:small}),1),ResponseTooLargeError);
  assert.equal(small.requests[0]?.maxResponseBytes,32);
  const tiny = new Recording([]);
  await assert.rejects(write(new Client(config(65536,1),{transport:tiny}),1),RequestTooLargeError);
  assert.equal(tiny.requests.length,0);
});

test("server error preserves raw body and independent exact frozen progress without retry",async () => {
  const failure = {...corpus().build_error as object,details:{retention_build_progress_v1:encodeExactJson(corpus().progress)}};
  const transport = new Recording([response(failure,503)]);
  await assert.rejects(write(new Client(config(),{transport}),1),(error:unknown) => {
    assert.ok(error instanceof ServerError); const original = error.rawBody.slice();
    const progress = error.retentionBuildProgress(); assert.ok(progress?.io);
    assert.equal(progress.version,1); assert.equal(progress.recoveredPublicationBytes,max);
    assert.equal(progress.io.completedWriteBytes,max); assert.equal(progress.remainingCandidates,0n);
    assert.ok(Object.isFrozen(progress)); assert.ok(Object.isFrozen(progress.io));
    assert.deepEqual(error.rawBody,original); assert.equal(error.code,"IO_OPERATION_LIMIT");
    return true;
  });
  assert.equal(transport.requests.length,1);
});

test("missing and invalid progress do not overwrite original server error or create zero observation",() => {
  const error = new ServerError(503,"IO_OPERATION_LIMIT",true,"message","trace",{}, {},encoder.encode("original"));
  assert.equal(error.retentionBuildProgress(),null);
  for (const progress of ["{}","null",'{"version":2}',"x".repeat(2049),
    encodeExactJson({...corpus().progress as object,io:{}}),'{"version":1,"version":1}']) {
    const failure = new ServerError(503,error.code,true,"message","trace",{retention_build_progress_v1:progress},{},error.rawBody);
    assert.throws(() => failure.retentionBuildProgress(),ProtocolError);
    assert.equal(failure.code,"IO_OPERATION_LIMIT"); assert.deepEqual(failure.rawBody,error.rawBody);
  }
});

test("unknown transport outcome keeps one attempt for every command, key, deadline and closure",async () => {
  for (let operation = 0; operation < 3; operation++) {
    const transport = new Recording([new RequestTimeoutError("unknown result")]); const sdk = new Client(config(),{transport});
    await assert.rejects(write(sdk,operation),RequestTimeoutError);
    assert.equal(transport.requests.length,1); assert.equal(transport.requests[0]?.headers()["idempotency-key"],"original");
    sdk.close(); await assert.rejects(write(sdk,operation),InvalidRequestError);
    assert.equal(transport.requests.length,1);
  }
});

test("abort is forwarded unchanged and default bigint wire is snapshotted before awaiting",async () => {
  const controller = new AbortController(); const transport = new Recording([response(corpus().ready)]);
  const request = {maximumCandidates:1n};
  const pending = new Client(config(),{transport}).buildRetentionGeneration(max,request,{idempotencyKey:"key",signal:controller.signal});
  request.maximumCandidates = 2n; await pending;
  assert.equal(transport.requests[0]?.signal,controller.signal);
  assert.equal((parseExactJson(transport.requests[0]?.body() ?? new Uint8Array()) as Record<string,unknown>).maximum_candidates,1n);
  controller.abort();
  let network = 0;
  const fetch = new FetchTransport(() => {network++; throw new Error("unexpected fetch");});
  await assert.rejects(write(new Client(config(),{transport:fetch}),1,{idempotencyKey:"key",signal:controller.signal}),RequestCancelledError);
  assert.equal(network,0);
  const defaults = parseExactJson(buildCommand(1,{})[1]) as Record<string,unknown>;
  assert.equal(defaults.deadline_ms,3600000n); assert.equal(defaults.maximum_candidates,10000000n);
});
