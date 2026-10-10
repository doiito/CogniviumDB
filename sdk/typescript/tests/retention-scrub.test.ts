import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { Client, ClientConfig, FetchTransport, InvalidRequestError, ProtocolError, RequestCancelledError,
  RequestTimeoutError, RequestTooLargeError, ResponseTooLargeError, ServerError, TransportResponse,
  type Transport, type TransportRequest, type RetentionScrubRequest, type CallOptions } from "../src/index.js";
import { parseExactJson, encodeExactJson } from "../src/exact-json.js";
import { scrubCommand } from "../src/retention-scrub.js";

const encoder = new TextEncoder(), max = 18446744073709551615n;
const fixture = parseExactJson(readFileSync(new URL("../../../contract/v1-retention-scrub.json", import.meta.url))) as {request:object;response:Record<string,unknown>};
const config = (maxResponseBytes = 65536, maxRequestBytes = 4*1024*1024): ClientConfig =>
  new ClientConfig({baseUrl:"https://db.example", bearerToken:"secret-token", maxResponseBytes, maxRequestBytes});
function raw(text: string, status = 200): TransportResponse {
  return new TransportResponse(status, {"content-type":"application/json","x-cognivium-protocol-version":"1"}, encoder.encode(text));
}
function response(value: unknown, status = 200): TransportResponse { return raw(encodeExactJson(value), status); }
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

test("fresh scrub exact full-u64 default request and immutable complete base proof", async () => {
  for (const state of ["ready","active","retired"]) {
    const transport = new Recording([response({...fixture.response,state}),response({...fixture.response,state})]);
    const sdk = new Client(config(),{transport});
    for (const generation of [max,max.toString()]) {
      const proof = await sdk.scrubRetentionGeneration(generation);
      assert.equal(proof.generation,max); assert.equal(proof.baseSeq,max); assert.equal(proof.catalogRevision,max);
      assert.equal(proof.state,state); assert.equal(proof.fullArtifact,true); assert.equal(proof.scope,"base_artifact");
      assert.equal(proof.deviceWriteBytes,0n); assert.ok(Object.isFrozen(proof));
    }
    assert.equal(transport.requests.length,2);
    for (const sent of transport.requests) {
      assert.equal(sent.method,"POST"); assert.equal(sent.url,`https://db.example/v1/retention/generations/${max}/scrub`);
      assert.equal(sent.headers()["idempotency-key"],undefined); assert.equal(sent.headers()["x-cognivium-approval-authorization"],undefined);
      assert.equal(sent.timeoutMs,30000); assert.equal(sent.maxResponseBytes,4096);
      assert.deepEqual(parseExactJson(sent.body() ?? new Uint8Array()),fixture.request);
      assert.ok(!JSON.stringify(sent).includes("secret-token"));
    }
  }
  assert.equal(scrubCommand(1,{}).generation,1n);
});

test("invalid target, all resource/deadline bounds and transport options have zero network", async () => {
  const transport = new Recording([]), sdk = new Client(config(),{transport});
  for (const generation of [0n,-1n,max+1n,"01","1/2","18446744073709551616",Number.MAX_SAFE_INTEGER+1,true,null]) {
    await assert.rejects(sdk.scrubRetentionGeneration(generation as bigint),InvalidRequestError);
  }
  for (const name of ["maximumCandidates","maximumLogicalIoBytes","maximumDeviceIoBytes","maximumMetadataOperations"]) {
    for (const value of [0n,-1n,max+1n,1,"1",true,null]) {
      await assert.rejects(sdk.scrubRetentionGeneration(max,{limits:{[name]:value}}),InvalidRequestError);
    }
  }
  for (const value of [0,-1,604800001,1n,null,true,NaN,Infinity,1.5]) {
    await assert.rejects(sdk.scrubRetentionGeneration(max,{limits:{deadlineMs:value}} as RetentionScrubRequest),InvalidRequestError);
  }
  for (const timeoutMs of [0,-1,30001,NaN,Infinity,true,"1",null]) {
    await assert.rejects(sdk.scrubRetentionGeneration(max,{}, {timeoutMs} as CallOptions),InvalidRequestError);
  }
  assert.equal(transport.requests.length,0);
});

test("closed request limits and options reject keys, identity injection and accessors without evaluating them", async () => {
  const transport = new Recording([]), sdk = new Client(config(),{transport});
  let accessed = false;
  const bad: unknown[] = [null,[],Object.create({tenant:"system"}) as unknown,{tenant:"system"},
    {idempotencyKey:"key"},{approvalBearerToken:"secret"},{get limits() {accessed=true; return {};}},
    {[Symbol("secret")]:1}];
  for (const value of bad) {
    await assert.rejects(sdk.scrubRetentionGeneration(max,value as RetentionScrubRequest),InvalidRequestError);
    await assert.rejects(sdk.scrubRetentionGeneration(max,{limits:value} as RetentionScrubRequest),InvalidRequestError);
    await assert.rejects(sdk.scrubRetentionGeneration(max,{},value as CallOptions),InvalidRequestError);
  }
  await assert.rejects(sdk.scrubRetentionGeneration(max,{}, {get timeoutMs() {accessed=true; return 1;}}),InvalidRequestError);
  await assert.rejects(sdk.scrubRetentionGeneration(max,{}, {signal:{}} as CallOptions),InvalidRequestError);
  assert.equal(accessed,false); assert.equal(transport.requests.length,0);
});

test("nested null-prototype snapshots retain full resource u64 and original body deadline before await", async () => {
  const limits = Object.assign(Object.create(null) as {maximumCandidates:bigint},{maximumCandidates:max});
  const body = Object.assign(Object.create(null) as RetentionScrubRequest,{limits});
  const transport = new Recording([response(fixture.response)]);
  const pending = new Client(config(),{transport}).scrubRetentionGeneration(max,body,{timeoutMs:1000});
  limits.maximumCandidates=1n;
  await pending;
  const sent = transport.requests[0]; assert.ok(sent);
  const wire = parseExactJson(sent.body() ?? new Uint8Array()) as {limits:Record<string,bigint>};
  assert.equal(wire.limits.maximum_candidates,max); assert.equal(wire.limits.deadline_ms,30000n); assert.equal(sent.timeoutMs,1000);
  const high = scrubCommand(max,{limits:{deadlineMs:604800000,maximumCandidates:max,maximumLogicalIoBytes:max,maximumDeviceIoBytes:max,maximumMetadataOperations:max}});
  assert.equal(high.limits.maximum_device_io_bytes,max);
  const low = scrubCommand(max,{limits:{deadlineMs:1,maximumCandidates:1n,maximumLogicalIoBytes:1n,maximumDeviceIoBytes:1n,maximumMetadataOperations:1n}});
  assert.deepEqual(Object.values(low.limits),[1n,1n,1n,1n,1n]);
});

test("forged closed proof cannot exceed any original request budget", async () => {
  for (const [field,value] of [["generation",1n],["generation",0n],
    ["catalog_revision",max.toString()],["checked_pages",true],
    ["state","building"],["state","failed"],["scope","overlay"],["full_artifact",false],
    ["full_artifact",1n],["checked_artifacts",0n],["device_write_bytes",1n],["extra",1n]] as const) {
    await assert.rejects(new Client(config(),{transport:new Recording([response({...fixture.response,[field]:value})])}).scrubRetentionGeneration(max),ProtocolError);
  }
  for (const missing of Object.keys(fixture.response)) {
    const body = Object.fromEntries(Object.entries(fixture.response).filter(([key]) => key !== missing));
    await assert.rejects(new Client(config(),{transport:new Recording([response(body)])}).scrubRetentionGeneration(max),ProtocolError);
  }
  for (const [name,field] of [["maximumCandidates","examined_candidates"],["maximumLogicalIoBytes","logical_io_bytes"],
    ["maximumDeviceIoBytes","device_read_bytes"],["maximumMetadataOperations","device_metadata_operations"]]) {
    assert.ok(name && field); const value = fixture.response[field]; assert.equal(typeof value,"bigint");
    await assert.rejects(new Client(config(),{transport:new Recording([response(fixture.response)])})
      .scrubRetentionGeneration(max,{limits:{[name]:(value as bigint)-1n}}),ProtocolError);
  }
  for (const text of ['{"generation":1,"generation":2}','{"generation":1,"generat\\u0069on":2}',"null","1.0",'{"x":NaN}',"{} trailing",
    encodeExactJson(fixture.response).replace('"checked_dependencies":2','"checked_dependencies":1.5'),
    encodeExactJson(fixture.response).replace(`"base_seq":${max}`,`"base_seq":${max+1n}`),
    encodeExactJson(fixture.response).replace('"checked_bytes":8192','"checked_bytes":-1')]) {
    await assert.rejects(new Client(config(),{transport:new Recording([raw(text)])}).scrubRetentionGeneration(max),ProtocolError);
  }
});

test("success and error caps are independent and honor smaller client caps", async () => {
  const encoded = encodeExactJson(fixture.response);
  await new Client(config(),{transport:new Recording([raw(encoded.padEnd(2048))])}).scrubRetentionGeneration(max);
  await assert.rejects(new Client(config(),{transport:new Recording([raw(encoded.padEnd(2049))])}).scrubRetentionGeneration(max),ProtocolError);
  for (const status of [200,503]) {
    await assert.rejects(new Client(config(),{transport:new Recording([raw("x".repeat(4097),status)])}).scrubRetentionGeneration(max),ResponseTooLargeError);
  }
  const small = new Recording([response(fixture.response)]);
  await assert.rejects(new Client(config(32),{transport:small}).scrubRetentionGeneration(max),ResponseTooLargeError);
  assert.equal(small.requests[0]?.maxResponseBytes,32);
  const tiny = new Recording([]);
  await assert.rejects(new Client(config(65536,1),{transport:tiny}).scrubRetentionGeneration(max),RequestTooLargeError);
  assert.equal(tiny.requests.length,0);
});

test("original retryable status code and diagnostics are not a cached proof or automatic retry", async () => {
  for (const status of [408,503,500]) {
    const body = {code:"RETENTION_SCRUB_FAILED",retryable:true,trace_id:"scrub-trace",message:"credential/path/private",details:{native:"private"}};
    const original = response(body,status), transport = new Recording([original]);
    await assert.rejects(new Client(config(),{transport}).scrubRetentionGeneration(max),(error:unknown) => {
      assert.ok(error instanceof ServerError); assert.equal(error.status,status); assert.equal(error.code,body.code);
      assert.equal(error.retryable,true); assert.deepEqual(error.rawBody,original.body); assert.deepEqual({...error.details},body.details);
      assert.equal(error.retentionBuildProgress(),null); assert.ok(!String(error).includes(body.message)); return true;
    });
    assert.equal(transport.requests.length,1);
  }
});

test("timeout, closed client and pre-aborted signal do not retry or extend body deadline", async () => {
  const controller = new AbortController(), transport = new Recording([new RequestTimeoutError("unknown result")]);
  const sdk = new Client(config(),{transport});
  await assert.rejects(sdk.scrubRetentionGeneration(max,{}, {timeoutMs:1000,signal:controller.signal}),RequestTimeoutError);
  assert.equal(transport.requests.length,1); assert.equal(transport.requests[0]?.signal,controller.signal);
  sdk.close(); await assert.rejects(sdk.scrubRetentionGeneration(max),InvalidRequestError);
  assert.equal(transport.requests.length,1);
  controller.abort(); let network = 0;
  const fetch = new FetchTransport(() => {network++; throw new Error("unexpected fetch");});
  await assert.rejects(new Client(config(),{transport:fetch}).scrubRetentionGeneration(max,{}, {signal:controller.signal}),RequestCancelledError);
  assert.equal(network,0);
});
