import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { Client, ClientConfig, FetchTransport, InvalidRequestError, ProtocolError, RequestCancelledError,
  RequestTimeoutError, RequestTooLargeError, ResponseTooLargeError, ServerError, TransportResponse,
  type Transport, type TransportRequest, type RetentionSwitchRequest, type RetentionWriteResponse,
  type MutationOptions } from "../src/index.js";
import { parseExactJson, encodeExactJson } from "../src/exact-json.js";
import { switchCommand } from "../src/retention-switch.js";

const encoder = new TextEncoder();
const max = 18446744073709551615n;
const fixture = parseExactJson(readFileSync(new URL("../../../contract/v1-retention-switch.json", import.meta.url))) as Record<string, unknown>;
const request: RetentionSwitchRequest = {expectedActive:max-1n};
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
function call(sdk: Client, rollback: boolean, body: RetentionSwitchRequest = request,
  options: MutationOptions = {idempotencyKey:"original-key"}, generation: bigint | string | number = max): Promise<RetentionWriteResponse> {
  return rollback ? sdk.rollbackRetentionGeneration(generation, body, options) : sdk.activateRetentionGeneration(generation, body, options);
}

for (const rollback of [false,true]) {
  const operation = rollback ? "rollback" : "activate";
  test(`${operation} exact original Active receipt, default limits and fixed one-attempt POST`, async () => {
    for (const expectedActive of [max-1n,(max-1n).toString(),1]) {
      const transport = new Recording([response(fixture.active)]);
      const receipt = await call(new Client(config(),{transport}),rollback,{expectedActive});
      assert.equal(receipt.generation,max); assert.equal(receipt.commitSeq,max);
      assert.equal(receipt.state,"active"); assert.equal(receipt.traceId,"original-switch-trace");
      assert.equal(receipt.idempotentReplay,true); assert.ok(Object.isFrozen(receipt));
      assert.equal(transport.requests.length,1);
      const sent = transport.requests[0]; assert.ok(sent);
      assert.equal(sent.method,"POST"); assert.equal(sent.url,`https://db.example/v1/retention/generations/${max}/${operation}`);
      assert.equal(sent.headers()["idempotency-key"],"original-key");
      assert.equal(sent.maxResponseBytes,4096); assert.equal(sent.timeoutMs,30000);
      const wire = parseExactJson(sent.body() ?? new Uint8Array()) as Record<string,unknown>;
      assert.deepEqual(wire.limits,fixture.defaults);
      assert.equal(wire.expected_active,BigInt(expectedActive)); assert.equal(Object.keys(wire).length,2);
      assert.ok(!JSON.stringify(sent).includes("secret-token"));
    }
  });

  test(`${operation} malformed CAS, identifiers, all limits, key and timeout cause zero network`,async () => {
    const transport = new Recording([]); const sdk = new Client(config(),{transport});
    for (const generation of [0n,-1n,max+1n,"01","1/2","18446744073709551616",Number.MAX_SAFE_INTEGER+1]) {
      await assert.rejects(call(sdk,rollback,request,undefined,generation),InvalidRequestError);
    }
    for (const expectedActive of [undefined,0n,-1n,max,max+1n,true,1.5,"01","1/2",Number.MAX_SAFE_INTEGER+1,...(rollback ? [null] : [])]) {
      await assert.rejects(call(sdk,rollback,{expectedActive} as RetentionSwitchRequest),InvalidRequestError);
    }
    for (const name of ["maximumCandidates","maximumLogicalIoBytes","maximumDeviceIoBytes","maximumMetadataOperations"]) {
      for (const value of [0n,-1n,max+1n,1,"1",true,null]) {
        await assert.rejects(call(sdk,rollback,{...request,limits:{[name]:value}}),InvalidRequestError);
      }
    }
    for (const name of ["deadlineMs","maximumTailCommits"]) {
      for (const value of [0,-1,name === "deadlineMs" ? 604800001 : 65,1n,null,true,NaN,Infinity,1.5]) {
        await assert.rejects(call(sdk,rollback,{...request,limits:{[name]:value}}),InvalidRequestError);
      }
    }
    for (const key of [""," key","key ","bad\n","x".repeat(513),"密钥",null,1]) {
      await assert.rejects(call(sdk,rollback,request,{idempotencyKey:key} as MutationOptions),InvalidRequestError);
    }
    for (const timeoutMs of [0,-1,30001,NaN,Infinity]) {
      await assert.rejects(call(sdk,rollback,request,{idempotencyKey:"key",timeoutMs}),InvalidRequestError);
    }
    assert.equal(transport.requests.length,0);
  });

  test(`${operation} closed nested snapshots reject prototypes, unknowns, accessors and symbols`,async () => {
    const transport = new Recording([]); const sdk = new Client(config(),{transport});
    let accessed = false;
    const bad = [null,[],Object.create({deadlineMs:1}) as unknown,{tenant:"system"},
      {get deadlineMs() {accessed = true; return 1;}},{[Symbol("secret")]:1}];
    for (const value of bad) {
      await assert.rejects(call(sdk,rollback,{...request,limits:value} as RetentionSwitchRequest),InvalidRequestError);
      await assert.rejects(call(sdk,rollback,value as RetentionSwitchRequest),InvalidRequestError);
    }
    await assert.rejects(call(sdk,rollback,{...request,generation:1} as RetentionSwitchRequest),InvalidRequestError);
    assert.equal(accessed,false); assert.equal(transport.requests.length,0);
  });

  test(`${operation} receipt cannot substitute current state, wrong target, lossy numbers or unknown fields`,async () => {
    for (const [field,value] of [["generation",0n],["generation",1n],["generation",true],
      ["commit_seq",0n],["commit_seq",max.toString()],["state","ready"],["state","retired"],
      ["trace_id",""],["trace_id","x".repeat(129)],["trace_id","bad\n"],["trace_id","\ud800"],
      ["extra",1n],["idempotent_replay",1n]] as const) {
      await assert.rejects(call(new Client(config(),{transport:new Recording([response({...fixture.active as object,[field]:value})])}),rollback),ProtocolError);
    }
    for (const text of ['{"generation":1,"generation":2}',"null","1.0"," ".repeat(2049),
      encodeExactJson(fixture.active).replace(`"generation":${max}`,`"generation":${max+1n}`)]) {
      await assert.rejects(call(new Client(config(),{transport:new Recording([raw(text)])}),rollback),ProtocolError);
    }
  });

  test(`${operation} original success, error, request and smaller configured caps remain authoritative`,async () => {
    for (const status of [200,409]) {
      const transport = new Recording([raw("x".repeat(4097),status)]);
      await assert.rejects(call(new Client(config(),{transport}),rollback),ResponseTooLargeError);
      assert.equal(transport.requests[0]?.maxResponseBytes,4096);
    }
    const small = new Recording([response(fixture.active)]);
    await assert.rejects(call(new Client(config(32),{transport:small}),rollback),ResponseTooLargeError);
    assert.equal(small.requests[0]?.maxResponseBytes,32);
    const tiny = new Recording([]);
    await assert.rejects(call(new Client(config(65536,1),{transport:tiny}),rollback),RequestTooLargeError);
    assert.equal(tiny.requests.length,0);
  });

  test(`${operation} original server error has no fabricated progress, retry or CAS refresh`,async () => {
    const original = response(fixture.error,409);
    const transport = new Recording([original]);
    await assert.rejects(call(new Client(config(),{transport}),rollback),(error:unknown) => {
      assert.ok(error instanceof ServerError); assert.equal(error.status,409);
      assert.equal(error.code,"RETENTION_SWITCH_CAS"); assert.equal(error.traceId,"switch-error-trace");
      assert.equal(error.retryable,false); assert.deepEqual(error.rawBody,original.body);
      assert.deepEqual({...error.details},{...(fixture.error as {details:object}).details});
      assert.equal(error.retentionBuildProgress(),null); assert.ok(!String(error).includes("credential/path/private"));
      return true;
    });
    assert.equal(transport.requests.length,1);
  });

  test(`${operation} unknown outcome keeps original wire/key, abort identity and close without retry`,async () => {
    const controller = new AbortController(); const transport = new Recording([new RequestTimeoutError("unknown result")]);
    const sdk = new Client(config(),{transport});
    await assert.rejects(call(sdk,rollback,request,{idempotencyKey:"original-key",timeoutMs:1000,signal:controller.signal}),RequestTimeoutError);
    assert.equal(transport.requests.length,1); assert.equal(transport.requests[0]?.timeoutMs,1000);
    assert.equal(transport.requests[0]?.headers()["idempotency-key"],"original-key");
    assert.equal(transport.requests[0]?.signal,controller.signal);
    sdk.close(); await assert.rejects(call(sdk,rollback),InvalidRequestError); assert.equal(transport.requests.length,1);
    controller.abort(); let network = 0;
    const fetch = new FetchTransport(() => {network++; throw new Error("unexpected fetch");});
    await assert.rejects(call(new Client(config(),{transport:fetch}),rollback,request,{idempotencyKey:"key",signal:controller.signal}),RequestCancelledError);
    assert.equal(network,0);
  });
}

test("first activation must contain explicit null and limits remain exact at both boundaries",async () => {
  const transport = new Recording([response(fixture.active)]);
  await call(new Client(config(),{transport}),false,{expectedActive:null});
  const wire = parseExactJson(transport.requests[0]?.body() ?? new Uint8Array()) as Record<string,unknown>;
  assert.equal(wire.expected_active,null); assert.deepEqual(wire.limits,fixture.defaults);
  for (const high of [false,true]) {
    const body: RetentionSwitchRequest = {expectedActive:max-1n,limits:{deadlineMs:high ? 604800000 : 1,maximumTailCommits:high ? 64 : 1,
      maximumCandidates:high ? max : 1n,maximumLogicalIoBytes:high ? max : 1n,maximumDeviceIoBytes:high ? max : 1n,maximumMetadataOperations:high ? max : 1n}};
    for (const rollback of [false,true]) {
      const encoded = parseExactJson(switchCommand(max,body,rollback)[1]) as {limits:{maximum_candidates:bigint}};
      assert.equal(encoded.limits.maximum_candidates,high ? max : 1n);
    }
  }
});

test("null-prototype request and nested limits are copied before first await",async () => {
  const limits = Object.assign(Object.create(null) as {maximumCandidates:bigint},{maximumCandidates:1n});
  const body = Object.assign(Object.create(null) as RetentionSwitchRequest,{expectedActive:max-1n,limits});
  const transport = new Recording([response(fixture.active)]);
  const pending = call(new Client(config(),{transport}),false,body);
  limits.maximumCandidates = 2n; await pending;
  const encoded = parseExactJson(transport.requests[0]?.body() ?? new Uint8Array()) as {limits:{maximum_candidates:bigint}};
  assert.equal(encoded.limits.maximum_candidates,1n);
});
