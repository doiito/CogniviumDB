import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { Client, ClientConfig, InvalidRequestError, ProtocolError, RequestTimeoutError,
  RequestTooLargeError, ResponseTooLargeError, ServerError, TransportResponse,
  type Transport, type TransportRequest, type RetentionCatchUpRequest, type RetentionCatchUpSessionRequest,
  type RetentionCatchUpSessionSwitchRequest } from "../src/index.js";
import { encodeExactJson, parseExactJson } from "../src/exact-json.js";

const max = 18446744073709551615n, encoder = new TextEncoder();
const corpus = parseExactJson(readFileSync(new URL("../../../contract/v1-retention-catch-up.json",import.meta.url))) as
  Record<string,Record<string,unknown>>;
const token = corpus.session_request?.session as string;
const config = (maxResponseBytes = 65536, maxRequestBytes = 4*1024*1024): ClientConfig =>
  new ClientConfig({baseUrl:"https://db.example",bearerToken:"secret-token",maxResponseBytes,maxRequestBytes});
function raw(body: string, status = 200): TransportResponse {
  return new TransportResponse(status,{"content-type":"application/json","x-cognivium-protocol-version":"1"},encoder.encode(body));
}
function response(value: unknown, status = 200): TransportResponse { return raw(encodeExactJson(value),status); }
class Recording implements Transport {
  readonly requests: TransportRequest[] = [];
  constructor(readonly replies: Array<TransportResponse | Error>) {}
  execute(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    const value = this.replies.shift();
    if (value instanceof Error) return Promise.reject(value);
    if (value === undefined) throw new Error("unexpected network");
    return Promise.resolve(value);
  }
}
function request(action: number): object {
  return action === 0 ? {generation:max} : action === 3 ? {session:token,expectedActive:null} :
    action === 4 ? {session:token,expectedActive:1n} : {session:token};
}
function reply(action: number): unknown {
  if (action === 3 || action === 4) return corpus.write_response;
  if (action === 6) return corpus.cancel_response;
  if (action === 5) return {...corpus.session_response?.observation as object,state:"active"};
  return corpus.session_response;
}
function call(sdk: Client, action: number, body: object = request(action), options: object = {}): Promise<unknown> {
  switch (action) {
  case 0: return sdk.catchUpRetentionGeneration(body as RetentionCatchUpRequest,options);
  case 1: return sdk.retentionCatchUpStatus(body as RetentionCatchUpSessionRequest,options);
  case 2: return sdk.advanceRetentionCatchUpSession(body as RetentionCatchUpSessionRequest,options);
  case 3: return sdk.activateRetentionCatchUpSession(body as RetentionCatchUpSessionSwitchRequest,{idempotencyKey:"stable-key",...options});
  case 4: return sdk.rollbackRetentionCatchUpSession(body as RetentionCatchUpSessionSwitchRequest,{idempotencyKey:"stable-key",...options});
  case 5: return sdk.refreshRetentionCatchUpSession(body as RetentionCatchUpSessionRequest,options);
  case 6: return sdk.cancelRetentionCatchUpSession(body as RetentionCatchUpSessionRequest,options);
  default: throw new Error("test operation");
  }
}
function session(): Record<string,unknown> {
  return parseExactJson(encoder.encode(encodeExactJson(corpus.session_response))) as Record<string,unknown>;
}

test("all seven exact routes preserve bigint headers single attempt and frozen results",async () => {
  for (let action=0;action<7;action++) {
    const transport = new Recording([response(reply(action))]), sdk = new Client(config(),{transport});
    const value = await call(sdk,action) as Record<string,unknown>;
    assert.ok(Object.isFrozen(value));
    assert.equal(transport.requests.length,1);
    const sent = transport.requests[0]; assert.ok(sent);
    const suffix = ["","/status","/advance","/activate","/rollback","/refresh","/cancel"][action];
    assert.ok(suffix !== undefined);
    assert.equal(sent.url,"https://db.example/v1/retention/catch-up"+suffix);
    assert.equal(sent.method,"POST"); assert.equal(sent.timeoutMs,30000); assert.equal(sent.maxResponseBytes,4096);
    assert.equal(sent.headers()["idempotency-key"],action === 3 || action === 4 ? "stable-key" : undefined);
    assert.equal(sent.headers()["x-cognivium-approval-authorization"],undefined);
    assert.ok(!JSON.stringify(sent).includes(token));
    const expected = action === 0 ? corpus.prepare_request : action === 3 ? corpus.activate_request :
      action === 4 ? corpus.rollback_request : corpus.session_request;
    assert.deepEqual(parseExactJson(sent.body() ?? new Uint8Array()),expected);
    if (action <= 2) {
      const observation = value.observation as Record<string,unknown>;
      assert.ok(Object.isFrozen(observation)); assert.equal(observation.generation,max);
      assert.equal(observation.catalogRevision,max); assert.equal(value.session,token);
    } else if (action < 5) { assert.equal(value.generation,max); assert.equal(value.commitSeq,max); }
    else if (action === 5) assert.equal(value.state,"active");
    else assert.deepEqual(value,{released:true});
  }
});

test("invalid closed requests options keys all budgets and unsafe integers have zero network",async () => {
  const transport = new Recording([]), sdk = new Client(config(),{transport});
  for (let action=0;action<7;action++) {
    for (const body of [{},[],null,{...request(action),limits:{}}, {...request(action),tenant:"system"}]) {
      if (action === 0 && body !== null && "generation" in body && !Array.isArray(body) && !("tenant" in body)) continue;
      await assert.rejects(call(sdk,action,body as object),InvalidRequestError);
    }
    for (const options of [{timeoutMs:0},{timeoutMs:Infinity},{timeoutMs:true},{approvalAuthorization:"private"},
      {generation:1},{limits:{}},{idempotencyKey:" private"},{idempotencyKey:null}]) {
      await assert.rejects(call(sdk,action,request(action),options),InvalidRequestError);
    }
    if (action !== 0) for (const session of ["",token.toUpperCase(),"a".repeat(31),"a".repeat(33),null,1,"private/path"]) {
      await assert.rejects(call(sdk,action,{...request(action),session}),InvalidRequestError);
    }
  }
  for (const generation of [0n,-1n,max+1n,"01","18446744073709551616",Number.MAX_SAFE_INTEGER+1,true,null,1.5]) {
    await assert.rejects(call(sdk,0,{generation}),InvalidRequestError);
  }
  for (const field of ["maximumCandidates","maximumLogicalIoBytes","maximumDeviceIoBytes","maximumMetadataOperations"]) {
    for (const value of [0n,-1n,max+1n,1,"1",null,true]) {
      await assert.rejects(call(sdk,0,{generation:1n,limits:{[field]:value}}),InvalidRequestError);
    }
  }
  for (const [field,values] of [["deadlineMs",[0,604800001,1n,NaN,1.5]], ["maximumTailCommits",[0,65,1n,NaN,1.5]]] as const) {
    for (const value of values) await assert.rejects(call(sdk,0,{generation:1n,limits:{[field]:value}}),InvalidRequestError);
  }
  for (const action of [3,4]) for (const expectedActive of [undefined,0n,-1n,max+1n,true,Number.MAX_SAFE_INTEGER+1,...(action === 4 ? [null] : [])]) {
    await assert.rejects(call(sdk,action,{session:token,expectedActive}),InvalidRequestError);
  }
  assert.equal(transport.requests.length,0);
});

test("getter prototype symbol and async caller mutation cannot alter command or original caps",async () => {
  const transport = new Recording([]), sdk = new Client(config(),{transport}); let accessed = false;
  for (const bad of [Object.create({session:token}) as object,{get session() { accessed=true; return token; }},
    {session:token,[Symbol("private")]:1}]) await assert.rejects(call(sdk,1,bad),InvalidRequestError);
  assert.equal(accessed,false); assert.equal(transport.requests.length,0);
  const body = {generation:max,limits:{maximumCandidates:10n}}, options = {timeoutMs:1000};
  let captured: TransportRequest | undefined;
  const deferred: Transport = {execute:async sent => {
    captured=sent; body.generation=1n; body.limits.maximumCandidates=1n; options.timeoutMs=1;
    await Promise.resolve(); return response(reply(0));
  }};
  const value = await new Client(config(),{transport:deferred}).catchUpRetentionGeneration(body,options);
  assert.equal(value.observation.generation,max); assert.ok(captured);
  assert.equal(captured.timeoutMs,1000);
  assert.equal((parseExactJson(captured.body() ?? new Uint8Array()) as Record<string,unknown>).generation,max);
});

test("missing unknown bad state lossy numeric arithmetic and complete artifact checks reject",async () => {
  const original = session(), observation = original.observation as Record<string,unknown>;
  const bad: unknown[] = [];
  for (const field of Object.keys(observation)) {
    const value = session(), fields = value.observation as Record<string,unknown>;
    value.observation=Object.fromEntries(Object.entries(fields).filter(([name]) => name !== field)); bad.push(value);
  }
  for (const [field,value] of [["generation",0n],["state","failed"],["full_artifact",false],
    ["checked_artifacts",0n],["device_write_bytes",1n],["base_seq",max-1n],["examined_commits",1n],
    ["applied_commits",1n],["applied_mutations",2n],["checked_bytes",true],["checked_pages","1.5"],
    ["logical_io_bytes","18446744073709551616"]] as const) {
    bad.push({...original,observation:{...observation,[field]:value}});
  }
  bad.push({...original,unknown:1n},{...original,observation:{...observation,unknown:1n}},
    {...original,session:token.toUpperCase()});
  for (const value of bad) await assert.rejects(call(new Client(config(),{transport:new Recording([response(value)])}),0),ProtocolError);
});

test("original caps target checked u64 add token drift and cumulative commits not tail cap",async () => {
  for (const field of ["generation","examined_candidates","logical_io_bytes","device_read_bytes","device_metadata_operations"]) {
    const value = session(); (value.observation as Record<string,unknown>)[field]=max-1n;
    await assert.rejects(call(new Client(config(),{transport:new Recording([response(value)])}),0),ProtocolError);
  }
  const overflow = session(); Object.assign(overflow.observation as object,{base_seq:0n,observed_head:max,examined_commits:max,applied_mutations:1n,examined_candidates:max});
  await assert.rejects(call(new Client(config(),{transport:new Recording([response(overflow)])}),1),ProtocolError);
  const cumulative = session(); Object.assign(cumulative.observation as object,{base_seq:0n,observed_head:500n,examined_commits:500n,examined_candidates:500n});
  await call(new Client(config(),{transport:new Recording([response(cumulative)])}),0,{generation:max,limits:{maximumTailCommits:1}});
  for (const action of [1,2]) await assert.rejects(call(new Client(config(),{transport:new Recording([response({...session(),session:"b".repeat(32)})])}),action),ProtocolError);
});

test("consuming outputs require active refresh released true and original active receipt",async () => {
  for (const [action,value] of [[5,corpus.session_response?.observation],[6,{released:false}],[6,{released:1n}],
    [6,{released:true,unknown:1n}],[3,{...corpus.write_response,generation:1n}],[4,{...corpus.write_response,generation:1n}]] as const) {
    await assert.rejects(call(new Client(config(),{transport:new Recording([response(value)])}),action,
      action === 3 || action === 4 ? {session:token,expectedActive:1n} : request(action)),ProtocolError);
  }
  const text = encodeExactJson(reply(3));
  await assert.rejects(call(new Client(config(),{transport:new Recording([raw(text+" ".repeat(2049-text.length))])}),3),ProtocolError);
});

test("raw duplicate escaped duplicate fractional overflow and byte boundaries fail closed",async () => {
  const text = encodeExactJson(reply(1));
  for (const invalid of [text.slice(0,-1)+`,"session":"${token}"}`,text.slice(0,-1)+`,"sess\\u0069on":"${token}"}`,
    text.replace(`"generation":${max}`,"\"generation\":1e1"),text.replace('"checked_pages":1','"checked_pages":1.0'),
    text.replace('"checked_pages":1','"checked_pages":18446744073709551616'),
    text.replace('"logical_io_bytes":128','"logical_io_bytes":18446744073709551616')]) {
    await assert.rejects(call(new Client(config(),{transport:new Recording([raw(invalid)])}),1),ProtocolError);
  }
  await call(new Client(config(),{transport:new Recording([raw(text+" ".repeat(4096-text.length))])}),1);
  await assert.rejects(call(new Client(config(),{transport:new Recording([raw(text+" ".repeat(4097-text.length))])}),1),ResponseTooLargeError);
  await assert.rejects(call(new Client(config(32),{transport:new Recording([response(reply(1))])}),1),ResponseTooLargeError);
  const transport = new Recording([]);
  await assert.rejects(call(new Client(config(65536,1),{transport}),1),RequestTooLargeError);
  assert.equal(transport.requests.length,0);
});

test("typed server errors and timeout remain one attempt without session diagnostics",async () => {
  for (const [status,code] of [[404,"NOT_FOUND"],[409,"CONFLICT"],[503,"BUSY"],[408,"DEADLINE_EXCEEDED"],[500,"INTERNAL_ERROR"]] as const) {
    const transport = new Recording([response({code,retryable:status === 503,trace_id:"catch-trace",message:token,details:{session:token}},status)]);
    await assert.rejects(call(new Client(config(),{transport}),1),(error: unknown) => {
      assert.ok(error instanceof ServerError); assert.equal(error.code,code); assert.ok(!String(error).includes(token)); return true;
    });
    assert.equal(transport.requests.length,1);
  }
  const transport = new Recording([new RequestTimeoutError("test timeout")]);
  await assert.rejects(call(new Client(config(),{transport}),1),RequestTimeoutError);
  assert.equal(transport.requests.length,1);
});
