import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { resolve } from "node:path";
import test from "node:test";

import { Client, ClientConfig, ProtocolError, TransportResponse, type JsonObject, type JsonValue, type Transport, type TransportRequest } from "../src/index.js";
import { parseManagedWriteResponse, parseMemoryConsolidationRecord, parseMemoryFeedbackAdjudicationRecord, parseMemoryFeedbackAdjudicationSearchResponse, parseMemoryFeedbackAdjudicationState, parseMemoryFeedbackRecord, parseMemoryFeedbackSearchResponse, parseMemoryList, parseMemoryRecord, parseMemorySearchResponse, parseMemoryTtlReapResponse } from "../src/memory.js";

function corpus(): Record<string, JsonValue> {
  return JSON.parse(readFileSync(resolve(process.cwd(), "../contract/v1-memory-responses.json"), "utf8")) as Record<string, JsonValue>;
}

function requiredFixture(fixture: Record<string, JsonValue>, key: string): JsonValue {
  const value = fixture[key];
  assert.notEqual(value, undefined);
  return value as JsonValue;
}

function object(value: JsonValue): Record<string, JsonValue> {
  assert.ok(value !== null && typeof value === "object" && !Array.isArray(value));
  return value;
}

function array(value: JsonValue): readonly JsonValue[] {
  assert.ok(Array.isArray(value));
  return value;
}

type Parse = (value: JsonValue) => { readonly raw: JsonObject };
function cases(): ReadonlyArray<readonly [Parse, JsonObject]> {
  const c = corpus();
  const result: Array<[Parse, JsonObject]> = [];
  for (const [parse, key] of [
    [parseManagedWriteResponse, "managed_write"], [parseMemoryRecord, "tombstone"],
    [parseMemorySearchResponse, "search"], [parseMemorySearchResponse, "search_minimal"],
    [parseMemoryTtlReapResponse, "ttl"], [parseMemoryTtlReapResponse, "ttl_minimal"],
    [parseMemoryFeedbackSearchResponse, "feedback_search"], [parseMemoryFeedbackSearchResponse, "feedback_search_minimal"],
    [parseMemoryFeedbackAdjudicationState, "feedback_adjudication_state"],
    [parseMemoryFeedbackAdjudicationSearchResponse, "feedback_adjudication_search"],
    [parseMemoryFeedbackAdjudicationSearchResponse, "feedback_adjudication_search_minimal"],
  ] as const) result.push([parse, object(requiredFixture(c, key))]);
  for (const [parse, key] of [[parseMemoryRecord, "memories"], [parseMemoryFeedbackRecord, "feedbacks"], [parseMemoryFeedbackAdjudicationRecord, "feedback_adjudication_search"], [parseMemoryConsolidationRecord, "consolidations"]] as const) {
    if (key === "feedback_adjudication_search") {
      const response = object(requiredFixture(c, key));
      for (const value of array(response.records as JsonValue)) result.push([parse, object(value)]);
      continue;
    }
    for (const value of array(requiredFixture(c, key))) result.push([parse, object(value)]);
  }
  return result;
}

test("Memory Rust corpus, unknown fields, required and malformed fields", () => {
  const optional = new Set(["adjudication_id", "event_time", "feedback_adjudication_ids", "derivation", "next_after", "previous_adjudication_id", "trace"]);
  for (const [parse, value] of cases()) {
    const extended = { ...value, future_field: { nested: ["preserved"] } };
    const result = parse(extended);
    assert.deepEqual(result.raw, extended);
    assert.ok(Object.isFrozen(result));
    for (const key of Object.keys(value)) {
      if (optional.has(key)) continue;
      const missing = Object.fromEntries(Object.entries(value).filter(([field]) => field !== key));
      assert.throws(() => parse(missing), ProtocolError);
      if (key === "content") continue;
      assert.throws(() => parse({ ...value, [key]: { "secret-value-must-not-leak": "token" } }), (error: unknown) => {
        assert.ok(error instanceof ProtocolError);
        assert.doesNotMatch(error.message, /secret-value-must-not-leak|token/u);
        return true;
      });
    }
  }
});

test("Memory null, omitted fields, nested target tags and integer boundaries", () => {
  const c = corpus();
  const memories = parseMemoryList(requiredFixture(c, "memories"));
  assert.deepEqual(memories.map((record) => record.kind), ["working", "episodic", "procedural", "reflective"]);
  assert.equal(memories[3]?.derivation?.proofDigest.algorithm, "blake3");
  assert.equal(parseMemorySearchResponse(requiredFixture(c, "search_minimal")).trace, null);
  assert.equal(parseMemoryFeedbackSearchResponse(requiredFixture(c, "feedback_search_minimal")).nextAfter, null);
  assert.equal(parseMemoryFeedbackAdjudicationSearchResponse(requiredFixture(c, "feedback_adjudication_search_minimal")).nextAfter, null);
  const adjudication = parseMemoryFeedbackAdjudicationSearchResponse(requiredFixture(c, "feedback_adjudication_search"));
  assert.equal(adjudication.records[0]?.disposition, "invalidated");
  assert.equal(adjudication.nextAfter?.revision, 1);
  assert.equal(parseMemoryTtlReapResponse(requiredFixture(c, "ttl_minimal")).nextAfter, null);
  const memory = { ...memories[0]?.raw } as Record<string, JsonValue>;
  delete memory.event_time;
  assert.equal(parseMemoryRecord(memory).eventTime, null);
  const write = object(requiredFixture(c, "managed_write"));
  for (const bad of [true, -1, 1.5, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity]) {
    assert.throws(() => parseManagedWriteResponse({ ...write, version: bad }), ProtocolError);
  }
  assert.equal(parseManagedWriteResponse({ ...write, version: Number.MAX_SAFE_INTEGER }).version, Number.MAX_SAFE_INTEGER);
  for (const bad of [-Number.MAX_SAFE_INTEGER - 1, Number.MAX_SAFE_INTEGER + 1, true]) {
    assert.throws(() => parseMemoryRecord({ ...memory, event_time: bad }), ProtocolError);
  }
  assert.equal(parseMemoryRecord({ ...memory, event_time: -Number.MAX_SAFE_INTEGER }).eventTime, -Number.MAX_SAFE_INTEGER);
  const proofs = array(requiredFixture(c, "consolidations"));
  const proof = object(proofs[0] as JsonValue);
  for (const bad of [-1, 2 ** 32, true]) {
    assert.throws(() => parseMemoryConsolidationRecord({ ...proof, policy_version: bad }), ProtocolError);
  }
  for (const value of array(requiredFixture(c, "feedbacks"))) {
    const record = object(value);
    const target = object(record.target as JsonValue);
    const parsed = parseMemoryFeedbackRecord(record);
    // Discriminant narrowing is checked by tsc, not an untyped JSON cast.
    if (parsed.target.targetType === "memory") assert.equal(parsed.target.memoryId, "memory-1");
    if (parsed.target.targetType === "claim") assert.equal(parsed.target.systemFrom, 7);
    if (parsed.target.targetType === "evidence") assert.equal(parsed.target.commitSeq, 7);
    if (parsed.target.targetType === "query_answer") assert.equal(parsed.target.snapshotSeq, 7);
    for (const key of Object.keys(target)) {
      const missing = Object.fromEntries(Object.entries(target).filter(([field]) => field !== key));
      assert.throws(() => parseMemoryFeedbackRecord({ ...record, target: missing }), ProtocolError);
    }
    for (const key of ["actor_kind", "authority", "signal"]) {
      assert.throws(() => parseMemoryFeedbackRecord({ ...record, [key]: "future-secret-enum" }), ProtocolError);
    }
  }
  assert.throws(() => parseMemoryRecord({ ...memory, derivation: [] }), ProtocolError);
  assert.throws(() => parseMemorySearchResponse({ ...object(requiredFixture(c, "search")), trace: [] }), ProtocolError);
  assert.throws(() => parseMemoryFeedbackSearchResponse({ records: [], next_after: [] }), ProtocolError);
});

test("all fourteen Memory client helpers use their runtime parsers", async () => {
  const c = corpus();
  const values = ["managed_write", "memories", "search", "ttl", "managed_write", "managed_write", "managed_write", "feedbacks", "feedback_search", "managed_write", "feedback_adjudication_state", "feedback_adjudication_search", "managed_write", "consolidations"].map((key) => {
    const value = requiredFixture(c, key);
    return key === "feedbacks" || key === "consolidations" ? array(value)[0] as JsonValue : value;
  });
  const requests: TransportRequest[] = [];
  const transport: Transport = { execute(request) {
    requests.push(request);
    const value = values.shift();
    assert.notEqual(value, undefined);
    return Promise.resolve(new TransportResponse(200, { "content-type": "application/json", "x-cognivium-protocol-version": "1" }, new TextEncoder().encode(JSON.stringify(value))));
  } };
  const client = new Client(new ClientConfig({ baseUrl: "http://127.0.0.1:8080", bearerToken: "secret-token", allowInsecureLoopback: true }), { transport });
  const mutation = { idempotencyKey: "explicit" };
  assert.equal((await client.upsertMemory({}, mutation)).version, 1);
  assert.equal((await client.listMemories()).length, 4);
  assert.equal((await client.searchMemories({})).effectiveAt, -1);
  assert.equal((await client.reapExpiredMemories({}, mutation)).reaped, 1);
  assert.equal((await client.deleteMemory("m", {}, mutation)).commitSeq, 7);
  assert.equal((await client.recordMemoryFeedback({}, mutation)).id, "memory-1");
  assert.equal((await client.recordReviewedMemoryFeedback({}, mutation)).version, 1);
  assert.equal((await client.getMemoryFeedback("f")).target.targetType, "memory");
  assert.equal((await client.searchMemoryFeedback({})).records.length, 4);
  assert.equal((await client.adjudicateMemoryFeedback("f", {}, mutation)).commitSeq, 7);
  assert.equal((await client.getMemoryFeedbackAdjudication("f")).disposition, "invalidated");
  assert.equal((await client.searchMemoryFeedbackAdjudications("f", {})).records.length, 1);
  assert.equal((await client.consolidateMemory({}, mutation)).traceId, "trace-1");
  assert.equal((await client.getMemoryConsolidation("c")).mode, "derive_lesson");
  assert.equal(requests.length, 14);
  assert.equal(values.length, 0);
  client.close();
});
