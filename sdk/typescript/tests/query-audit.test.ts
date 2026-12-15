import assert from "node:assert/strict";
import test from "node:test";

import { Client, ClientConfig, InvalidRequestError, ProtocolError, ResponseTooLargeError,
  TransportResponse, type QueryAuditReadRequest, type Transport, type TransportRequest } from "../src/index.js";
import { encodeExactJson, parseExactJson } from "../src/exact-json.js";

const encoder = new TextEncoder();
const max = 18446744073709551615n;
const digest = Array<bigint>(32).fill(7n);
const executionId = "0123456789abcdef0123456789abcdef";
const config = (maxResponseBytes = 16 * 1024 * 1024): ClientConfig => new ClientConfig({
  baseUrl: "http://127.0.0.1:8080", bearerToken: "secret-token", allowInsecureLoopback: true,
  maxResponseBytes,
});
const entry = (seq: bigint, ordinal: bigint): Record<string, unknown> => ({
  audit: { id: `query-audit:${executionId}:${ordinal}`, tenant_id: "tenant-a", action: "query_page_prepared",
    subject: "auditor-a", object_ids: [], outcome: "committed", timestamp: 0n, commit_seq: seq },
  page: { execution_id: executionId, page_ordinal: ordinal, identity_digest: digest,
    rule_stamp: { generation: 1n, digest }, authorization_digest: digest, plan_digest: digest,
    snapshot_seq: 1n, request_digest: digest, publication: "materialized_page", row_count: 2n,
    result_digest: digest },
});
const response = (value: unknown): TransportResponse => raw(encodeExactJson(value));
function raw(body: string): TransportResponse {
  return new TransportResponse(200, { "content-type": "application/json", "x-cognivium-protocol-version": "1" }, encoder.encode(body));
}
class FakeTransport implements Transport {
  readonly requests: TransportRequest[] = [];
  constructor(readonly responses: TransportResponse[]) {}
  execute(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    const next = this.responses.shift();
    if (next === undefined) throw new Error("unexpected request");
    return Promise.resolve(next);
  }
}

test("fixed-head pages are exact, immutable GET responses with explicit empty terminator", async () => {
  const first = { through_seq: max, entries: [entry(10n, 0n)], next_after_seq: 10n };
  const terminal = { through_seq: max, entries: [], next_after_seq: null };
  const transport = new FakeTransport([raw(encodeExactJson(first).replace('"timestamp":0', '"timestamp":-9223372036854775808')),
    response(terminal)]);
  const client = new Client(config(), { transport });
  const page = await client.queryAuditHistory({ maxRows: 1, afterSeq: 0n }, "tenant-a");
  assert.equal(page.throughSeq, max);
  assert.equal(page.entries[0]?.audit.timestamp, -9223372036854775808n);
  assert.equal(page.entries[0]?.page.ruleStamp.generation, 1n);
  assert.ok(Object.isFrozen(page.entries));
  assert.ok(Object.isFrozen(page.entries[0]?.page.identityDigest));
  const end = await client.queryAuditHistory({ throughSeq: page.throughSeq, afterSeq: page.nextAfterSeq ?? 0n, maxRows: 1 }, "tenant-a");
  assert.deepEqual(end.entries, []);
  assert.equal(end.nextAfterSeq, null);
  assert.equal(new URL(transport.requests[1]?.url ?? "").searchParams.get("through_seq"), String(max));
  for (const request of transport.requests) {
    assert.equal(request.method, "GET");
    assert.equal(request.body(), null);
    assert.equal(request.headers()["idempotency-key"], undefined);
  }
});

test("invalid requests fail locally before transport", async () => {
  const transport = new FakeTransport([]);
  const client = new Client(config(), { transport });
  const requests: unknown[] = [
    { afterSeq: -1n }, { afterSeq: max + 1n }, { afterSeq: Number.MAX_SAFE_INTEGER + 1 },
    { afterSeq: null }, { maxRows: 0 }, { maxRows: 257 }, { maxRows: true },
    { maxMaterializedBytes: 0 }, { maxMaterializedBytes: 16 * 1024 * 1024 + 1 },
    { deadlineMs: 0 }, { deadlineMs: 30001 }, { afterSeq: 3n, throughSeq: 2n },
    { throughSeq: 0 }, { private: true }, null,
  ];
  for (const request of requests) {
    await assert.rejects(client.queryAuditHistory(request as QueryAuditReadRequest, "tenant-a"), InvalidRequestError);
  }
  await assert.rejects(client.queryAuditHistory({}, ""), InvalidRequestError);
  assert.equal(transport.requests.length, 0);
});

test("closed response and envelope reject tampering, including duplicate keys", async () => {
  const original = { through_seq: 10n, entries: [entry(10n, 0n)], next_after_seq: 10n };
  const cases: unknown[] = [
    { ...original, through_seq: 9n }, { ...original, next_after_seq: 9n },
    { ...original, unknown: 1n }, { ...original, entries: [entry(10n, 0n), entry(10n, 1n)] },
    { ...original, entries: [{ ...entry(10n, 0n), private: true }] },
    { ...original, entries: [{ ...entry(10n, 0n), audit: { ...(entry(10n, 0n).audit as object), tenant_id: "tenant-b" } }] },
    { ...original, entries: [{ ...entry(10n, 0n), page: { ...(entry(10n, 0n).page as object), identity_digest: [1n] } }] },
    { ...original, entries: [{ ...entry(10n, 0n), page: { ...(entry(10n, 0n).page as object), row_count: 10001n } }] },
    { ...original, entries: [{ ...entry(10n, 0n), audit: { ...(entry(10n, 0n).audit as object), hook: {} } }] },
  ];
  for (const value of cases) {
    const client = new Client(config(), { transport: new FakeTransport([response(value)]) });
    await assert.rejects(client.queryAuditHistory({ throughSeq: 10n, maxRows: 2 }, "tenant-a"), ProtocolError);
  }
  for (const body of [
    '{"through_seq":10,"through_seq":10,"entries":[],"next_after_seq":null}',
    '{"through_seq":10,"entries":[],"next_after_seq":null,"extra":1}',
    '{"through_seq":10.0,"entries":[],"next_after_seq":null}',
    '{"through_seq":18446744073709551616,"entries":[],"next_after_seq":null}',
  ]) {
    await assert.rejects(new Client(config(), { transport: new FakeTransport([raw(body)]) })
      .queryAuditHistory({}, "tenant-a"), ProtocolError);
  }
});

test("signed integers are scoped to Query audit parser and transport cap stays independent", async () => {
  assert.throws(() => parseExactJson(encoder.encode("-1")), ProtocolError);
  assert.equal(parseExactJson(encoder.encode("-9223372036854775808"), { signedNumbers: true }), -9223372036854775808n);
  for (const body of ["-0", "-9223372036854775809", "1e1", '"\\ud800"']) {
    assert.throws(() => parseExactJson(encoder.encode(body), { signedNumbers: true }), ProtocolError);
  }
  const large = response({ through_seq: 0n, entries: [], next_after_seq: null });
  await assert.rejects(new Client(config(32), { transport: new FakeTransport([large]) })
    .queryAuditHistory({ maxMaterializedBytes: 1 }, "tenant-a"), ResponseTooLargeError);
  assert.equal(JSON.stringify(config().toJSON()).includes("secret-token"), false);
});
