import assert from "node:assert/strict";
import test from "node:test";

import { Client, ClientConfig, ProtocolError, ServerError } from "../src/index.js";

const baseUrl = process.env.COGNIVIUM_TS_QUERY_AUDIT_BASE_URL;
const config = (token: string): ClientConfig => {
  assert.ok(baseUrl);
  return new ClientConfig({ baseUrl, bearerToken: token, allowInsecureLoopback: baseUrl.startsWith("http://") });
};

test("signed Query audit pages through actual router", { skip: baseUrl === undefined }, async () => {
  const auditor = new Client(config(process.env.COGNIVIUM_TS_QUERY_AUDIT_TOKEN ?? ""));
  const first = await auditor.queryAuditHistory({ maxRows: 1 }, "tenant-a");
  assert.equal(first.entries.length, 1);
  assert.equal(first.entries[0]?.page.ruleStamp.generation, 1n);
  assert.ok(first.nextAfterSeq);
  const second = await auditor.queryAuditHistory({ throughSeq: first.throughSeq, afterSeq: first.nextAfterSeq, maxRows: 1 }, "tenant-a");
  assert.equal(second.entries.length, 1);
  assert.ok(second.nextAfterSeq);
  assert.ok((second.entries[0]?.audit.commitSeq ?? 0n) > (first.entries[0]?.audit.commitSeq ?? 0n));
  assert.deepEqual(second.entries[0]?.page.ruleStamp, first.entries[0]?.page.ruleStamp);
  const terminal = await auditor.queryAuditHistory({ throughSeq: first.throughSeq, afterSeq: second.nextAfterSeq, maxRows: 1 }, "tenant-a");
  assert.deepEqual(terminal.entries, []);
  assert.equal(terminal.nextAfterSeq, null);
  await assert.rejects(auditor.queryAuditHistory({ maxRows: 1 }, "tenant-b"), ProtocolError);
  auditor.close();

  const foreign = new Client(config(process.env.COGNIVIUM_TS_QUERY_AUDIT_FOREIGN_TOKEN ?? ""));
  const foreignPage = await foreign.queryAuditHistory({ maxRows: 1 }, "tenant-b");
  assert.deepEqual(foreignPage.entries, []);
  foreign.close();

  const reader = new Client(config(process.env.COGNIVIUM_TS_QUERY_AUDIT_READER_TOKEN ?? ""));
  await assert.rejects(reader.queryAuditHistory({ maxRows: 1 }, "tenant-a"), (error: unknown) =>
    error instanceof ServerError && error.status === 403);
  reader.close();
});
