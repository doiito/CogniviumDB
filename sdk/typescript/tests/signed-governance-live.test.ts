import assert from "node:assert/strict";
import { readFileSync, statSync } from "node:fs";
import test from "node:test";

import { Client, ClientConfig, type JsonObject, type JsonValue } from "../src/index.js";

const SCENARIO_ENVIRONMENT = "COGNIVIUM_SIGNED_SDK_SCENARIO";
const scenarioPath = process.env[SCENARIO_ENVIRONMENT];

interface Scenario {
  readonly format: string;
  readonly base_url: string;
  readonly deletion_id: string;
  readonly initial_revision: number;
  readonly initial_revision_commit_seq: number;
  readonly source: string;
  readonly reason: string;
  readonly initiator_bearer_token: string;
  readonly approval_bearer_token: string;
  readonly reader_bearer_token: string;
}

test("signed dual approval governance against production daemon", { skip: scenarioPath === undefined }, async () => {
  assert.ok(scenarioPath);
  const scenario = loadScenario(scenarioPath);
  const client = new Client(
    new ClientConfig({
      baseUrl: scenario.base_url,
      bearerToken: scenario.initiator_bearer_token,
      requestTimeoutMs: 10_000,
      allowInsecureLoopback: true,
    }),
  );
  const establish = {
    source: scenario.source,
    reason: scenario.reason,
    expected_revision: scenario.initial_revision,
    expected_revision_commit_seq: scenario.initial_revision_commit_seq,
  } satisfies JsonObject;
  const first = record(
    await client.establishDeletionHold(scenario.deletion_id, establish, {
      approvalBearerToken: scenario.approval_bearer_token,
    }),
  );
  const establishCommit = receipt(first, scenario.initial_revision + 1, false);
  assert.ok(establishCommit > scenario.initial_revision_commit_seq);
  const replay = record(
    await client.establishDeletionHold(scenario.deletion_id, establish, {
      approvalBearerToken: scenario.approval_bearer_token,
    }),
  );
  sameReceipt(first, replay);
  assert.equal(receipt(replay, scenario.initial_revision + 1, true), establishCommit);

  const release = {
    expected_revision: scenario.initial_revision + 1,
    expected_revision_commit_seq: establishCommit,
  } satisfies JsonObject;
  const released = record(
    await client.releaseDeletionHold(scenario.deletion_id, release, {
      approvalBearerToken: scenario.approval_bearer_token,
    }),
  );
  const releaseCommit = receipt(released, scenario.initial_revision + 2, false);
  assert.equal(releaseCommit, establishCommit + 1);
  const releaseReplay = record(
    await client.releaseDeletionHold(scenario.deletion_id, release, {
      approvalBearerToken: scenario.approval_bearer_token,
    }),
  );
  sameReceipt(released, releaseReplay);
  assert.equal(receipt(releaseReplay, scenario.initial_revision + 2, true), releaseCommit);

  const reader = new Client(
    new ClientConfig({
      baseUrl: scenario.base_url,
      bearerToken: scenario.reader_bearer_token,
      requestTimeoutMs: 10_000,
      allowInsecureLoopback: true,
    }),
  );
  const finalRecord = record(await reader.getDeletionRecord(scenario.deletion_id));
  assert.equal(finalRecord.revision, scenario.initial_revision + 2);
  assert.equal(finalRecord.revision_commit_seq, releaseCommit);
  assert.equal("hold" in finalRecord, false);
});

function loadScenario(path: string): Scenario {
  const metadata = statSync(path);
  assert.ok(metadata.isFile());
  assert.equal(metadata.mode & 0o777, 0o600);
  assert.ok(metadata.size > 0 && metadata.size <= 64 * 1024);
  const parsed: unknown = JSON.parse(readFileSync(path, "utf8"));
  assert.ok(parsed !== null && typeof parsed === "object" && !Array.isArray(parsed));
  const value = parsed as Readonly<Record<string, unknown>>;
  assert.deepEqual(Object.keys(value).sort(), [
    "approval_bearer_token",
    "base_url",
    "deletion_id",
    "format",
    "initial_revision",
    "initial_revision_commit_seq",
    "initiator_bearer_token",
    "reader_bearer_token",
    "reason",
    "source",
  ]);
  assert.equal(value.format, "cognivium.signed-sdk-governance-e2e.v1");
  for (const name of [
    "base_url",
    "deletion_id",
    "source",
    "reason",
    "initiator_bearer_token",
    "approval_bearer_token",
    "reader_bearer_token",
  ] as const) {
    assert.equal(typeof value[name], "string");
    assert.ok((value[name] as string).length > 0);
  }
  for (const name of ["initial_revision", "initial_revision_commit_seq"] as const) {
    assert.ok(Number.isSafeInteger(value[name]) && (value[name] as number) > 0);
  }
  return value as unknown as Scenario;
}

function record(value: JsonValue): Readonly<Record<string, JsonValue>> {
  assert.ok(value !== null && typeof value === "object" && !Array.isArray(value));
  return value;
}

function receipt(
  value: Readonly<Record<string, JsonValue>>,
  version: number,
  replay: boolean,
): number {
  assert.equal(typeof value.id, "string");
  assert.equal(typeof value.trace_id, "string");
  assert.equal(value.version, version);
  assert.equal(value.idempotent_replay, replay);
  assert.equal(typeof value.commit_seq, "number");
  assert.ok(Number.isSafeInteger(value.commit_seq) && (value.commit_seq as number) > 0);
  return value.commit_seq as number;
}

function sameReceipt(
  first: Readonly<Record<string, JsonValue>>,
  second: Readonly<Record<string, JsonValue>>,
): void {
  for (const field of ["id", "version", "commit_seq", "trace_id"] as const) {
    assert.equal(second[field], first[field]);
  }
}
