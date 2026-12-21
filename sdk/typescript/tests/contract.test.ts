import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import test from "node:test";

import { ClientConfig, ConfigurationError, InvalidRequestError } from "../src/index.js";
import {
  ACK_OUTBOX,
  CONSOLIDATE_MEMORY,
  GRAPH_RAG,
  INGEST,
  QUERY,
  QUERY_PAGE,
  QUERY_SQL,
  REAP_EXPIRED_MEMORIES,
  RECORD_MEMORY_FEEDBACK,
  RECORD_REVIEWED_MEMORY_FEEDBACK,
  REGISTER_CONTEXT,
  SEARCH_MEMORIES,
  SEARCH_MEMORY_FEEDBACK,
  UPSERT_MEMORY,
  UPSERT_SEMANTIC_DOCUMENT,
  adjudicateMemoryFeedback,
  deleteMemory,
  establishDeletionHold,
  getDeletionRecord,
  getMemoryConsolidation,
  getMemoryFeedback,
  getMemoryFeedbackAdjudication,
  listMemories,
  outbox,
  releaseDeletionHold,
  semanticExport,
  searchMemoryFeedbackAdjudications,
  type Endpoint,
} from "../src/endpoints.js";
import { isBearerCredential } from "../src/credentials.js";
import { schemaPageEndpoint } from "../src/schema-page.js";
import { projectionRowsPageEndpoint, semanticDerivedPageEndpoint } from "../src/semantic-page.js";

interface ManifestRecord {
  readonly name: string;
  readonly method: string;
  readonly path?: string;
  readonly path_template?: string;
  readonly body: string;
  readonly requires_idempotency: boolean;
  readonly response: string;
}

test("endpoint manifest is exactly implemented", async () => {
  const path = resolve(process.cwd(), "../contract/v1-endpoints.json");
  const manifest = JSON.parse(await readFile(path, "utf8")) as {
    schema_version: number;
    protocol_version: string;
    endpoints: ManifestRecord[];
  };
  assert.equal(manifest.schema_version, 1);
  assert.equal(manifest.protocol_version, "1");
  const implemented: Endpoint[] = [
    INGEST,
    QUERY,
    QUERY_PAGE,
    QUERY_SQL,
    GRAPH_RAG,
    REGISTER_CONTEXT,
    schemaPageEndpoint("context"),
    schemaPageEndpoint("shape_set"),
    schemaPageEndpoint("ontology"),
    schemaPageEndpoint("projection_set"),
    semanticDerivedPageEndpoint("{id}"),
    projectionRowsPageEndpoint("{id}"),
    UPSERT_SEMANTIC_DOCUMENT,
    UPSERT_MEMORY,
    listMemories(),
    SEARCH_MEMORIES,
    REAP_EXPIRED_MEMORIES,
    deleteMemory("{id}"),
    RECORD_MEMORY_FEEDBACK,
    RECORD_REVIEWED_MEMORY_FEEDBACK,
    SEARCH_MEMORY_FEEDBACK,
    getMemoryFeedback("{id}"),
    adjudicateMemoryFeedback("{id}"),
    getMemoryFeedbackAdjudication("{id}"),
    searchMemoryFeedbackAdjudications("{id}"),
    CONSOLIDATE_MEMORY,
    getMemoryConsolidation("{id}"),
    outbox(),
    ACK_OUTBOX,
    semanticExport("{id}"),
  ];
  const records = new Map(manifest.endpoints.map((record) => [record.name, record]));
  assert.deepEqual(
    implemented.map((endpoint) => endpoint.name).sort(),
    [...records.keys()].sort(),
  );
  for (const endpoint of implemented) {
    const record = records.get(endpoint.name);
    assert.ok(record);
    assert.equal(endpoint.method, record.method);
    assert.equal(endpoint.body, record.body);
    assert.equal(endpoint.requiresIdempotency, record.requires_idempotency);
    assert.equal(endpoint.response, record.response);
    const expected = record.path ?? record.path_template?.replace("{id}", "%7Bid%7D");
    assert.equal(endpoint.pathAndQuery.split("?", 1)[0], expected);
  }
});

test("configuration is secure, explicit and redacted", () => {
  const config = new ClientConfig({ baseUrl: "https://db.example", bearerToken: "secret-token" });
  assert.equal(config.baseUrl, "https://db.example");
  assert.doesNotMatch(JSON.stringify(config), /secret-token/u);
  assert.throws(
    () => new ClientConfig({ baseUrl: "http://db.example", bearerToken: "secret-token", allowInsecureLoopback: true }),
    ConfigurationError,
  );
  for (const baseUrl of [
    "https://user@db.example",
    "https://db.example/root",
    "https://db.example?x=1",
    "https://db.example#fragment",
    "https://db.example\n",
  ]) {
    assert.throws(() => new ClientConfig({ baseUrl, bearerToken: "secret-token" }), ConfigurationError);
  }
  const loaded = ClientConfig.fromEnvironment({
    environment: { DATABASE_ORIGIN: "http://localhost:8080", DATABASE_TOKEN: "secret-token" },
    baseUrlVariable: "DATABASE_ORIGIN",
    tokenVariable: "DATABASE_TOKEN",
    allowInsecureLoopback: true,
  });
  assert.equal(loaded.baseUrl, "http://localhost:8080");
});

test("shared bearer credential oracle is exact", async () => {
  const path = resolve(process.cwd(), "../contract/v1-credentials.json");
  const contract = JSON.parse(await readFile(path, "utf8")) as {
    schema_version: number;
    cases: Array<{
      readonly name: string;
      readonly value: string;
      readonly repeat?: number;
      readonly valid: boolean;
    }>;
  };
  assert.equal(contract.schema_version, 1);
  for (const item of contract.cases) {
    assert.equal(isBearerCredential(item.value.repeat(item.repeat ?? 1)), item.valid, item.name);
  }
});

test("governance endpoints match the golden paths", async () => {
  const path = resolve(process.cwd(), "../contract/v1-golden.json");
  const golden = JSON.parse(await readFile(path, "utf8")) as {
    deletion_hold_paths: { readonly id: string; readonly establish: string; readonly release: string };
  };
  const hold = golden.deletion_hold_paths;
  const deletion = (golden as unknown as {
    deletion_record_path: { readonly id: string; readonly path_and_query: string };
  }).deletion_record_path;
  assert.equal(getDeletionRecord(deletion.id).pathAndQuery, deletion.path_and_query);
  const establish = establishDeletionHold(hold.id);
  const release = releaseDeletionHold(hold.id);
  assert.equal(establish.pathAndQuery, hold.establish);
  assert.equal(release.pathAndQuery, hold.release);
  assert.equal(establish.requiresApproval, true);
  assert.equal(release.requiresApproval, true);
});

test("path, query and endpoint limits fail before transport", () => {
  assert.equal(listMemories("agent/a").pathAndQuery, "/v1/memories?agent_id=agent%2Fa");
  assert.equal(deleteMemory("memory/a?b").pathAndQuery, "/v1/memories/memory%2Fa%3Fb");
  assert.equal(
    getMemoryFeedback("feedback/a?b").pathAndQuery,
    "/v1/memory-feedback/feedback%2Fa%3Fb",
  );
  assert.equal(
    adjudicateMemoryFeedback("feedback/a?b").pathAndQuery,
    "/v1/memory-feedback/feedback%2Fa%3Fb/adjudications",
  );
  assert.equal(
    getMemoryFeedbackAdjudication("feedback/a?b").pathAndQuery,
    "/v1/memory-feedback/feedback%2Fa%3Fb/adjudication",
  );
  assert.equal(
    searchMemoryFeedbackAdjudications("feedback/a?b").pathAndQuery,
    "/v1/memory-feedback/feedback%2Fa%3Fb/adjudications/search",
  );
  assert.throws(() => outbox({ limit: 0 }), InvalidRequestError);
  assert.throws(() => semanticExport("document", { maximumBytes: 0 }), InvalidRequestError);
  assert.throws(() => getMemoryConsolidation(""), InvalidRequestError);
  assert.throws(() => adjudicateMemoryFeedback(""), InvalidRequestError);
});
