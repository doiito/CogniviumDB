import {
  closeSync,
  constants,
  fstatSync,
  lstatSync,
  openSync,
  readSync,
} from "node:fs";
import process from "node:process";

import {
  ClientConfig,
  GrpcQueryClient,
  GrpcServerError,
  InvalidRequestError,
  TransportError,
} from "../dist/index.js";

const MAXIMUM_SCENARIO_BYTES = 16 * 1024;
const QUERY = Object.freeze({
  cypher: "MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 4",
  deadline_ms: 30_000,
});

function readScenario(path) {
  if (typeof path !== "string" || !path.startsWith("/") || path.includes("\0")) {
    throw new Error("scenario path is invalid");
  }
  const before = lstatSync(path, { bigint: true });
  if (!before.isFile() || before.isSymbolicLink() || before.size <= 0n
      || before.size > BigInt(MAXIMUM_SCENARIO_BYTES)
      || Number(before.mode & 0o777n) !== 0o600) {
    throw new Error("scenario metadata is invalid");
  }
  const descriptor = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const opened = fstatSync(descriptor, { bigint: true });
    if (!sameIdentity(before, opened)) throw new Error("scenario identity changed");
    const body = Buffer.allocUnsafe(Number(opened.size));
    let offset = 0;
    while (offset < body.length) {
      const count = readSync(descriptor, body, offset, body.length - offset, offset);
      if (count === 0) throw new Error("scenario ended early");
      offset += count;
    }
    const after = fstatSync(descriptor, { bigint: true });
    const named = lstatSync(path, { bigint: true });
    if (!sameIdentity(before, after) || !sameIdentity(before, named)) {
      throw new Error("scenario identity changed");
    }
    const value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(body));
    const keys = Object.keys(value).sort();
    const expected = [
      "base_url",
      "bearer_token",
      "client_certificate_file",
      "client_private_key_file",
      "expected_statuses",
      "mode",
      "server_ca_file",
    ];
    if (JSON.stringify(keys) !== JSON.stringify(expected)) throw new Error("scenario shape is invalid");
    return value;
  } finally {
    closeSync(descriptor);
  }
}

function sameIdentity(left, right) {
  return left.dev === right.dev && left.ino === right.ino && left.size === right.size
    && left.mtimeNs === right.mtimeNs && left.ctimeNs === right.ctimeNs;
}

function clientConfig(scenario) {
  for (const name of [
    "base_url",
    "bearer_token",
    "client_certificate_file",
    "client_private_key_file",
    "server_ca_file",
  ]) {
    if (typeof scenario[name] !== "string") throw new Error("scenario string is invalid");
  }
  return new ClientConfig({
    baseUrl: scenario.base_url,
    bearerToken: scenario.bearer_token,
    requestTimeoutMs: 10_000,
    serverCaFile: scenario.server_ca_file,
    clientCertificateFile: scenario.client_certificate_file,
    clientPrivateKeyFile: scenario.client_private_key_file,
    serverName: "localhost",
  });
}

function expectedStatuses(scenario) {
  if (!Array.isArray(scenario.expected_statuses) || scenario.expected_statuses.length === 0
      || scenario.expected_statuses.some((item) => typeof item !== "string")) {
    throw new Error("expected statuses are invalid");
  }
  return new Set(scenario.expected_statuses);
}

function ids(pages) {
  const result = [];
  for (const page of pages) {
    if (!Array.isArray(page.rows)) throw new Error("page rows are invalid");
    for (const row of page.rows) {
      if (typeof row !== "object" || row === null || Array.isArray(row) || typeof row.id !== "string") {
        throw new Error("query row is invalid");
      }
      result.push(row.id);
    }
  }
  return result.sort();
}

async function positive(config) {
  const client = new GrpcQueryClient(config);
  try {
    const pages = [];
    for await (const page of client.streamPages(QUERY, {
      purpose: "research",
      workspace: "space-a",
      pageRows: 1,
      execution: "auto",
    })) pages.push(page);
    if (JSON.stringify(ids(pages)) !== JSON.stringify(["resource-a", "resource-b", "resource-c"])) {
      throw new Error("consumer returned unexpected rows");
    }
  } finally {
    const closing = client.close();
    if (client.close() !== closing) throw new Error("concurrent close did not share completion");
    await closing;
  }
}

async function cancel(config) {
  const client = new GrpcQueryClient(config, { maxConcurrentStreams: 1 });
  try {
    const stream = client.streamPages(QUERY, {
      purpose: "research",
      workspace: "space-a",
      pageRows: 1,
    });
    const first = await stream.next();
    if (first.done || JSON.stringify(ids([first.value])) !== JSON.stringify(["resource-a"])) {
      throw new Error("cancellation did not receive the first page");
    }
    try {
      client.streamPages(QUERY, { purpose: "research", workspace: "space-a", pageRows: 1 });
      throw new Error("active stream did not retain its concurrency slot");
    } catch (error) {
      if (!(error instanceof InvalidRequestError)) throw error;
    }
    stream.close();
    const expires = performance.now() + 1000;
    let replacement;
    for (;;) {
      try {
        replacement = client.streamPages(QUERY, {
          purpose: "research",
          workspace: "space-a",
          pageRows: 1,
        });
        break;
      } catch (error) {
        if (!(error instanceof InvalidRequestError) || performance.now() >= expires) throw error;
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
    }
    const pages = [];
    for await (const page of replacement) pages.push(page);
    if (JSON.stringify(ids(pages)) !== JSON.stringify(["resource-a", "resource-b", "resource-c"])) {
      throw new Error("replacement stream returned unexpected rows");
    }
  } finally {
    await client.close();
  }
}

async function reject(config, expected) {
  const client = new GrpcQueryClient(config);
  let pages = 0;
  try {
    for await (const _page of client.streamPages(QUERY, {
      purpose: "research",
      workspace: "space-a",
      pageRows: 1,
    })) pages += 1;
  } catch (error) {
    if (error instanceof GrpcServerError && pages === 0 && expected.has(error.status)) return;
    if (error instanceof TransportError && pages === 0 && expected.has("TRANSPORT_UNAVAILABLE")) return;
    throw error;
  } finally {
    await client.close();
  }
  throw new Error("rejected stream completed without an error");
}

async function main() {
  if (process.argv.length !== 3) throw new Error("expected one scenario path");
  const scenario = readScenario(process.argv[2]);
  if (typeof scenario.mode !== "string") throw new Error("scenario mode is invalid");
  const config = clientConfig(scenario);
  if (scenario.mode === "positive") await positive(config);
  else if (scenario.mode === "cancel") await cancel(config);
  else if (scenario.mode === "reject") await reject(config, expectedStatuses(scenario));
  else throw new Error("scenario mode is unsupported");
  process.stdout.write(`TYPESCRIPT GRPC LIVE PASS: ${scenario.mode}\n`);
}

try {
  await main();
} catch (error) {
  const name = error instanceof GrpcServerError
    ? `${error.name}:${error.status}`
    : error instanceof Error ? error.name : "UnknownError";
  process.stderr.write(`TYPESCRIPT GRPC LIVE FAIL: ${name}\n`);
  process.exitCode = 1;
}
