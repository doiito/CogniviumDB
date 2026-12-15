import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { resolve } from "node:path";
import test from "node:test";

import {
  GRPC_METHOD_PATH,
  GRPC_PROTO_SHA256,
  GrpcFrameDecoder,
  decodeQueryPageMessage,
  encodeGrpcFrame,
  encodeStreamPagesRequest,
} from "../src/grpc-codec.js";
import { parseGrpcQueryPageJson } from "../src/grpc-json.js";
import { ProtocolError, ResponseTooLargeError } from "../src/index.js";

interface SchemaLock {
  readonly schema_version: number;
  readonly proto: string;
  readonly sha256: string;
  readonly method: string;
  readonly golden: {
    readonly query_json_utf8: string;
    readonly page_rows: number;
    readonly execution: number;
    readonly request_hex: string;
    readonly page_json_utf8: string;
    readonly response_hex: string;
  };
}

async function schemaLock(): Promise<SchemaLock> {
  return JSON.parse(
    await readFile(resolve(process.cwd(), "grpc-schema.json"), "utf8"),
  ) as SchemaLock;
}

test("gRPC codec is bound to the canonical proto and generated golden vectors", async () => {
  const lock = await schemaLock();
  assert.equal(lock.schema_version, 1);
  assert.equal(lock.proto, "proto/cognivium/query/v1/query.proto");
  assert.equal(GRPC_PROTO_SHA256, lock.sha256);
  assert.equal(GRPC_METHOD_PATH, lock.method);
  const request = encodeStreamPagesRequest(
    Buffer.from(lock.golden.query_json_utf8),
    lock.golden.page_rows,
    lock.golden.execution,
  );
  assert.equal(request.toString("hex"), lock.golden.request_hex);
  assert.equal(
    Buffer.from(decodeQueryPageMessage(Buffer.from(lock.golden.response_hex, "hex"), 4096)).toString(),
    lock.golden.page_json_utf8,
  );
});

test("gRPC framing accepts every split and coalesced messages", () => {
  const first = encodeGrpcFrame(Buffer.from([0x0a, 0x01, 0x61]));
  const second = encodeGrpcFrame(Buffer.from([0x0a, 0x01, 0x62]));
  const combined = Buffer.concat([first, second]);
  for (let split = 0; split <= combined.length; split += 1) {
    const decoder = new GrpcFrameDecoder(32);
    const messages = [
      ...decoder.push(combined.subarray(0, split)),
      ...decoder.push(combined.subarray(split)),
    ];
    decoder.finish();
    assert.deepEqual(messages.map((message) => message.toString("hex")), ["0a0161", "0a0162"]);
  }
});

test("gRPC framing and protobuf reject compression, truncation and non-canonical input", () => {
  const compressed = encodeGrpcFrame(Buffer.from([0x0a, 0x00]));
  compressed[0] = 1;
  assert.throws(() => new GrpcFrameDecoder(32).push(compressed), ProtocolError);
  assert.throws(() => new GrpcFrameDecoder(1).push(encodeGrpcFrame(Buffer.from([1, 2]))), ResponseTooLargeError);
  const truncated = new GrpcFrameDecoder(32);
  truncated.push(Buffer.from([0, 0, 0, 0, 2, 1]));
  assert.throws(() => truncated.finish(), ProtocolError);
  assert.throws(() => decodeQueryPageMessage(Buffer.from([0x0a, 0x81, 0x00, 0x61]), 32), ProtocolError);
  assert.throws(() => decodeQueryPageMessage(Buffer.from([0x12, 0x01, 0x61]), 32), ProtocolError);
});

test("gRPC page JSON is bounded, duplicate-safe and precision-safe", () => {
  const page = parseGrpcQueryPageJson(
    Buffer.from('{"rows":[{"id":"resource-a","score":1.5}],"continuation":null,"complete":true}'),
    4096,
  );
  assert.equal(page.complete, true);
  assert.equal(page.rows.length, 1);
  for (const invalid of [
    '{"rows":[],"rows":[],"continuation":null,"complete":true}',
    '{"rows":[9007199254740992],"continuation":null,"complete":true}',
    '{"rows":[],"continuation":null,"complete":true} trailing',
  ]) {
    assert.throws(() => parseGrpcQueryPageJson(Buffer.from(invalid), 4096), ProtocolError);
  }
  assert.throws(
    () => parseGrpcQueryPageJson(Buffer.alloc(4097, 0x20), 4096),
    ResponseTooLargeError,
  );
});
