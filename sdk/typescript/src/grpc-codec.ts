import {
  InvalidRequestError,
  ProtocolError,
  ResponseTooLargeError,
} from "./errors.js";

export const GRPC_METHOD_PATH = "/cognivium.query.v1.QueryService/StreamPages";
export const GRPC_PROTO_SHA256 = "27c7d397d5eaa4610717837b21206866faebb99f53e6c7b995ae6af8363cca65";

const QUERY_JSON_TAG = 0x0a;
const PAGE_ROWS_TAG = 0x10;
const EXECUTION_TAG = 0x18;
const PAGE_JSON_TAG = 0x0a;

export function encodeStreamPagesRequest(
  queryJson: Uint8Array,
  pageRows: number,
  execution: number,
): Buffer {
  if (!(queryJson instanceof Uint8Array) || queryJson.byteLength === 0) {
    throw new InvalidRequestError("gRPC query JSON must be non-empty bytes");
  }
  if (!Number.isSafeInteger(queryJson.byteLength) || queryJson.byteLength > 0xffff_ffff) {
    throw new InvalidRequestError("gRPC query JSON length is invalid");
  }
  if (!Number.isSafeInteger(pageRows) || pageRows < 1 || pageRows > 4096) {
    throw new InvalidRequestError("pageRows must be within 1..=4096");
  }
  if (!Number.isSafeInteger(execution) || execution < 1 || execution > 3) {
    throw new InvalidRequestError("gRPC execution is invalid");
  }
  const queryLength = encodeVarint(queryJson.byteLength);
  const rows = encodeVarint(pageRows);
  return Buffer.concat([
    Buffer.from([QUERY_JSON_TAG]),
    queryLength,
    Buffer.from(queryJson),
    Buffer.from([PAGE_ROWS_TAG]),
    rows,
    Buffer.from([EXECUTION_TAG, execution]),
  ]);
}

export function decodeQueryPageMessage(message: Uint8Array, maximumPageBytes: number): Uint8Array {
  if (!(message instanceof Uint8Array) || message.byteLength === 0) {
    throw new ProtocolError("gRPC QueryPage protobuf is empty");
  }
  if (!Number.isSafeInteger(maximumPageBytes) || maximumPageBytes < 1) {
    throw new ProtocolError("gRPC QueryPage byte boundary is invalid");
  }
  let offset = 0;
  const tag = readVarint(message, offset);
  offset = tag.next;
  if (tag.value !== PAGE_JSON_TAG) {
    throw new ProtocolError("gRPC QueryPage protobuf has an unknown field");
  }
  const length = readVarint(message, offset);
  offset = length.next;
  if (length.value > maximumPageBytes) throw new ResponseTooLargeError(maximumPageBytes);
  if (length.value === 0 || length.value !== message.byteLength - offset) {
    throw new ProtocolError("gRPC QueryPage protobuf length is invalid");
  }
  return Buffer.from(message.subarray(offset));
}

export function encodeGrpcFrame(message: Uint8Array): Buffer {
  if (!(message instanceof Uint8Array) || message.byteLength > 0xffff_ffff) {
    throw new InvalidRequestError("gRPC message length is invalid");
  }
  const frame = Buffer.allocUnsafe(5 + message.byteLength);
  frame[0] = 0;
  frame.writeUInt32BE(message.byteLength, 1);
  frame.set(message, 5);
  return frame;
}

export class GrpcFrameDecoder {
  readonly #maximumMessageBytes: number;
  readonly #header = Buffer.alloc(5);
  #headerOffset = 0;
  #message: Buffer | null = null;
  #messageOffset = 0;

  constructor(maximumMessageBytes: number) {
    if (!Number.isSafeInteger(maximumMessageBytes) || maximumMessageBytes < 1) {
      throw new InvalidRequestError("gRPC message byte boundary must be positive");
    }
    this.#maximumMessageBytes = maximumMessageBytes;
  }

  push(chunk: Uint8Array): readonly Buffer[] {
    if (!(chunk instanceof Uint8Array)) throw new ProtocolError("gRPC DATA chunk is not bytes");
    const messages: Buffer[] = [];
    let offset = 0;
    while (offset < chunk.byteLength) {
      if (this.#message === null) {
        const count = Math.min(5 - this.#headerOffset, chunk.byteLength - offset);
        this.#header.set(chunk.subarray(offset, offset + count), this.#headerOffset);
        this.#headerOffset += count;
        offset += count;
        if (this.#headerOffset !== 5) continue;
        if (this.#header[0] !== 0) {
          throw new ProtocolError("compressed gRPC responses are not accepted");
        }
        const length = this.#header.readUInt32BE(1);
        if (length > this.#maximumMessageBytes) {
          throw new ResponseTooLargeError(this.#maximumMessageBytes);
        }
        this.#headerOffset = 0;
        if (length === 0) {
          messages.push(Buffer.alloc(0));
          continue;
        }
        this.#message = Buffer.allocUnsafe(length);
        this.#messageOffset = 0;
      }
      const message = this.#message;
      if (message === null) continue;
      const count = Math.min(message.byteLength - this.#messageOffset, chunk.byteLength - offset);
      message.set(chunk.subarray(offset, offset + count), this.#messageOffset);
      this.#messageOffset += count;
      offset += count;
      if (this.#messageOffset === message.byteLength) {
        messages.push(message);
        this.#message = null;
        this.#messageOffset = 0;
      }
    }
    return messages;
  }

  finish(): void {
    if (this.#headerOffset !== 0 || this.#message !== null) {
      throw new ProtocolError("gRPC response ended with a truncated frame");
    }
  }
}

function encodeVarint(value: number): Buffer {
  const bytes: number[] = [];
  let remaining = value;
  do {
    const low = remaining % 128;
    remaining = Math.floor(remaining / 128);
    bytes.push(low | (remaining === 0 ? 0 : 0x80));
  } while (remaining !== 0);
  return Buffer.from(bytes);
}

function readVarint(bytes: Uint8Array, start: number): { readonly value: number; readonly next: number } {
  let value = 0;
  let multiplier = 1;
  let offset = start;
  for (let index = 0; index < 5; index += 1) {
    const byte = bytes[offset];
    if (byte === undefined) throw new ProtocolError("gRPC protobuf varint is truncated");
    offset += 1;
    value += (byte & 0x7f) * multiplier;
    if ((byte & 0x80) === 0) {
      if (index > 0 && byte === 0) {
        throw new ProtocolError("gRPC protobuf varint is not canonical");
      }
      if (!Number.isSafeInteger(value) || value > 0xffff_ffff) {
        throw new ProtocolError("gRPC protobuf varint overflows uint32");
      }
      return { value, next: offset };
    }
    multiplier *= 128;
  }
  throw new ProtocolError("gRPC protobuf varint overflows uint32");
}
