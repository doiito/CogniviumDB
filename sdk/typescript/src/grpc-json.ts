import { ProtocolError, ResponseTooLargeError } from "./errors.js";
import type { JsonValue } from "./models.js";
import { parseQueryPage, type QueryPage } from "./pagination.js";

const MAXIMUM_JSON_DEPTH = 128;
const MAXIMUM_JSON_NODES = 1_000_000;

export function parseGrpcQueryPageJson(body: Uint8Array, maximumBytes: number): QueryPage {
  if (!(body instanceof Uint8Array) || !Number.isSafeInteger(maximumBytes) || maximumBytes < 1) {
    throw new ProtocolError("gRPC query page byte boundary is invalid");
  }
  if (body.byteLength > maximumBytes) throw new ResponseTooLargeError(maximumBytes);
  if (body.byteLength === 0) throw new ProtocolError("gRPC query page JSON is empty");
  return parseQueryPage(parseBoundedJson(body));
}

function parseBoundedJson(body: Uint8Array): JsonValue {
  try {
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(body);
    let position = 0;
    let nodes = 0;
    const invalid = (): never => { throw new ProtocolError("invalid bounded gRPC page JSON"); };
    const whitespace = (): void => {
      while (" \t\r\n".includes(text[position] ?? "\0")) position += 1;
    };
    const string = (): string => {
      const start = position;
      position += 1;
      while (position < text.length) {
        const character = text[position];
        if (character === undefined || character.charCodeAt(0) < 0x20) return invalid();
        position += 1;
        if (character === '"') {
          const decoded = JSON.parse(text.slice(start, position)) as string;
          if (!hasValidSurrogates(decoded)) return invalid();
          return decoded;
        }
        if (character !== "\\") continue;
        const escape = text[position];
        if (escape === undefined) return invalid();
        position += 1;
        if (escape === "u") {
          const digits = text.slice(position, position + 4);
          if (!/^[0-9a-fA-F]{4}$/u.test(digits)) return invalid();
          position += 4;
        } else if (!'"\\/bfnrt'.includes(escape)) {
          return invalid();
        }
      }
      return invalid();
    };
    const value = (depth: number): JsonValue => {
      nodes += 1;
      if (nodes > MAXIMUM_JSON_NODES || depth > MAXIMUM_JSON_DEPTH) return invalid();
      whitespace();
      const character = text[position];
      if (character === '"') return string();
      if (character === "[" || character === "{") {
        if (depth >= MAXIMUM_JSON_DEPTH) return invalid();
        position += 1;
        const array: JsonValue[] = [];
        const object: Record<string, JsonValue> = Object.create(null) as Record<string, JsonValue>;
        const end = character === "[" ? "]" : "}";
        whitespace();
        if (text[position] !== end) {
          for (;;) {
            whitespace();
            if (character === "[") {
              array.push(value(depth + 1));
            } else {
              if (text[position] !== '"') return invalid();
              const key = string();
              if (Object.hasOwn(object, key)) return invalid();
              whitespace();
              if (text[position] !== ":") return invalid();
              position += 1;
              object[key] = value(depth + 1);
            }
            whitespace();
            if (text[position] !== ",") break;
            position += 1;
          }
        }
        if (text[position] !== end) return invalid();
        position += 1;
        if (character === "[") return Object.freeze(array) as unknown as JsonValue;
        return Object.freeze(object);
      }
      for (const [literal, result] of [
        ["null", null],
        ["true", true],
        ["false", false],
      ] as const) {
        if (text.startsWith(literal, position)) {
          position += literal.length;
          return result;
        }
      }
      const start = position;
      while (position < text.length && /[0-9eE+.-]/u.test(text[position] ?? "")) position += 1;
      const token = text.slice(start, position);
      if (!/^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$/u.test(token)) return invalid();
      const number = Number(token);
      if (!Number.isFinite(number) || (Number.isInteger(number) && !Number.isSafeInteger(number))) {
        return invalid();
      }
      return number;
    };
    const output = value(0);
    whitespace();
    if (position !== text.length) return invalid();
    return output;
  } catch (error: unknown) {
    if (error instanceof ProtocolError) throw error;
    throw new ProtocolError("invalid bounded gRPC page JSON");
  }
}

function hasValidSurrogates(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const unit = value.charCodeAt(index);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (next < 0xdc00 || next > 0xdfff) return false;
      index += 1;
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      return false;
    }
  }
  return true;
}
