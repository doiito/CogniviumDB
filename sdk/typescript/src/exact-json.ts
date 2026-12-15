import { ProtocolError } from "./errors.js";

/** Integer-only JSON parsed before any Number conversion. Private wire utility. */
export function parseExactJson(body: Uint8Array, options: {
  readonly maxBytes?: number;
  readonly maxNodes?: number;
  readonly signedNumbers?: boolean;
} = {}): unknown {
  if (body.byteLength > (options.maxBytes ?? 131072)) throw new ProtocolError("logical JSON byte limit");
  try {
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(body);
    let position = 0;
    let nodes = 0;
    const invalid = (): never => { throw new ProtocolError("invalid bounded integer JSON"); };
    const space = (): void => {
      while (" \t\r\n".includes(text[position] ?? "\0")) position += 1;
    };
    const string = (): string => {
      const start = position++;
      while (position < text.length) {
        const character = text[position++];
        if (character === "\\") position += 1;
        else if (character === '"') {
          const decoded = JSON.parse(text.slice(start, position)) as string;
          for (const unit of decoded) {
            if (unit.length === 1 && /[\uD800-\uDFFF]/u.test(unit)) return invalid();
          }
          return decoded;
        }
      }
      return invalid();
    };
    const value = (depth: number): unknown => {
      if (++nodes > (options.maxNodes ?? 16384) || depth > 16) return invalid();
      space();
      const character = text[position];
      if (character === '"') return string();
      if (character === "[" || character === "{") {
        if (depth >= 16) return invalid();
        position += 1;
        const array: unknown[] = [];
        const object: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
        const end = character === "[" ? "]" : "}";
        space();
        if (text[position] !== end) {
          for (;;) {
            space();
            if (character === "[") array.push(value(depth + 1));
            else {
              if (text[position] !== '"') return invalid();
              const key = string();
              if (Object.hasOwn(object, key)) return invalid();
              space();
              if (text[position++] !== ":") return invalid();
              object[key] = value(depth + 1);
            }
            space();
            if (text[position] !== ",") break;
            position += 1;
          }
        }
        if (text[position++] !== end) return invalid();
        return character === "[" ? array : object;
      }
      for (const [literal, result] of [["null", null], ["true", true], ["false", false]] as const) {
        if (text.startsWith(literal, position)) { position += literal.length; return result; }
      }
      const start = position;
      if (options.signedNumbers === true && text[position] === "-") position += 1;
      while (position < text.length && /[0-9]/u.test(text[position] ?? "")) {
        if (position - start >= 21) return invalid();
        position += 1;
      }
      const integer = text.slice(start, position);
      if (!/^(0|[1-9][0-9]{0,19})$/u.test(integer) &&
          !(options.signedNumbers === true && /^-[1-9][0-9]{0,18}$/u.test(integer))) return invalid();
      const result = BigInt(integer);
      if (result > 18446744073709551615n || result < -9223372036854775808n) return invalid();
      return result;
    };
    const output = value(0);
    space();
    if (position !== text.length) return invalid();
    return output;
  } catch {
    throw new ProtocolError("invalid bounded integer UTF-8 JSON");
  }
}

/** General JSON with exact integers and bounded allocation before callers validate a DTO. */
export function parseGeneralJson(body: Uint8Array, options: {
  readonly maxBytes: number;
  readonly maxNodes: number;
  readonly maxDepth: number;
}): unknown {
  if (body.byteLength === 0 || body.byteLength > options.maxBytes ||
      !Number.isSafeInteger(options.maxNodes) || options.maxNodes < 1 ||
      !Number.isSafeInteger(options.maxDepth) || options.maxDepth < 1) {
    throw new ProtocolError("invalid bounded general JSON");
  }
  try {
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(body);
    let position = 0;
    let nodes = 0;
    const invalid = (): never => { throw new ProtocolError("invalid bounded general JSON"); };
    const space = (): void => {
      while (" \t\r\n".includes(text[position] ?? "\0")) position += 1;
    };
    const string = (): string => {
      const start = position++;
      while (position < text.length) {
        const character = text[position++];
        if (character === "\\") position += 1;
        else if (character === '"') {
          const decoded = JSON.parse(text.slice(start, position)) as string;
          for (const unit of decoded) {
            if (unit.length === 1 && /[\uD800-\uDFFF]/u.test(unit)) return invalid();
          }
          return decoded;
        }
      }
      return invalid();
    };
    const value = (depth: number): unknown => {
      nodes += 1;
      if (nodes > options.maxNodes || depth > options.maxDepth) return invalid();
      space();
      const character = text[position];
      if (character === '"') return string();
      if (character === "[" || character === "{") {
        if (depth >= options.maxDepth) return invalid();
        position += 1;
        const array: unknown[] = [];
        const object: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
        const end = character === "[" ? "]" : "}";
        space();
        if (text[position] !== end) {
          for (;;) {
            space();
            if (character === "[") array.push(value(depth + 1));
            else {
              if (text[position] !== '"') return invalid();
              const key = string();
              if (Object.hasOwn(object, key)) return invalid();
              space();
              if (text[position++] !== ":") return invalid();
              object[key] = value(depth + 1);
            }
            space();
            if (text[position] !== ",") break;
            position += 1;
          }
        }
        if (text[position++] !== end) return invalid();
        return Object.freeze(character === "[" ? array : object);
      }
      for (const [literal, result] of [["null", null], ["true", true], ["false", false]] as const) {
        if (text.startsWith(literal, position)) {
          position += literal.length;
          return result;
        }
      }
      const start = position;
      while (position < text.length && /[0-9eE+.-]/u.test(text[position] ?? "")) position += 1;
      const token = text.slice(start, position);
      if (!/^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$/u.test(token)) return invalid();
      if (!token.includes(".") && !/[eE]/u.test(token)) return BigInt(token);
      const number = Number(token);
      if (!Number.isFinite(number)) return invalid();
      return number;
    };
    const output = value(0);
    space();
    if (position !== text.length) return invalid();
    return output;
  } catch {
    throw new ProtocolError("invalid bounded general UTF-8 JSON");
  }
}

/** Only trusted, already-validated integer DTOs should be encoded here. */
export function encodeExactJson(value: unknown): string {
  let nodes = 0;
  function encode(item: unknown, depth: number): string {
    if (++nodes > 16384 || depth > 16) throw new ProtocolError("logical JSON structural limit");
    if (item === null || typeof item === "boolean" || typeof item === "string") return JSON.stringify(item);
    if (typeof item === "bigint" && item >= 0n && item <= 18446744073709551615n) return item.toString();
    if (Array.isArray(item)) return `[${item.map((entry: unknown) => encode(entry, depth + 1)).join(",")}]`;
    if (typeof item === "object" && item !== null) {
      return `{${Object.entries(item).map(([key, entry]: [string, unknown]) =>
        `${JSON.stringify(key)}:${encode(entry, depth + 1)}`).join(",")}}`;
    }
    throw new ProtocolError("invalid exact JSON value");
  }
  return encode(value, 0);
}
