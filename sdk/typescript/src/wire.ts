import { ProtocolError } from "./errors.js";
import type { JsonObject, JsonValue } from "./models.js";


export function required(value: JsonObject, name: string, path: string): JsonValue {
  if (!Object.hasOwn(value, name)) invalid(`${path}.${name} is required`);
  return value[name] as JsonValue;
}

export function objectValue(value: JsonValue, path: string): JsonObject {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    return invalid(`${path} must be an object`);
  }
  return value;
}

export function frozenArray<T>(
  value: JsonObject,
  name: string,
  path: string,
  parse: (item: JsonValue, itemPath: string) => T,
): readonly T[] {
  const items = required(value, name, path);
  if (!Array.isArray(items)) invalid(`${path}.${name} must be an array`);
  return Object.freeze(items.map((item, index) => parse(item, `${path}.${name}[${index}]`)));
}

export function stringArray(value: JsonObject, name: string, path: string): readonly string[] {
  return frozenArray(value, name, path, (item, itemPath) => stringValue(item, itemPath));
}

export function numberArray(value: JsonObject, name: string, path: string): readonly number[] {
  return frozenArray(value, name, path, finiteValue);
}

export function stringField(
  value: JsonObject,
  name: string,
  path: string,
  allowEmpty = false,
): string {
  return stringValue(required(value, name, path), `${path}.${name}`, allowEmpty);
}

export function stringValue(value: JsonValue, path: string, allowEmpty = false): string {
  if (typeof value !== "string" || (!allowEmpty && value.length === 0)) {
    return invalid(`${path} must be ${allowEmpty ? "a" : "a non-empty"} string`);
  }
  return value;
}

export function nullableStringField(value: JsonObject, name: string, path: string): string | null {
  const result = required(value, name, path);
  return result === null ? null : stringValue(result, `${path}.${name}`);
}

export function integerField(value: JsonObject, name: string, path: string): number {
  return integerValue(required(value, name, path), `${path}.${name}`);
}

export function integerValue(value: JsonValue, path: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    return invalid(`${path} must be a safe integer`);
  }
  return value;
}

export function uintField(value: JsonObject, name: string, path: string): number {
  const result = integerField(value, name, path);
  if (result < 0) return invalid(`${path}.${name} must be non-negative`);
  return result;
}

export function nullableIntegerField(value: JsonObject, name: string, path: string): number | null {
  const result = required(value, name, path);
  return result === null ? null : integerValue(result, `${path}.${name}`);
}

export function nullableUintField(value: JsonObject, name: string, path: string): number | null {
  const result = required(value, name, path);
  if (result === null) return null;
  const parsed = integerValue(result, `${path}.${name}`);
  if (parsed < 0) return invalid(`${path}.${name} must be non-negative`);
  return parsed;
}

export function finiteField(value: JsonObject, name: string, path: string): number {
  return finiteValue(required(value, name, path), `${path}.${name}`);
}

export function finiteValue(value: JsonValue, path: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    return invalid(`${path} must be a finite number`);
  }
  return value;
}

export function booleanField(value: JsonObject, name: string, path: string): boolean {
  const result = required(value, name, path);
  if (typeof result !== "boolean") return invalid(`${path}.${name} must be a boolean`);
  return result;
}

export function enumField<T extends string>(
  value: JsonObject,
  name: string,
  path: string,
  allowed: readonly T[],
): T {
  const result = stringField(value, name, path);
  if (!allowed.some((candidate) => candidate === result)) {
    return invalid(`${path}.${name} has an unsupported value`);
  }
  return result as T;
}

export function invalid(message: string): never {
  throw new ProtocolError(`invalid SDK response: ${message}`);
}


export function optional<T>(item: JsonObject, name: string, path: string, parse: (value: JsonValue, path: string) => T): T | null {
  const value = item[name];
  return value === undefined || value === null ? null : parse(value, `${path}.${name}`);
}

export function u32Field(item: JsonObject, name: string, path: string): number {
  const result = uintField(item, name, path);
  if (result > 0xffffffff) return invalid(`${path}.${name} must be a u32`);
  return result;
}
