import {
  closeSync,
  constants,
  fstatSync,
  lstatSync,
  openSync,
  readSync,
  type BigIntStats,
} from "node:fs";
import { isAbsolute } from "node:path";
import { createSecureContext } from "node:tls";

import type { ClientConfigOptions } from "./config.js";
import { ConfigurationError } from "./errors.js";

const MAXIMUM_CA_BYTES = 4 * 1024 * 1024;
const MAXIMUM_CERTIFICATE_BYTES = 1024 * 1024;
const MAXIMUM_PRIVATE_KEY_BYTES = 64 * 1024;
const MAXIMUM_CA_CERTIFICATES = 256;
const MAXIMUM_CERTIFICATE_CHAIN = 16;

export interface TlsMaterial {
  readonly ca?: Buffer;
  readonly certificate?: Buffer;
  readonly privateKey?: Buffer;
  readonly serverName: string;
}

const TLS_MATERIAL = new WeakMap<object, TlsMaterial>();

export function configureTlsMaterial(
  owner: object,
  baseUrl: string,
  options: ClientConfigOptions,
): boolean {
  const configured = options.serverCaFile !== undefined
    || options.clientCertificateFile !== undefined
    || options.clientPrivateKeyFile !== undefined
    || options.serverName !== undefined;
  if (!configured) return false;
  const parsed = new URL(baseUrl);
  if (parsed.protocol !== "https:") {
    throw new ConfigurationError("TLS material is only valid for an HTTPS base URL");
  }
  if (options.serverName === undefined) {
    throw new ConfigurationError("serverName is required when TLS material is configured");
  }
  const serverName = validateServerName(options.serverName, parsed.hostname);
  const certificatePresent = options.clientCertificateFile !== undefined;
  const keyPresent = options.clientPrivateKeyFile !== undefined;
  if (certificatePresent !== keyPresent) {
    throw new ConfigurationError("client certificate and private key must be configured together");
  }

  const ca = options.serverCaFile === undefined
    ? undefined
    : readPem(options.serverCaFile, "server CA bundle", MAXIMUM_CA_BYTES, "CERTIFICATE", MAXIMUM_CA_CERTIFICATES);
  const certificate = options.clientCertificateFile === undefined
    ? undefined
    : readPem(
      options.clientCertificateFile,
      "client certificate chain",
      MAXIMUM_CERTIFICATE_BYTES,
      "CERTIFICATE",
      MAXIMUM_CERTIFICATE_CHAIN,
    );
  const privateKey = options.clientPrivateKeyFile === undefined
    ? undefined
    : readPem(
      options.clientPrivateKeyFile,
      "client private key",
      MAXIMUM_PRIVATE_KEY_BYTES,
      "PRIVATE KEY",
      1,
    );
  try {
    createSecureContext({
      minVersion: "TLSv1.3",
      maxVersion: "TLSv1.3",
      ...(ca === undefined ? {} : { ca }),
      ...(certificate === undefined ? {} : { cert: certificate, key: privateKey }),
    });
  } catch {
    privateKey?.fill(0);
    throw new ConfigurationError("TLS certificate material is invalid");
  }
  TLS_MATERIAL.set(owner, Object.freeze({
    ...(ca === undefined ? {} : { ca }),
    ...(certificate === undefined || privateKey === undefined ? {} : { certificate, privateKey }),
    serverName,
  }));
  return true;
}

export function tlsMaterial(owner: object): TlsMaterial | undefined {
  return TLS_MATERIAL.get(owner);
}

export function hasTlsMaterial(owner: object): boolean {
  return TLS_MATERIAL.has(owner);
}

interface FileIdentity {
  readonly device: bigint;
  readonly inode: bigint;
  readonly size: bigint;
  readonly modified: bigint;
  readonly changed: bigint;
}

function readPem(
  path: string,
  label: string,
  maximumBytes: number,
  requiredSection: string,
  maximumSections: number,
): Buffer {
  validatePath(path, label);
  const before = fileIdentity(lstat(path, label), label, maximumBytes);
  let descriptor: number;
  try {
    descriptor = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  } catch {
    throw new ConfigurationError(`${label} could not be opened safely`);
  }
  try {
    const opened = fileIdentity(fstatSync(descriptor, { bigint: true }), label, maximumBytes);
    if (!sameIdentity(before, opened)) {
      throw new ConfigurationError(`${label} identity changed during the read`);
    }
    const size = Number(opened.size);
    const bytes = Buffer.allocUnsafe(size);
    let offset = 0;
    while (offset < size) {
      let count: number;
      try {
        count = readSync(descriptor, bytes, offset, size - offset, offset);
      } catch {
        throw new ConfigurationError(`${label} could not be read`);
      }
      if (count === 0) throw new ConfigurationError(`${label} ended before its declared length`);
      offset += count;
    }
    const after = fileIdentity(fstatSync(descriptor, { bigint: true }), label, maximumBytes);
    const namedAfter = fileIdentity(lstat(path, label), label, maximumBytes);
    if (!sameIdentity(before, after) || !sameIdentity(before, namedAfter)) {
      throw new ConfigurationError(`${label} identity changed during the read`);
    }
    validatePem(bytes, label, requiredSection, maximumSections);
    return bytes;
  } finally {
    closeSync(descriptor);
  }
}

function validatePem(
  bytes: Buffer,
  label: string,
  requiredSection: string,
  maximumSections: number,
): void {
  let text: string;
  try {
    text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    throw new ConfigurationError(`${label} is not valid UTF-8 PEM`);
  }
  const expression = /-----BEGIN ([A-Z0-9 ]+)-----[\s\S]*?-----END \1-----/gu;
  let cursor = 0;
  let count = 0;
  for (const match of text.matchAll(expression)) {
    const index = match.index;
    const section = match[1];
    if (index === undefined || section === undefined || text.slice(cursor, index).trim() !== "") {
      throw new ConfigurationError(`${label} is invalid`);
    }
    if (section !== requiredSection) throw new ConfigurationError(`${label} is invalid`);
    cursor = index + match[0].length;
    count += 1;
  }
  if (text.slice(cursor).trim() !== "" || count === 0 || count > maximumSections) {
    throw new ConfigurationError(`${label} is invalid`);
  }
}

function validatePath(path: string, label: string): void {
  if (path.length === 0 || !isAbsolute(path) || path.includes("\0") || !hasValidSurrogates(path)) {
    throw new ConfigurationError(`${label} path must be absolute UTF-8`);
  }
}

function hasValidSurrogates(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const current = value.charCodeAt(index);
    if (current >= 0xd800 && current <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (!(next >= 0xdc00 && next <= 0xdfff)) return false;
      index += 1;
    } else if (current >= 0xdc00 && current <= 0xdfff) {
      return false;
    }
  }
  return true;
}

function lstat(path: string, label: string): BigIntStats {
  try {
    return lstatSync(path, { bigint: true });
  } catch {
    throw new ConfigurationError(`${label} metadata is unavailable`);
  }
}

function fileIdentity(value: BigIntStats, label: string, maximumBytes: number): FileIdentity {
  if (!value.isFile() || value.isSymbolicLink()) {
    throw new ConfigurationError(`${label} must be a non-symlink regular file`);
  }
  if (value.size <= 0n) throw new ConfigurationError(`${label} is empty`);
  if (value.size > BigInt(maximumBytes)) {
    throw new ConfigurationError(`${label} exceeds its byte boundary`);
  }
  if (process.platform !== "win32" && Number(value.mode & 0o777n) !== 0o400
      && Number(value.mode & 0o777n) !== 0o600) {
    throw new ConfigurationError(`${label} permissions are not private`);
  }
  return {
    device: value.dev,
    inode: value.ino,
    size: value.size,
    modified: value.mtimeNs,
    changed: value.ctimeNs,
  };
}

function sameIdentity(left: FileIdentity, right: FileIdentity): boolean {
  return left.device === right.device
    && left.inode === right.inode
    && left.size === right.size
    && left.modified === right.modified
    && left.changed === right.changed;
}

function validateServerName(serverName: string, urlHost: string): string {
  if (serverName.length === 0 || Buffer.byteLength(serverName, "utf8") > 253
      || !/^[\x00-\x7f]+$/u.test(serverName) || serverName.endsWith(".")
      || serverName.includes("*") || /[\s\x00-\x1f\x7f]/u.test(serverName)) {
    throw new ConfigurationError("serverName is not canonical");
  }
  const canonical = canonicalHost(serverName);
  if (serverName !== canonical || canonical !== canonicalHost(urlHost)) {
    throw new ConfigurationError("serverName must exactly match the canonical base URL host");
  }
  return canonical;
}

function canonicalHost(value: string): string {
  const unwrapped = value.startsWith("[") && value.endsWith("]") ? value.slice(1, -1) : value;
  const address = unwrapped.includes(":") ? `[${unwrapped}]` : unwrapped;
  let parsed: URL;
  try {
    parsed = new URL(`https://${address}`);
  } catch {
    throw new ConfigurationError("serverName is not canonical");
  }
  const hostname = parsed.hostname.startsWith("[") && parsed.hostname.endsWith("]")
    ? parsed.hostname.slice(1, -1)
    : parsed.hostname;
  if (hostname.length === 0 || hostname.endsWith(".") || hostname.includes("_")) {
    throw new ConfigurationError("serverName is not canonical");
  }
  return hostname.toLowerCase();
}
