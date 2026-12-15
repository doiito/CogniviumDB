import { isIP } from "node:net";

import { ConfigurationError } from "./errors.js";
import { isBearerCredential } from "./credentials.js";
import { configureTlsMaterial } from "./tls.js";

const MAX_MESSAGE_BYTES = 256 * 1024 * 1024;
const MAX_TIMEOUT_MS = 300_000;

export interface ClientConfigOptions {
  readonly baseUrl: string;
  readonly bearerToken: string;
  readonly requestTimeoutMs?: number;
  readonly maxRequestBytes?: number;
  readonly maxResponseBytes?: number;
  readonly userAgent?: string;
  readonly allowInsecureLoopback?: boolean;
  readonly serverCaFile?: string;
  readonly clientCertificateFile?: string;
  readonly clientPrivateKeyFile?: string;
  readonly serverName?: string;
}

export interface EnvironmentConfigOptions
  extends Omit<ClientConfigOptions, "baseUrl" | "bearerToken"> {
  readonly baseUrlVariable?: string;
  readonly tokenVariable?: string;
  readonly environment?: Readonly<Record<string, string | undefined>>;
  readonly serverCaFileVariable?: string;
  readonly clientCertificateFileVariable?: string;
  readonly clientPrivateKeyFileVariable?: string;
  readonly serverNameVariable?: string;
}

export class ClientConfig {
  readonly baseUrl: string;
  readonly requestTimeoutMs: number;
  readonly maxRequestBytes: number;
  readonly maxResponseBytes: number;
  readonly userAgent: string;
  readonly tlsConfigured: boolean;
  #bearerToken: string;

  constructor(options: ClientConfigOptions) {
    this.baseUrl = validateOrigin(options.baseUrl, options.allowInsecureLoopback ?? false);
    if (!isBearerCredential(options.bearerToken)) {
      throw new ConfigurationError(
        "bearer token must be within 8..=16384 bytes and use the portable alphabet",
      );
    }
    this.#bearerToken = options.bearerToken;
    this.requestTimeoutMs = validateTimeout("requestTimeoutMs", options.requestTimeoutMs ?? 30_000);
    this.maxRequestBytes = validateLimit("maxRequestBytes", options.maxRequestBytes ?? 16 * 1024 * 1024);
    this.maxResponseBytes = validateLimit(
      "maxResponseBytes",
      options.maxResponseBytes ?? 16 * 1024 * 1024,
    );
    this.userAgent = validateHeader(
      "user agent",
      options.userAgent ?? "cognivium-typescript/0.1.0",
      1,
      256,
    );
    this.tlsConfigured = configureTlsMaterial(this, this.baseUrl, options);
  }

  static fromEnvironment(options: EnvironmentConfigOptions = {}): ClientConfig {
    const environment = options.environment ?? process.env;
    const baseName = options.baseUrlVariable ?? "COGNIVIUM_BASE_URL";
    const tokenName = options.tokenVariable ?? "COGNIVIUM_API_KEY";
    const baseUrl = environment[baseName];
    const bearerToken = environment[tokenName];
    if (baseUrl === undefined) throw new ConfigurationError(`missing environment variable ${baseName}`);
    if (bearerToken === undefined) throw new ConfigurationError(`missing environment variable ${tokenName}`);
    const serverCaFile = options.serverCaFile ?? environment[options.serverCaFileVariable ?? "COGNIVIUM_SERVER_CA_FILE"];
    const clientCertificateFile = options.clientCertificateFile
      ?? environment[options.clientCertificateFileVariable ?? "COGNIVIUM_CLIENT_CERTIFICATE_FILE"];
    const clientPrivateKeyFile = options.clientPrivateKeyFile
      ?? environment[options.clientPrivateKeyFileVariable ?? "COGNIVIUM_CLIENT_PRIVATE_KEY_FILE"];
    const serverName = options.serverName ?? environment[options.serverNameVariable ?? "COGNIVIUM_SERVER_NAME"];
    return new ClientConfig({
      ...options,
      baseUrl,
      bearerToken,
      ...(serverCaFile === undefined ? {} : { serverCaFile }),
      ...(clientCertificateFile === undefined ? {} : { clientCertificateFile }),
      ...(clientPrivateKeyFile === undefined ? {} : { clientPrivateKeyFile }),
      ...(serverName === undefined ? {} : { serverName }),
    });
  }

  authorizationHeader(): string {
    return `Bearer ${this.#bearerToken}`;
  }

  toJSON(): Readonly<Record<string, unknown>> {
    return Object.freeze({
      baseUrl: this.baseUrl,
      bearerToken: "[REDACTED]",
      requestTimeoutMs: this.requestTimeoutMs,
      maxRequestBytes: this.maxRequestBytes,
      maxResponseBytes: this.maxResponseBytes,
      userAgent: this.userAgent,
      tlsConfigured: this.tlsConfigured,
    });
  }

  toString(): string {
    return `ClientConfig(baseUrl=${JSON.stringify(this.baseUrl)}, bearerToken=[REDACTED])`;
  }
}

function validateOrigin(value: string, allowInsecureLoopback: boolean): string {
  if (value.length === 0 || /[\u0000-\u001f\u007f]/u.test(value)) {
    throw new ConfigurationError("base URL must not contain control characters");
  }
  let parsed: URL;
  try {
    parsed = new URL(value);
  } catch {
    throw new ConfigurationError("base URL is invalid");
  }
  if (
    parsed.username !== "" ||
    parsed.password !== "" ||
    (parsed.pathname !== "" && parsed.pathname !== "/") ||
    parsed.search !== "" ||
    parsed.hash !== "" ||
    parsed.origin === "null"
  ) {
    throw new ConfigurationError(
      "base URL must be an absolute origin without user-info, path, query or fragment",
    );
  }
  const secure = parsed.protocol === "https:";
  const loopback = parsed.protocol === "http:" && allowInsecureLoopback && isLoopback(parsed.hostname);
  if (!secure && !loopback) {
    throw new ConfigurationError("HTTPS is required unless insecure loopback is explicitly enabled");
  }
  return parsed.origin;
}

function isLoopback(host: string): boolean {
  const normalized = host.startsWith("[") && host.endsWith("]") ? host.slice(1, -1) : host;
  if (normalized.toLowerCase() === "localhost" || normalized === "::1") return true;
  if (isIP(normalized) !== 4) return false;
  const first = Number.parseInt(normalized.split(".")[0] ?? "", 10);
  return first === 127;
}

function validateTimeout(name: string, value: number): number {
  if (!Number.isFinite(value) || value <= 0 || value > MAX_TIMEOUT_MS) {
    throw new ConfigurationError(`${name} must be finite and within 1..=${MAX_TIMEOUT_MS}`);
  }
  return value;
}

function validateLimit(name: string, value: number): number {
  if (!Number.isSafeInteger(value) || value <= 0 || value > MAX_MESSAGE_BYTES) {
    throw new ConfigurationError(`${name} must be within 1..=${MAX_MESSAGE_BYTES}`);
  }
  return value;
}

export function validateHeader(name: string, value: string, minimum: number, maximum: number): string {
  if (!/^[\x20-\x7e]+$/u.test(value) || value.length < minimum || value.length > maximum) {
    throw new ConfigurationError(
      `${name} must be within ${minimum}..=${maximum} printable ASCII bytes`,
    );
  }
  return value;
}
