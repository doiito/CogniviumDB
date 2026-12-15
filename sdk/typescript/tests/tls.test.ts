import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { rootCertificates } from "node:tls";
import test from "node:test";

import {
  Client,
  ClientConfig,
  ConfigurationError,
  type Transport,
  type TransportRequest,
  type TransportResponse,
} from "../src/index.js";

function fixture(): { readonly directory: string; readonly ca: string } {
  const certificate = rootCertificates[0];
  assert.ok(certificate);
  const directory = mkdtempSync(join(tmpdir(), "cognivium-ts-tls-"));
  const ca = join(directory, "ca.pem");
  writeFileSync(ca, certificate, { mode: 0o600 });
  chmodSync(ca, 0o600);
  return { directory, ca };
}

const unusedTransport: Transport = {
  execute(_request: TransportRequest): Promise<TransportResponse> {
    throw new Error("transport must not be reached");
  },
};

test("TLS snapshot is TLS 1.3 configured and path-redacted", () => {
  const files = fixture();
  try {
    const config = new ClientConfig({
      baseUrl: "https://localhost:8443",
      bearerToken: "secret-token",
      serverCaFile: files.ca,
      serverName: "localhost",
    });
    assert.equal(config.tlsConfigured, true);
    assert.doesNotMatch(JSON.stringify(config), new RegExp(files.directory, "u"));
    assert.equal(config.toJSON().tlsConfigured, true);
    assert.throws(() => new Client(config, { transport: unusedTransport }), ConfigurationError);
  } finally {
    rmSync(files.directory, { recursive: true, force: true });
  }
});

test("TLS combinations and canonical server name fail before transport", () => {
  const files = fixture();
  try {
    for (const options of [
      { serverCaFile: files.ca },
      { serverCaFile: files.ca, serverName: "LOCALHOST" },
      { serverCaFile: files.ca, serverName: "wrong.example" },
      { clientCertificateFile: files.ca, serverName: "localhost" },
    ]) {
      assert.throws(() => new ClientConfig({
        baseUrl: "https://localhost:8443",
        bearerToken: "secret-token",
        ...options,
      }), ConfigurationError);
    }
    assert.throws(() => new ClientConfig({
      baseUrl: "http://localhost:8080",
      bearerToken: "secret-token",
      allowInsecureLoopback: true,
      serverCaFile: files.ca,
      serverName: "localhost",
    }), ConfigurationError);
  } finally {
    rmSync(files.directory, { recursive: true, force: true });
  }
});

test("TLS files reject symlinks and wide permissions without echoing paths", {
  skip: process.platform === "win32",
}, () => {
  const files = fixture();
  try {
    const link = join(files.directory, "linked.pem");
    symlinkSync(files.ca, link);
    for (const path of [link, files.ca]) {
      if (path === files.ca) chmodSync(files.ca, 0o644);
      assert.throws(() => new ClientConfig({
        baseUrl: "https://localhost",
        bearerToken: "secret-token",
        serverCaFile: path,
        serverName: "localhost",
      }), (error: unknown) => {
        assert.ok(error instanceof ConfigurationError);
        assert.doesNotMatch(error.message, new RegExp(files.directory, "u"));
        return true;
      });
    }
  } finally {
    rmSync(files.directory, { recursive: true, force: true });
  }
});

test("TLS settings can be sourced from explicit environment names", () => {
  const files = fixture();
  try {
    const config = ClientConfig.fromEnvironment({
      environment: {
        DATABASE_ORIGIN: "https://localhost",
        DATABASE_TOKEN: "secret-token",
        DATABASE_CA: files.ca,
        DATABASE_NAME: "localhost",
      },
      baseUrlVariable: "DATABASE_ORIGIN",
      tokenVariable: "DATABASE_TOKEN",
      serverCaFileVariable: "DATABASE_CA",
      serverNameVariable: "DATABASE_NAME",
    });
    assert.equal(config.tlsConfigured, true);
  } finally {
    rmSync(files.directory, { recursive: true, force: true });
  }
});
