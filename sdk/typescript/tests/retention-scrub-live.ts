import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { Client, ClientConfig, ServerError, type RetentionScrubRequest } from "../src/index.js";
import { encodeExactJson, parseExactJson } from "../src/exact-json.js";

const [phase, base, file] = process.argv.slice(2);
assert.ok(["before","damaged","restored","after"].includes(phase ?? "") && base && file);
const client = (token = "language-scrub"): Client => new Client(new ClientConfig({
  baseUrl:base, bearerToken:token, allowInsecureLoopback:true, requestTimeoutMs:5000,
}));
async function denied(sdk: Client, status: number, request: RetentionScrubRequest = {}): Promise<void> {
  await assert.rejects(sdk.scrubRetentionGeneration(1n,request),(error:unknown) => {
    assert.ok(error instanceof ServerError); assert.equal(error.status,status);
    assert.equal(error.retentionBuildProgress(),null); assert.ok(!String(error).includes("schedule.data"));
    return true;
  });
}
const sdk = client();
try {
  if (phase === "damaged") await denied(sdk,500);
  else {
    if (phase === "before") {
      for (const token of ["read-key","tenant-manager"]) {
        const observer = client(token);
        try { await denied(observer,403); } finally { observer.close(); }
      }
      await denied(sdk,503,{limits:{maximumMetadataOperations:1n}});
    }
    const proofs = [await sdk.scrubRetentionGeneration("1"),await sdk.scrubRetentionGeneration(1)];
    for (const proof of proofs) {
      assert.equal(proof.generation,1n); assert.equal(proof.state,"ready");
      assert.equal(proof.scope,"base_artifact"); assert.equal(proof.fullArtifact,true);
      assert.ok(proof.checkedArtifacts > 0n && proof.deviceReadBytes > 0n);
      assert.equal(proof.deviceWriteBytes,0n);
    }
    assert.deepEqual(proofs[0],proofs[1]);
    if (phase === "before") writeFileSync(file,encodeExactJson(proofs[0]));
    else assert.deepEqual(proofs[0],parseExactJson(readFileSync(file)));
  }
} finally { sdk.close(); }
console.log(`RETENTION SCRUB TypeScript ${phase ?? "invalid"} PASS`);
