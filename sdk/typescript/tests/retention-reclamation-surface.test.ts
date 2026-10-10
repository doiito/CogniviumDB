import assert from "node:assert/strict";
import test from "node:test";
import { Client } from "../src/index.js";

test("three typed reclamation helpers exist", () => {
  for (const name of ["planRetentionReclamation", "reclaimRetentionGenerations", "discardFailedRetentionGenerations"]) {
    assert.equal(typeof Reflect.get(Client.prototype, name), "function");
  }
});
