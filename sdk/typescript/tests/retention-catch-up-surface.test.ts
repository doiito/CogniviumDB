import assert from "node:assert/strict";
import test from "node:test";
import { Client } from "../src/index.js";

test("seven typed catch-up helpers exist", () => {
  for (const name of ["catchUpRetentionGeneration", "retentionCatchUpStatus", "advanceRetentionCatchUpSession",
    "activateRetentionCatchUpSession", "rollbackRetentionCatchUpSession", "refreshRetentionCatchUpSession", "cancelRetentionCatchUpSession"]) {
    assert.equal(typeof Reflect.get(Client.prototype, name), "function");
  }
});
