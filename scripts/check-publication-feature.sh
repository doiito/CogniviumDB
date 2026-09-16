#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cargo python3
feature_tree="$(cargo tree --locked --offline --workspace --edges normal,build --format '{p} {f}')"
if [[ "${feature_tree}" == *fault-injection* ]]; then
  echo 'publication gate: fault injection enabled in default dependency graph' >&2
  exit 1
fi
cargo metadata --locked --offline --no-deps --format-version 1 | python3 -c '
import json, sys
packages = json.load(sys.stdin)["packages"]
root = next(p for p in packages if p["name"] == "cogniviumdb")
for name in [
    "cognivium-publication-probe",
    "cognivium-wal-probe",
    "cognivium-backup-probe",
    "cognivium-checkpoint-recovery-probe",
    "cognivium-replica-generation-probe",
    "cognivium-source-control-probe",
    "cognivium-retention-control-probe",
]:
    probe = next(t for t in root["targets"] if t["name"] == name)
    assert probe.get("required-features") == ["fault-injection"], f"{name} must require the explicit fault feature"
'
echo 'PUBLICATION FEATURE PASS: default dependency graph excludes injection; probe is gated'
