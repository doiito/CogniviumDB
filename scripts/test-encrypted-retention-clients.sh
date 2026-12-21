#!/usr/bin/env bash
# Focused L2: existing SDKs -> actual encrypted router -> authenticated restart.
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cargo rustc findmnt git go gzip java javac mktemp node python3 ruff mypy
export RUSTUP_TOOLCHAIN=1.98.1 CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
configure_native_gcc_14_2
mkdir -p target/verification
evidence="$(mktemp -d "$PWD/target/verification/encrypted-retention-clients.XXXXXXXX")"
filesystem="$(findmnt -n -T "$evidence" -o FSTYPE)"
if [[ -z "$filesystem" || "$filesystem" == tmpfs || "$filesystem" == ramfs ]]; then
  echo 'Encrypted Retention gate requires persistent test storage' >&2
  exit 1
fi
export TMPDIR="$evidence/tmp" PYTHONDONTWRITEBYTECODE=1
export GOTOOLCHAIN=local GOFLAGS=-p=2
mkdir -p "$TMPDIR"
echo "Encrypted Retention client evidence: $evidence"
python3 -B scripts/lib/encrypted_retention_clients_gate.py "$evidence"
