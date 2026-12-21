#!/usr/bin/env bash
# Explicit offline acceptance, never part of the default no-assets test run.
set -euo pipefail
source scripts/lib/gates.sh
configure_native_gcc_14_2
require_gate_tools cargo stat git sha256sum tar uname
if [[ $# != 2 || "$1" != /* || "$2" != /* || ! -d "$1" || ! -d "$2" ]]; then
  echo "usage: bash scripts/test-sparse-real-model.sh ABSOLUTE_ASSET_DIR EXISTING_PERSISTENT_TEST_ROOT" >&2
  exit 2
fi
for root in "$1" "$2"; do
  if [[ "$(stat -f -c %T "${root}")" == tmpfs ]]; then
    echo "real model acceptance requires persistent storage" >&2
    exit 2
  fi
done
export COGNIVIUM_SPARSE_TEST_ASSETS="$1" COGNIVIUM_SPARSE_TEST_ROOT="$2" TMPDIR="$2"
# Set in the child process environment before any native runtime is loaded.
export ORT_DISABLE_TELEMETRY=1
./scripts/check-rust-toolchain.sh
for acceptance in real_offline_sparse_model_acceptance real_offline_sparse_cancellation_acceptance real_offline_sparse_document_reuse_acceptance real_offline_sparse_daemon_http_acceptance; do
  cargo test --locked --offline -j "${CARGO_BUILD_JOBS:-2}" --test sparse_real_model \
    -- --ignored --exact "${acceptance}" --nocapture
done
for rotation in real_offline_sparse_rotation_with_document_reuse real_offline_sparse_rotation_and_committed_prefixes; do
  cargo test --locked --offline -j "${CARGO_BUILD_JOBS:-2}" --bin cognivium-soak \
    -- --ignored --exact "workload::sparse_rotation_tests::${rotation}" --nocapture
done
