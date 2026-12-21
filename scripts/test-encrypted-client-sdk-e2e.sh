#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2
require_gate_tools cargo go java node python3

./scripts/check-client-sdk.sh
cargo test --locked --offline --test encrypted_sdk_e2e -- \
  --ignored --exact five_language_sdks_execute_one_encrypted_index_lifecycle

echo 'ENCRYPTED CLIENT SDK E2E PASS: five SDKs share one AWS-envelope encrypted index lifecycle and survive restart'
