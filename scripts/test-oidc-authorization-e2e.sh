#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/product-artifacts.sh

for required_tool in cargo dirname mktemp python3 sha256sum; do
  if ! command -v "${required_tool}" >/dev/null 2>&1; then
    echo "OIDC authorization E2E prerequisite missing: ${required_tool}" >&2
    exit 127
  fi
done

daemon_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
test_binary="$(cognivium_cargo_artifact \
  test cogniviumdb oidc_authorization_e2e integration-test)"

COGNIVIUMD_BIN="${daemon_binary}" "${test_binary}" \
  --test-threads=1 --nocapture

echo 'OIDC AUTHORIZATION E2E PASS: TLS rejection matrix, conditional cache, rotation, stale close, recovery and restart'
