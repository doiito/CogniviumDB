#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/cargo-artifacts.sh

for required_tool in cargo dirname mkdir python3 sha256sum; do
  if ! command -v "${required_tool}" >/dev/null 2>&1; then
    echo "OIDC non-functional prerequisite missing: ${required_tool}" >&2
    exit 127
  fi
done

test_root="${COGNIVIUM_OIDC_NFR_ROOT:-${PWD}/target/oidc-nonfunctional}"
if [[ "${test_root}" != /* || "${test_root}" == /tmp || "${test_root}" == /tmp/* ]]; then
  echo 'OIDC non-functional root must be an absolute non-/tmp path' >&2
  exit 2
fi
mkdir -p -- "${test_root}"

test_binary="$(cognivium_cargo_artifact \
  production cognivium-oidc-jwks oidc_nonfunctional integration-test)"
COGNIVIUM_OIDC_NFR_ROOT="${test_root}" "${test_binary}" \
  --test-threads=1 --nocapture

echo 'OIDC NON-FUNCTIONAL PASS: 32 issuers, bounded parallelism/RSS/FD, durable 304 rounds and unknown-kid zero-fetch'
