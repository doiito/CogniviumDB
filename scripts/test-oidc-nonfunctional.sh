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

scale_binary="$(cognivium_cargo_artifact \
  production cognivium-oidc-jwks oidc_nonfunctional integration-test)"
failure_binary="$(cognivium_cargo_artifact \
  production cognivium-oidc-jwks oidc_failure_nonfunctional integration-test)"
verification_binary="$(cognivium_cargo_artifact \
  production cognivium-oidc-jwks oidc_verification_performance integration-test)"

COGNIVIUM_OIDC_NFR_ROOT="${test_root}" "${scale_binary}" \
  --ignored --test-threads=1 --nocapture
COGNIVIUM_OIDC_FAILURE_NFR_ROOT="${test_root}/failure" "${failure_binary}" \
  --ignored --test-threads=1 --nocapture
"${verification_binary}" --ignored --test-threads=1 --nocapture

echo 'OIDC NON-FUNCTIONAL PASS: maximum-scale success, sustained failure/cache invariance and paired verification performance'
