#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/product-artifacts.sh
require_gate_tools cargo curl go java kill mkdir mktemp node python3 rm sed seq sleep
configure_native_gcc_14_2
repo_root="$(pwd -P)"
mkdir -p target/client-sdk/go-cache
export GOCACHE="${repo_root}/target/client-sdk/go-cache"

server_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
java_classes=target/client-sdk/java
if [[ ! -x "${server_binary}" ]]; then
  echo "client SDK E2E prerequisite missing: ${server_binary}" >&2
  exit 127
fi
if [[ ! -d "${java_classes}" ]]; then
  echo "client SDK E2E prerequisite missing: run ./scripts/check-client-sdk.sh first" >&2
  exit 127
fi

mkdir -p target/client-sdk
test_root="$(mktemp -d target/client-sdk/e2e.XXXXXX)"
port="${COGNIVIUM_CLIENT_E2E_PORT:-18087}"
base_url="http://127.0.0.1:${port}"
token=client-e2e-token
reviewer_token=client-e2e-reviewer-token
server_log="${test_root}/server.log"
server_pid=""

cleanup() {
  local status="$1"
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  if (( status != 0 )); then
    echo 'client SDK E2E server log:' >&2
    sed -n '1,240p' "${server_log}" >&2 || true
  fi
  rm -rf "${test_root}"
}
trap 'cleanup $?' EXIT

COGNIVIUM_API_KEYS="${token}=tenant-client-e2e|subject=client-sdk-e2e|roles=owner,${reviewer_token}=tenant-client-e2e|subject=client-sdk-reviewer|roles=owner" \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
  "${server_binary}" serve --data-dir "${test_root}/data" --listen "127.0.0.1:${port}" \
  >"${server_log}" 2>&1 &
server_pid=$!
ready=false
for _ in $(seq 1 1200); do
  if curl --fail --silent "${base_url}/health/ready" >/dev/null; then
    ready=true
    break
  fi
  if ! kill -0 "${server_pid}" 2>/dev/null; then
    echo 'client SDK E2E server exited before readiness' >&2
    exit 1
  fi
  sleep 0.05
done
if [[ "${ready}" != true ]]; then
  echo 'client SDK E2E server readiness deadline exceeded' >&2
  exit 1
fi

COGNIVIUM_CLIENT_E2E_BASE_URL="${base_url}" COGNIVIUM_CLIENT_E2E_TOKEN="${token}" \
  COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN="${reviewer_token}" \
  cargo test --locked --offline -p cognivium-client --test live_service -- --exact live_service_contract
(
  cd sdk/go
  COGNIVIUM_CLIENT_E2E_BASE_URL="${base_url}" COGNIVIUM_CLIENT_E2E_TOKEN="${token}" \
    COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN="${reviewer_token}" \
    go test ./cogniviumdb -run '^TestLiveServiceContract$' -count=1
)
COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN="${reviewer_token}" \
  java -cp "${java_classes}" io.cogniviumdb.ClientE2eTest "${base_url}" "${token}"
(
  cd sdk/python
  COGNIVIUM_CLIENT_E2E_BASE_URL="${base_url}" COGNIVIUM_CLIENT_E2E_TOKEN="${token}" \
    COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN="${reviewer_token}" \
    PYTHONPATH=src python3 -m pytest -q tests/test_live_service.py
)
(
  cd sdk/typescript
  COGNIVIUM_CLIENT_E2E_BASE_URL="${base_url}" COGNIVIUM_CLIENT_E2E_TOKEN="${token}" \
    COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN="${reviewer_token}" \
    node --test dist-tests/tests/live-service.test.js
)

kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
"${server_binary}" verify --data-dir "${test_root}/data" >/dev/null
COGNIVIUM_SIGNED_SDK_E2E_DAEMON_BIN="${server_binary}" \
  cargo test --locked --offline --test signed_sdk_governance_e2e \
  -- --ignored --exact five_sdk_candidates_execute_signed_dual_approval_against_production_daemon
echo 'CLIENT SDK E2E PASS: five SDKs share one durable service and execute signed dual-approval governance; Python sync/async both verified'
