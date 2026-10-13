#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/product-artifacts.sh

for required_tool in chmod curl grep kill mkdir mktemp mv rg seq sync; do
  if ! command -v "${required_tool}" >/dev/null 2>&1; then
    echo "authorization reload E2E prerequisite missing: ${required_tool}" >&2
    exit 127
  fi
done

server_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
test_parent="${COGNIVIUM_AUTH_RELOAD_TEST_ROOT:-${PWD}/target/e2e-tmp}"
if [[ "${test_parent}" != /* || "${test_parent}" == *$'\n'* || "${test_parent}" == *$'\r'* ]]; then
  echo 'authorization reload E2E root must be an absolute single-line path' >&2
  exit 2
fi
mkdir -p -- "${test_parent}"
test_root="$(mktemp -d "${test_parent%/}/cognivium-auth-reload.XXXXXX")"
data_dir="${test_root}/data"
key_file="${test_root}/api-keys"
response_body="${test_root}/response.body"
response_headers="${test_root}/response.headers"
server_pid=''
port="${COGNIVIUM_AUTH_RELOAD_PORT:-18106}"
if [[ ! "${port}" =~ ^[1-9][0-9]*$ ]] || (( port > 65535 )); then
  echo 'COGNIVIUM_AUTH_RELOAD_PORT must be an integer from 1 through 65535' >&2
  exit 2
fi

old_key='auth-old-key-0506'
new_key='auth-new-key-0506'
final_key='auth-final-key-0506'
stale_key='auth-stale-key-0506'
old_configuration="${old_key}=tenant-e2e|subject=old-agent|allow=metrics.read|policy_generation=101"
new_configuration="${new_key}=tenant-e2e|subject=new-agent|allow=metrics.read|policy_generation=102"
final_configuration="${final_key}=tenant-e2e|subject=final-agent|allow=metrics.read|policy_generation=103"

cleanup() {
  local exit_status=$?
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  if [[ "${COGNIVIUM_AUTH_RELOAD_KEEP_FAILURE:-0}" = 1 && "${exit_status}" -ne 0 ]]; then
    echo "authorization reload E2E preserved failed workspace: ${test_root}" >&2
  else
    rm -rf -- "${test_root}"
  fi
}
trap cleanup EXIT

publish_configuration() {
  local contents="$1"
  local temporary="${test_root}/api-keys.next"
  (umask 077; printf '%s' "${contents}" >"${temporary}")
  chmod 0600 "${temporary}"
  sync -f "${temporary}"
  mv -f -- "${temporary}" "${key_file}"
  sync -f "${test_root}"
}

start_server() {
  local log_file="$1"
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
    "${server_binary}" serve \
      --data-dir "${data_dir}" \
      --listen "127.0.0.1:${port}" \
      --api-keys-file "${key_file}" \
      --api-keys-reload-interval-ms 250 >"${log_file}" 2>&1 &
  server_pid=$!
}

request_code() {
  local path="$1"
  local credential="${2:-}"
  local arguments=(
    --silent
    --output "${response_body}"
    --dump-header "${response_headers}"
    --write-out '%{http_code}'
    "http://127.0.0.1:${port}${path}"
  )
  if [[ -n "${credential}" ]]; then
    arguments+=(--header "authorization: Bearer ${credential}")
  fi
  curl "${arguments[@]}"
}

wait_for_code() {
  local expected="$1"
  local path="$2"
  local credential="${3:-}"
  local actual='000'
  for _ in $(seq 1 200); do
    actual="$(request_code "${path}" "${credential}" || true)"
    if [[ "${actual}" = "${expected}" ]]; then
      return 0
    fi
    if ! kill -0 "${server_pid}" 2>/dev/null; then
      echo "authorization reload E2E server exited while waiting for ${path}" >&2
      return 1
    fi
    sleep 0.05
  done
  echo "authorization reload E2E expected ${expected} for ${path}, got ${actual}" >&2
  return 1
}

assert_unavailable_response() {
  wait_for_code 503 /metrics "${new_key}"
  grep -q '"code":"AUTHORIZATION_PROVIDER_UNAVAILABLE"' "${response_body}"
  grep -q '"retryable":true' "${response_body}"
  grep -Eiq '^cache-control:[[:space:]]*no-store' "${response_headers}"
  wait_for_code 200 /health/live
}

publish_configuration "${old_configuration}"
first_log="${test_root}/server-first.log"
start_server "${first_log}"
wait_for_code 200 /health/ready
wait_for_code 200 /metrics "${old_key}"
wait_for_code 401 /metrics "${new_key}"

publish_configuration "${new_configuration}"
wait_for_code 200 /metrics "${new_key}"
wait_for_code 401 /metrics "${old_key}"
wait_for_code 200 /health/ready
wait_for_code 200 /metrics "${new_key}"
if ! grep -q '"configurationGeneration":102' "${response_body}"; then
  echo 'authorization reload E2E did not observe generation 102 in metrics' >&2
  exit 1
fi

# Different content at the same generation must fail closed. Republishing the
# exact last-good content proves digest-equivalent recovery without inventing a
# new generation.
publish_configuration \
  "${stale_key}=tenant-e2e|subject=stale-agent|allow=metrics.read|policy_generation=102"
assert_unavailable_response
publish_configuration "${new_configuration}"
wait_for_code 200 /health/ready
wait_for_code 200 /metrics "${new_key}"

# A missing source also fails closed; restoring identical bytes recovers.
mv -- "${key_file}" "${key_file}.missing"
assert_unavailable_response
mv -- "${key_file}.missing" "${key_file}"
sync -f "${test_root}"
wait_for_code 200 /health/ready
wait_for_code 200 /metrics "${new_key}"

# Malformed content is never served from the retained old snapshot. A strictly
# newer complete snapshot restores service and revokes the previous key.
publish_configuration $'broken\nconfiguration'
assert_unavailable_response
publish_configuration "${final_configuration}"
wait_for_code 200 /health/ready
wait_for_code 200 /metrics "${final_key}"
if ! grep -q '"configurationGeneration":103' "${response_body}"; then
  echo 'authorization reload E2E did not observe generation 103 in metrics' >&2
  exit 1
fi
if ! grep -q '"configurationReloadSuccesses":4' "${response_body}" \
    || ! grep -q '"configurationReloadFailures":3' "${response_body}" \
    || ! grep -q '"configurationAvailable":true' "${response_body}"; then
  echo 'authorization reload E2E metrics did not preserve the expected transition history' >&2
  exit 1
fi
wait_for_code 401 /metrics "${new_key}"

kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=''

second_log="${test_root}/server-restarted.log"
start_server "${second_log}"
wait_for_code 200 /health/ready
wait_for_code 200 /metrics "${final_key}"
wait_for_code 401 /metrics "${old_key}"
wait_for_code 401 /metrics "${new_key}"

# Neither credentials nor the full private-file path may enter logs, responses,
# metrics, or other receipts. The source file itself is intentionally excluded.
for secret in "${old_key}" "${new_key}" "${final_key}" "${stale_key}" "${key_file}"; do
  if rg --text --fixed-strings --quiet --glob '!api-keys' --glob '!data/**' \
      "${secret}" "${test_root}"; then
    echo 'authorization reload E2E detected secret material in observable output' >&2
    exit 1
  else
    scan_status=$?
    if (( scan_status != 1 )); then
      echo "authorization reload E2E secret scan failed with exit ${scan_status}" >&2
      exit "${scan_status}"
    fi
  fi
done

echo 'AUTHORIZATION RELOAD E2E PASS: monotonic rotation, fail-closed recovery, restart and redaction'
