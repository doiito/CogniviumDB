#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/product-artifacts.sh
require_gate_tools basename curl dirname kill mktemp python3 realpath rm sed seq sleep

oracle="${COGNIVIUM_CRASH_E2E_ORACLE:-}"
if [[ -z "${oracle}" || "${oracle}" != /* || "${oracle}" == / || -e "${oracle}" || -L "${oracle}" ]]; then
  echo 'COGNIVIUM_CRASH_E2E_ORACLE must be a new absolute non-root path' >&2
  exit 2
fi
oracle_parent="$(dirname -- "${oracle}")"
oracle_name="$(basename -- "${oracle}")"
if [[ ! -d "${oracle_parent}" || -L "${oracle_parent}" ]]; then
  echo 'crash recovery oracle parent must be an existing non-link directory' >&2
  exit 2
fi
canonical_oracle_parent="$(realpath -e -- "${oracle_parent}")"
if [[ "${canonical_oracle_parent}/${oracle_name}" != "${oracle}" || "${oracle_name}" == . || "${oracle_name}" == .. ]]; then
  echo 'crash recovery oracle path must already be canonical' >&2
  exit 2
fi

server_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
test_parent="${TMPDIR:-/tmp}"
if [[ "${test_parent}" != /* || ! -d "${test_parent}" || -L "${test_parent}" ]]; then
  echo 'crash recovery TMPDIR must be an absolute non-link directory' >&2
  exit 2
fi
test_parent="$(realpath -e -- "${test_parent}")"
test_root="$(mktemp -d "${test_parent%/}/cognivium-crash-e2e.XXXXXX")"
test_root="$(realpath -e -- "${test_root}")"
data_dir="${test_root}/data"
backup_dir="${test_root}/backup"
server_log="${test_root}/server.log"
port="${COGNIVIUM_CRASH_E2E_PORT:-18102}"
if [[ ! "${port}" =~ ^[0-9]+$ ]] || (( port < 1024 || port > 65535 )); then
  echo 'COGNIVIUM_CRASH_E2E_PORT must be an unprivileged TCP port' >&2
  exit 2
fi
base_url="http://127.0.0.1:${port}"
token=allocator-crash-key
server_pid=""

cleanup() {
  local status=$?
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  if [[ "${COGNIVIUM_CRASH_E2E_KEEP_FAILURE:-0}" == 1 && "${status}" -ne 0 ]]; then
    echo "crash recovery failed workspace preserved: ${test_root}" >&2
  elif [[ -d "${test_root}" && ! -L "${test_root}" \
      && "$(dirname -- "${test_root}")" == "${test_parent}" \
      && "$(basename -- "${test_root}")" == cognivium-crash-e2e.* ]]; then
    rm -rf -- "${test_root}"
  fi
}
trap cleanup EXIT

wait_for_ready() {
  for _ in $(seq 1 600); do
    if curl --fail --silent "${base_url}/health/ready" >/dev/null; then
      return 0
    fi
    if ! kill -0 "${server_pid}" 2>/dev/null; then
      echo 'crash recovery daemon exited before readiness' >&2
      sed -n '1,240p' "${server_log}" >&2
      return 1
    fi
    sleep 0.05
  done
  echo 'crash recovery daemon readiness timed out' >&2
  sed -n '1,240p' "${server_log}" >&2
  return 1
}

start_server() {
  local root="$1"
  COGNIVIUM_API_KEYS="${token}=tenant-allocator-crash" \
    COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
    "${server_binary}" serve --data-dir "${root}" --listen "127.0.0.1:${port}" \
    >>"${server_log}" 2>&1 &
  server_pid=$!
  wait_for_ready
}

stop_server() {
  kill -TERM "${server_pid}"
  wait "${server_pid}"
  server_pid=""
}

start_server "${data_dir}"
for version in $(seq 1 16); do
  expected=null
  if (( version > 1 )); then expected=$((version - 1)); fi
  body="{\"id\":\"allocator-crash-resource\",\"expected_version\":${expected},\"payload\":{\"kind\":\"resource\",\"iri\":\"urn:allocator-crash:${version}\",\"scope\":\"allocator-correctness\"}}"
  curl --fail --silent --show-error \
    --request POST "${base_url}/v1/resources" \
    --header 'content-type: application/json' \
    --header "authorization: Bearer ${token}" \
    --header "idempotency-key: allocator-crash-${version}" \
    --data "${body}" >"${test_root}/write-${version}.json"
  python3 - "${test_root}/write-${version}.json" "${version}" <<'PY'
import json
import pathlib
import sys

value = json.loads(pathlib.Path(sys.argv[1]).read_text(encoding="utf-8"))
version = int(sys.argv[2])
assert value["id"] == "allocator-crash-resource"
assert value["version"] == version
assert value["commit_seq"] == version
assert value["idempotent_replay"] is False
PY
done

kill -KILL "${server_pid}"
crash_status=0
wait "${server_pid}" || crash_status=$?
server_pid=""
if (( crash_status != 137 )); then
  echo "crash recovery daemon SIGKILL status differs: ${crash_status}" >&2
  exit 1
fi

"${server_binary}" verify --data-dir "${data_dir}" >"${test_root}/post-crash-verify.json"
start_server "${data_dir}"
curl --fail --silent --show-error \
  "${base_url}/v1/resources/allocator-crash-resource" \
  --header "authorization: Bearer ${token}" >"${test_root}/recovered-resource.json"

replay_body='{"id":"allocator-crash-resource","expected_version":15,"payload":{"kind":"resource","iri":"urn:allocator-crash:16","scope":"allocator-correctness"}}'
curl --fail --silent --show-error \
  --request POST "${base_url}/v1/resources" \
  --header 'content-type: application/json' \
  --header "authorization: Bearer ${token}" \
  --header 'idempotency-key: allocator-crash-16' \
  --data "${replay_body}" >"${test_root}/replay.json"

successor_body='{"id":"allocator-crash-resource","expected_version":16,"payload":{"kind":"resource","iri":"urn:allocator-crash:17","scope":"allocator-correctness"}}'
curl --fail --silent --show-error \
  --request POST "${base_url}/v1/resources" \
  --header 'content-type: application/json' \
  --header "authorization: Bearer ${token}" \
  --header 'idempotency-key: allocator-crash-17' \
  --data "${successor_body}" >"${test_root}/successor.json"
stop_server

"${server_binary}" checkpoint --data-dir "${data_dir}" >"${test_root}/checkpoint.json"
"${server_binary}" verify --data-dir "${data_dir}" >"${test_root}/final-verify.json"
"${server_binary}" backup --data-dir "${data_dir}" --output "${backup_dir}" >"${test_root}/backup.json"
"${server_binary}" verify-backup --directory "${backup_dir}" >"${test_root}/backup-integrity.json"

start_server "${backup_dir}"
curl --fail --silent --show-error \
  "${base_url}/v1/resources/allocator-crash-resource" \
  --header "authorization: Bearer ${token}" >"${test_root}/backup-resource.json"
stop_server
"${server_binary}" verify --data-dir "${backup_dir}" >"${test_root}/backup-final-verify.json"

python3 - \
  "${test_root}/post-crash-verify.json" \
  "${test_root}/recovered-resource.json" \
  "${test_root}/replay.json" \
  "${test_root}/successor.json" \
  "${test_root}/checkpoint.json" \
  "${test_root}/backup.json" \
  "${test_root}/backup-integrity.json" \
  "${test_root}/backup-resource.json" \
  "${test_root}/final-verify.json" \
  "${test_root}/backup-final-verify.json" \
  "${oracle}" <<'PY'
import json
import os
import pathlib
import sys


def load(index):
    return json.loads(pathlib.Path(sys.argv[index]).read_text(encoding="utf-8"))


post_crash = load(1)
recovered = load(2)
replay = load(3)
successor = load(4)
checkpoint = load(5)
backup = load(6)
integrity = load(7)
backup_resource = load(8)
final_verify = load(9)
backup_final_verify = load(10)
output = pathlib.Path(sys.argv[11])

assert post_crash["valid"] is True and post_crash["commit_seq"] == 16
assert recovered["id"] == "allocator-crash-resource"
assert recovered["version"] == 16
assert recovered["payload"]["iri"] == "urn:allocator-crash:16"
assert replay["id"] == "allocator-crash-resource"
assert replay["version"] == 16 and replay["commit_seq"] == 16
assert replay["idempotent_replay"] is True
assert successor["id"] == "allocator-crash-resource"
assert successor["version"] == 17 and successor["commit_seq"] == 17
assert successor["idempotent_replay"] is False
assert checkpoint["commit_seq"] == 17
assert backup["commit_seq"] == 17
assert integrity["valid"] is True and integrity["scope"] == "file-integrity"
assert integrity["commit_seq"] == 17
assert backup_resource["id"] == "allocator-crash-resource"
assert backup_resource["version"] == 17
assert backup_resource["payload"]["iri"] == "urn:allocator-crash:17"
assert final_verify["valid"] is True and final_verify["commit_seq"] == 17
assert backup_final_verify["valid"] is True and backup_final_verify["commit_seq"] == 17

oracle = {
    "schema": "cognivium.allocator-crash-recovery-oracle.v1",
    "scenario": "acknowledged-resource-update-sigkill-v1",
    "crash_signal": "SIGKILL",
    "acknowledged_writes": 16,
    "post_crash_verify": {"valid": post_crash["valid"], "commit_seq": post_crash["commit_seq"]},
    "recovered_resource": {
        "id": recovered["id"],
        "version": recovered["version"],
        "iri": recovered["payload"]["iri"],
    },
    "idempotent_replay": {
        "version": replay["version"],
        "commit_seq": replay["commit_seq"],
        "replayed": replay["idempotent_replay"],
    },
    "successor": {
        "version": successor["version"],
        "commit_seq": successor["commit_seq"],
        "replayed": successor["idempotent_replay"],
    },
    "checkpoint_head": checkpoint["commit_seq"],
    "backup_head": backup["commit_seq"],
    "backup_integrity": {
        "valid": integrity["valid"],
        "scope": integrity["scope"],
        "commit_seq": integrity["commit_seq"],
    },
    "backup_resource": {
        "id": backup_resource["id"],
        "version": backup_resource["version"],
        "iri": backup_resource["payload"]["iri"],
    },
    "final_verify": {"valid": final_verify["valid"], "commit_seq": final_verify["commit_seq"]},
    "backup_reopen_verify": {
        "valid": backup_final_verify["valid"],
        "commit_seq": backup_final_verify["commit_seq"],
    },
}
payload = (json.dumps(oracle, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n").encode()
temporary = output.with_name(f".{output.name}.tmp.{os.getpid()}")
descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
try:
    view = memoryview(payload)
    while view:
        written = os.write(descriptor, view)
        if written <= 0:
            raise OSError("short oracle write")
        view = view[written:]
    os.fsync(descriptor)
finally:
    os.close(descriptor)
os.replace(temporary, output)
directory = os.open(output.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
try:
    os.fsync(directory)
finally:
    os.close(directory)
PY

echo 'PRODUCT CRASH RECOVERY E2E PASS: acknowledged SIGKILL recovery, durable idempotency, successor checkpoint and verified backup reopen'
