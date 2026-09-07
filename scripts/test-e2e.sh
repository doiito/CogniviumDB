#!/usr/bin/env bash
set -euo pipefail

test_root="$(mktemp -d /tmp/cognivium-e2e.XXXXXX)"
server_pid=""
cleanup() {
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  rm -rf "${test_root}"
}
trap cleanup EXIT

port="${COGNIVIUM_E2E_PORT:-18080}"
data_dir="${test_root}/data"
log_file="${test_root}/server.log"
COGNIVIUM_API_KEYS='integration-key=tenant-e2e' \
  target/production/cogniviumd serve --data-dir "${data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!

for _ in $(seq 1 100); do
  if curl --fail --silent "http://127.0.0.1:${port}/health/ready" >/dev/null; then break; fi
  sleep 0.05
done
curl --fail --silent "http://127.0.0.1:${port}/health/ready" | grep -q 'ready'

unauthorized="$(curl --silent --output /dev/null --write-out '%{http_code}' "http://127.0.0.1:${port}/metrics")"
test "${unauthorized}" = "401"

payload='{"subject":"entity:server-1","predicate":"status","object":{"type":"string","value":"degraded"},"valid_from":0,"confidence":0.98,"evidence":{"artifact_uri":"urn:log:42","content_hash":"sha256:abc","locator":"line:17","trust":0.95},"embedding":[0.8,0.2,0.1],"text":"服务器磁盘压力导致降级"}'
first="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: e2e-1' -d "${payload}")"
echo "${first}" | grep -q '"commitSeq":1'
claim_id="$(echo "${first}" | sed -n 's/.*"claimIds":\["\([^"]*\)"\].*/\1/p')"
test -n "${claim_id}"
second="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: e2e-1' -d "${payload}")"
echo "${second}" | grep -q '"idempotentReplay":true'

bundle="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/retrieval/graph-rag" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"query":"磁盘压力","query_vector":[0.8,0.2,0.1],"max_hops":2,"max_candidates":50,"max_evidence":20,"valid_time":1}')"
echo "${bundle}" | grep -q 'entity:server-1'
echo "${bundle}" | grep -q 'urn:log:42'

context="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/schema/contexts" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: context-1' -d '{"context_id":"urn:cognivium:context:e2e:v1","document":{"@context":{"name":"https://schema.example/name"}},"actor":"e2e-admin"}')"
echo "${context}" | grep -q 'blake3:'

transition="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/claims/${claim_id}/transitions" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: expire-1' -d '{"expected_system_from":1,"new_status":"expired","actor":"e2e-admin","reason":"E2E lifecycle check"}')"
echo "${transition}" | grep -q '"commit_seq":3'

kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
target/production/cogniviumd verify --data-dir "${data_dir}" | grep -q '"valid": true'
target/production/cogniviumd checkpoint --data-dir "${data_dir}" | grep -q '"commit_seq": 3'
target/production/cogniviumd backup --data-dir "${data_dir}" --output "${test_root}/backup" | grep -q '"commit_seq": 3'
target/production/cogniviumd verify --data-dir "${test_root}/backup" | grep -q '"valid": true'

COGNIVIUM_API_KEYS='integration-key=tenant-e2e' \
  target/production/cogniviumd serve --data-dir "${data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!
for _ in $(seq 1 100); do
  if curl --fail --silent "http://127.0.0.1:${port}/health/ready" >/dev/null; then break; fi
  sleep 0.05
done
claims="$(curl --fail --silent "http://127.0.0.1:${port}/v1/knowledge/claims/current?valid_time=1&snapshot_seq=1" -H 'authorization: Bearer integration-key')"
echo "${claims}" | grep -q 'entity:server-1'

echo 'E2E PASS: auth, ingest, idempotency, retrieval, context registry, claim lifecycle, time travel, restart recovery'
