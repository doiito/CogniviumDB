#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" -ne 1 || ! -d "$1" ]]; then
  echo 'usage: test-portable-backup.sh <backup-directory>' >&2
  exit 2
fi

backup_dir="$1"
source ./scripts/lib/product-artifacts.sh
server_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
test_parent="${TMPDIR:-/tmp}"
test_root="$(mktemp -d "${test_parent%/}/cognivium-portable.XXXXXX")"
server_pid=""
port="${COGNIVIUM_PORTABLE_PORT:-18081}"
log_file="${test_root}/server.log"

cleanup() {
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  rm -rf "${test_root}"
}
trap cleanup EXIT

assert_contains() {
  local output="$1"
  local expected="$2"
  local label="$3"
  if [[ "${output}" != *"${expected}"* ]]; then
    echo "portable backup ${label} did not contain: ${expected}" >&2
    echo "${output}" >&2
    return 1
  fi
}

wait_for_ready() {
  for _ in $(seq 1 100); do
    if curl --fail --silent "http://127.0.0.1:${port}/health/ready" >/dev/null; then
      return 0
    fi
    if ! kill -0 "${server_pid}" 2>/dev/null; then
      echo 'portable backup server exited before readiness' >&2
      sed -n '1,240p' "${log_file}" >&2
      return 1
    fi
    sleep 0.05
  done
  echo 'portable backup server readiness timed out' >&2
  sed -n '1,240p' "${log_file}" >&2
  return 1
}

integrity="$("${server_binary}" verify-backup --directory "${backup_dir}")"
assert_contains "${integrity}" '"scope": "file-integrity"' 'immutable backup integrity'
assert_contains "${integrity}" '"commit_seq": 57' 'immutable backup snapshot'
before="$(COGNIVIUM_POINT_FILTER=off "${server_binary}" verify --data-dir "${backup_dir}")"
grep -q '"format_version": 6' "${backup_dir}/base/MANIFEST.json"
assert_contains "${before}" '"valid": true' 'initial verify'
assert_contains "${before}" '"commit_seq": 57' 'commit sequence'
python3 -c 'import json,sys; manifest=json.load(open(sys.argv[1])); assert len(manifest["sealed"]) > 1, "portable fixture must include multiple sealed WAL segments"; assert manifest["format_version"] == 2 and manifest["current_frame_version"] == 2; assert all(s["frame_version"] == 2 for s in manifest["sealed"]), "peer fixture must exercise v2 coverage headers"' "${backup_dir}/wal/MANIFEST.json"

COGNIVIUM_API_KEYS='integration-key=tenant-e2e,system-integration-key=system' \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
  "${server_binary}" serve --data-dir "${backup_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!
wait_for_ready

claims="$(curl --fail --silent "http://127.0.0.1:${port}/v1/knowledge/claims/current?valid_time=1&snapshot_seq=1" -H 'authorization: Bearer integration-key')"
assert_contains "${claims}" 'entity:server-1' 'historical claim'
resources="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources/search" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"filter":{"operator":"exact","field":"kind","value":"artifact"},"limit":10}')"
assert_contains "${resources}" 'urn:e2e:artifact' 'resource index'
memories="$(curl --fail --silent "http://127.0.0.1:${port}/v1/memories?agent_id=agent-e2e" -H 'authorization: Bearer integration-key')"
assert_contains "${memories}" '"kind":"episodic"' 'memory'
semantic="$(curl --fail --silent "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1" -H 'authorization: Bearer integration-key')"
assert_contains "${semantic}" '"projection_status":"succeeded"' 'semantic document'
projection="$(curl --fail --silent "http://127.0.0.1:${port}/v1/projections/e2e-person-view/rows" -H 'authorization: Bearer integration-key')"
assert_contains "${projection}" '"name":"Ada"' 'typed projection'
typed_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.ordinal >= 0 AND r.attr.ordinal < 1 RETURN r.id LIMIT 100","valid_time":150,"max_rows":100,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
assert_contains "${typed_query}" 'composed-access-0' 'typed query result'
assert_contains "${typed_query}" '"actual_access_operator":"range_index_lookup"' 'typed index operator'
graph="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/retrieval/graph-rag" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"query":"persistent delta","query_vector":[],"max_hops":2,"max_candidates":50,"max_evidence":20,"valid_time":1}')"
assert_contains "${graph}" 'path:1' 'graph result'
assert_contains "${graph}" '"graph_access_operator":"CsrCscGraphExpand"' 'graph generation operator'
metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
assert_contains "${metrics}" '"storage_range_watermark_bands":3' 'nonuniform v6 coverage'
assert_contains "${metrics}" '"storage_maximum_range_watermark":57' 'range watermark'
assert_contains "${metrics}" '"resource_index_generation":2' 'scalar generation'
assert_contains "${metrics}" '"claim_index_generation":5' 'text generation'
assert_contains "${metrics}" '"claim_vector_index_generation":2' 'vector generation'
assert_contains "${metrics}" '"claim_graph_index_generation":2' 'graph generation'
assert_contains "${metrics}" '"index_artifact_opens_total":3' 'artifact opens'
if [[ "${COGNIVIUM_POINT_FILTER:-off}" == 'blocked-bloom-12' ]]; then
  curl --fail --silent "http://127.0.0.1:${port}/v1/resources/composed-access-0" -H 'authorization: Bearer integration-key' | grep -q 'composed-access-0'
  source scripts/lib/filter-metrics.sh
  assert_filter_metrics "$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
fi

kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
after="$("${server_binary}" verify --data-dir "${backup_dir}")"
assert_contains "${after}" '"valid": true' 'final verify'
assert_contains "${after}" '"commit_seq": 57' 'final commit sequence'

echo "PORTABLE BACKUP PASS: source=${COGNIVIUM_PORTABLE_SOURCE:-unknown} consumer=$(uname -m)"
