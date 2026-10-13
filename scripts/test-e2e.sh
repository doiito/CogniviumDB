#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/product-artifacts.sh
server_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"

test_parent="${TMPDIR:-/tmp}"
test_root="$(mktemp -d "${test_parent%/}/cognivium-e2e.XXXXXX")"
export_backup="${COGNIVIUM_E2E_EXPORT_BACKUP:-}"
server_pid=""
cleanup() {
  local exit_status=$?
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  if [[ "${COGNIVIUM_E2E_KEEP_FAILURE:-0}" = 1 && "${exit_status}" -ne 0 ]]; then
    echo "E2E preserved failed workspace: ${test_root}" >&2
  else
    rm -rf "${test_root}"
  fi
}
trap cleanup EXIT

wait_for_ready() {
  local attempts="${COGNIVIUM_E2E_READY_ATTEMPTS:-600}"
  if [[ ! "${attempts}" =~ ^[1-9][0-9]*$ ]]; then
    echo 'COGNIVIUM_E2E_READY_ATTEMPTS must be a positive integer' >&2
    return 1
  fi
  for _ in $(seq 1 "${attempts}"); do
    if curl --fail --silent "http://127.0.0.1:${port}/health/ready" >/dev/null; then
      return 0
    fi
    if ! kill -0 "${server_pid}" 2>/dev/null; then
      echo 'E2E server exited before readiness' >&2
      sed -n '1,240p' "${log_file}" >&2
      return 1
    fi
    sleep 0.05
  done
  echo "E2E server readiness timed out after ${attempts} attempts" >&2
  sed -n '1,240p' "${log_file}" >&2
  return 1
}

assert_contains() {
  local output="$1"
  local expected="$2"
  local label="$3"
  if [[ "${output}" != *"${expected}"* ]]; then
    echo "E2E ${label} output did not contain expected value: ${expected}" >&2
    echo "${output}" >&2
    return 1
  fi
}

assert_matches() {
  local output="$1"
  local expected="$2"
  local label="$3"
  if [[ ! "${output}" =~ ${expected} ]]; then
    echo "E2E ${label} output did not match expected expression: ${expected}" >&2
    echo "${output}" >&2
    return 1
  fi
}

port="${COGNIVIUM_E2E_PORT:-18080}"
data_dir="${test_root}/data"
log_file="${test_root}/server.log"
COGNIVIUM_API_KEYS='integration-key=tenant-e2e,system-integration-key=system' \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
  "${server_binary}" serve --data-dir "${data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!
wait_for_ready

if [[ "${COGNIVIUM_CRC32_KERNEL:-auto}" == 'portable' ]]; then
  assert_contains "$(<"${log_file}")" '"crc32_kernel":"portable_slicing_by_8"' 'portable CRC startup'
fi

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
context_hash="$(echo "${context}" | sed -n 's/.*"resource_id":"\([^"]*\)".*/\1/p')"
test -n "${context_hash}"
semantic="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/semantic/process" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d "{\"context_hash\":\"${context_hash}\",\"document\":{\"name\":\"Alice\"},\"deadline_ms\":1000}")"
echo "${semantic}" | grep -q 'https://schema.example/name'
echo "${semantic}" | grep -q '"dataset_digest"'

transition="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/claims/${claim_id}/transitions" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: expire-1' -d '{"expected_system_from":1,"new_status":"expired","actor":"e2e-admin","reason":"E2E lifecycle check"}')"
echo "${transition}" | grep -q '"commit_seq":3'
query_result="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (c:Claim) FOR VALID TIME AS OF $valid AS OF SYSTEM TIME $snapshot WHERE c.status = $status RETURN c.id, c.subject LIMIT 10","parameters":{"valid":1,"snapshot":1,"status":"verified"},"max_rows":100,"deadline_ms":1000,"consistency":"strict"}')"
echo "${query_result}" | grep -q '"mode":"analyze"'
echo "${query_result}" | grep -q 'entity:server-1'
echo "${query_result}" | grep -q '"tenant_filter"'
evidence_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME 1 RETURN c.id, e.id, e.locator LIMIT 10","valid_time":1,"max_rows":10,"max_scan_rows":100,"max_join_build_rows":10}')"
echo "${evidence_query}" | grep -q '"e.locator":"line:17"'
echo "${evidence_query}" | grep -q '"evidence_join"'
echo "${evidence_query}" | grep -q '"join_probe_rows":1'

artifact="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: artifact-1' -d '{"payload":{"kind":"artifact","uri":"urn:e2e:artifact","content_digest":"sha256:12345678","mime_type":"text/plain"}}')"
echo "${artifact}" | grep -q '"commit_seq":4'
artifact_id="$(echo "${artifact}" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')"
test -n "${artifact_id}"
chunk="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: chunk-1' -d "{\"payload\":{\"kind\":\"chunk\",\"artifact_id\":\"${artifact_id}\",\"locator\":\"line:1\",\"text\":\"durable source\"}}")"
echo "${chunk}" | grep -q '"commit_seq":5'

provenance="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/provenance/refs" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: provenance-1' -d '{"kind":"tool","external_id":"extractor","version":"1","digest":"sha256:12345678","producer_system":"e2e-runtime"}')"
echo "${provenance}" | grep -q '"commit_seq":6'
provenance_id="$(echo "${provenance}" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')"
test -n "${provenance_id}"
memory="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: memory-1' -d "{\"kind\":\"episodic\",\"agent_id\":\"agent-e2e\",\"content\":{\"result\":\"ok\"},\"text\":\"durable memory inspection\",\"event_time\":7000,\"provenance_ids\":[\"${provenance_id}\"]}")"
echo "${memory}" | grep -q '"commit_seq":7'
memory_search="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories/search" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"agent_id":"agent-e2e","kinds":["episodic"],"text":"MEMORY inspection","event_from":7000,"event_to":7001,"trace":true}')"
echo "${memory_search}" | grep -q '"access_operator":"memory_index_intersection"'
echo "${memory_search}" | grep -q '"authority_examined":1'
echo "${memory_search}" | grep -q '"event_time":7000'
receipt="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/execution-receipts" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: receipt-1' -d "{\"invocation_id\":\"inv-e2e\",\"producer_system\":\"e2e-runtime\",\"started_at\":1,\"finished_at\":2,\"input_digest\":\"sha256:12345678\",\"output_digest\":\"sha256:abcdefgh\",\"external_provenance_ids\":[\"${provenance_id}\"],\"knowledge_snapshot\":7,\"status\":\"succeeded\"}")"
echo "${receipt}" | grep -q '"commit_seq":8'
historical_memory_search="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories/search" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"snapshot_seq":7,"effective_at":7000,"text":"inspection","trace":true}')"
echo "${historical_memory_search}" | grep -q '"access_operator":"authority_version_scan"'
echo "${historical_memory_search}" | grep -q '"fallback_reason":"HISTORICAL_SNAPSHOT"'
receipt_id="$(echo "${receipt}" | sed -n 's/.*"id":"\([^"]*\)".*/\1/p')"
test -n "${receipt_id}"
ack="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/events/outbox/ack" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: ack-1' -d '{"consumer":"consumer-e2e","acknowledged_seq":8}')"
echo "${ack}" | grep -q '"commit_seq":9'
test "$(curl --fail --silent "http://127.0.0.1:${port}/v1/events/outbox?consumer=consumer-e2e" -H 'authorization: Bearer integration-key')" = '[]'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources/search" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"filter":{"operator":"exact","field":"kind","value":"artifact"},"limit":10}' | grep -q "${artifact_id}"

forbidden_index_status="$(curl --silent --output /dev/null --write-out '%{http_code}' -X POST "http://127.0.0.1:${port}/v1/indexes/generations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: forbidden-index-build' -d '{"index_id":"resource-current","provider":"builtin.scalar","config":{}}')"
test "${forbidden_index_status}" = "403"
index_generation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/generations" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: resource-index-build-2' -d '{"index_id":"resource-current","provider":"builtin.scalar","config":{"mode":"scalar"}}')"
echo "${index_generation}" | grep -q '"version":2'
echo "${index_generation}" | grep -q '"commit_seq":10'
index_activation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/resource-current/activate" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: resource-index-activate-2' -d '{"generation":2,"expected_active_generation":1}')"
echo "${index_activation}" | grep -q '"commit_seq":11'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/resource-current/generations" -H 'authorization: Bearer system-integration-key' | grep -q '"state":"active"'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources/search" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"filter":{"operator":"prefix","field":"uri","prefix":"urn:e2e"},"limit":10}' | grep -q "${artifact_id}"
bm25_generation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/generations" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-bm25-build-2' -d '{"index_id":"claim-fulltext","provider":"builtin.bm25.paged","config":{"data_page_bytes":16384,"directory_leaf_bytes":16384,"max_document_metadata_bytes":1048576,"compression":"raw"}}')"
echo "${bm25_generation}" | grep -q '"commit_seq":12'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/claim-fulltext/activate" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-bm25-activate-2' -d '{"generation":2,"expected_active_generation":null}' | grep -q '"commit_seq":13'
# Keep one current vector in the generation itself. The first claim was expired
# at commit 3 and the post-build claim below intentionally exercises overlay.
base_vector_payload='{"subject":"entity:vector-base","predicate":"status","object":{"type":"string","value":"stable"},"valid_from":0,"confidence":0.97,"evidence":{"artifact_uri":"urn:vector:base","content_hash":"sha256:base","locator":"line:1","trust":0.94},"embedding":[0.9,0.1,0.1],"text":"persistent vector base"}'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: persistent-index-base-1' -d "${base_vector_payload}" | grep -q '"commitSeq":14'
paged_vector_generation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/generations" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-paged-vector-build-2' -d '{"index_id":"claim-vector","provider":"builtin.vector.paged-exact","config":{"dimension":3,"data_page_bytes":16384,"directory_leaf_bytes":16384}}')"
echo "${paged_vector_generation}" | grep -q '"commit_seq":15'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/claim-vector/activate" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-paged-vector-activate-2' -d '{"generation":2,"expected_active_generation":null}' | grep -q '"commit_seq":16'
delta_payload='{"subject":"entity:server-2","predicate":"status","object":{"type":"string","value":"recovering"},"valid_from":0,"confidence":0.99,"evidence":{"artifact_uri":"urn:log:43","content_hash":"sha256:def","locator":"line:9","trust":0.96},"embedding":[0.1,0.9,0.1],"text":"持久索引增量 persistent delta"}'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: persistent-index-delta-1' -d "${delta_payload}" | grep -q '"commitSeq":17'
persistent_bundle="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/retrieval/graph-rag" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"query":"persistent delta","query_vector":[0.1,0.9,0.1],"max_hops":1,"max_candidates":50,"max_evidence":20,"valid_time":1}')"
echo "${persistent_bundle}" | grep -q 'entity:server-2'
echo "${persistent_bundle}" | grep -q '"text_index_generation":2'
echo "${persistent_bundle}" | grep -q '"vector_index_generation":2'
paged_vector_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
assert_matches "${paged_vector_metrics}" '"paged_vector_io":\{[^}]*"quantized_queries":[1-9][0-9]*' 'format 1.3 quantized queries'
assert_matches "${paged_vector_metrics}" '"paged_vector_io":\{[^}]*"quantized_code_records":[1-9][0-9]*' 'format 1.3 quantized records'
assert_matches "${paged_vector_metrics}" '"paged_vector_io":\{[^}]*"quantized_code_pages":[1-9][0-9]*' 'format 1.3 quantized pages'
assert_matches "${paged_vector_metrics}" '"paged_vector_io":\{[^}]*"quantized_code_extents":[1-9][0-9]*' 'format 1.3 quantized extents'
assert_matches "${paged_vector_metrics}" '"paged_vector_io":\{[^}]*"quantized_code_bytes":[1-9][0-9]*' 'format 1.3 quantized bytes'
assert_matches "${paged_vector_metrics}" '"paged_vector_io":\{[^}]*"checksum_failures":0' 'paged vector checksum failures'
claim_fulltext_generations="$(curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/claim-fulltext/generations" -H 'authorization: Bearer system-integration-key')"
echo "${claim_fulltext_generations}" | grep -q '"provider":"builtin.bm25.paged"'
echo "${claim_fulltext_generations}" | grep -q '"artifact":{"manifest_digest"'
assert_contains "${paged_vector_metrics}" '"paged_fulltext_query_memory_admissions_total":' 'paged full-text memory admissions'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/claim-vector/generations" -H 'authorization: Bearer system-integration-key' | grep -q '"recall_at_k"'
shape_set="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/schema/shapes" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: shape-register-1' -d '{"shape_set_id":"e2e-entity-contract","actor":"e2e-schema-admin","document":{"shapes":[{"shape_id":"e2e-entity-shape","target":"entity","properties":[{"path":"state","min_count":1,"max_count":1,"datatype":"string","in":["ready"]}]}]}}')"
echo "${shape_set}" | grep -q '"commit_seq":18'
shape_activation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/schema/shapes/e2e-entity-contract/activate" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: shape-activate-1' -d '{"generation":1,"expected_active_generation":null,"actor":"e2e-schema-admin"}')"
echo "${shape_activation}" | grep -q '"commit_seq":19'
invalid_shape_status="$(curl --silent --output /dev/null --write-out '%{http_code}' -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: shape-invalid-resource' -d '{"payload":{"kind":"entity","canonical_id":"e2e-invalid-state","entity_type":"service","state":"blocked"}}')"
test "${invalid_shape_status}" = "400"
ontology="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/schema/ontologies" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: ontology-register-1' -d '{"ontology_id":"e2e-people","actor":"e2e-schema-admin","deadline_ms":1000,"document":{"axioms":[{"kind":"subclass","subject":"urn:type:Employee","object":"urn:type:Person"}]}}')"
echo "${ontology}" | grep -q '"commit_seq":20'
ontology_activation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/schema/ontologies/e2e-people/activate" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: ontology-activate-1' -d '{"generation":1,"expected_active_generation":null,"actor":"e2e-schema-admin"}')"
echo "${ontology_activation}" | grep -q '"commit_seq":21'
projection_set="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/schema/projections" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: projection-register-1' -d '{"projection_set_id":"e2e-person-view","actor":"e2e-schema-admin","document":{"rules":[{"rule_id":"person-v1","target_type":"urn:type:Person","target_kind":"entity","fields":[{"source":"@id","target":"id","datatype":"iri","cardinality":"one","required":true},{"source":"https://schema.example/name","target":"name","datatype":"string","cardinality":"one","required":true}]}]}}')"
echo "${projection_set}" | grep -q '"commit_seq":22'
projection_build="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/schema/projections/e2e-person-view/build" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: projection-build-1' -d '{"generation":1,"actor":"e2e-schema-admin","deadline_ms":1000}')"
echo "${projection_build}" | grep -q '"commit_seq":23'
projection_activation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/schema/projections/e2e-person-view/activate" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: projection-activate-1' -d '{"generation":1,"expected_active_generation":null,"actor":"e2e-schema-admin"}')"
echo "${projection_activation}" | grep -q '"commit_seq":24'
semantic_document="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/semantic/documents" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: semantic-document-1' -d "{\"id\":\"semantic-e2e-1\",\"context_hash\":\"${context_hash}\",\"document\":{\"@id\":\"urn:employee:1\",\"@type\":\"urn:type:Employee\",\"name\":\"Ada\"},\"ontology_id\":\"e2e-people\",\"projection_set_id\":\"e2e-person-view\",\"deadline_ms\":1000}")"
echo "${semantic_document}" | grep -q '"commit_seq":25'
curl --fail --silent "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1" -H 'authorization: Bearer integration-key' | grep -q '"projection_status":"succeeded"'
curl --fail --silent "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1/derived" -H 'authorization: Bearer integration-key' | grep -q 'urn:type:Person'
semantic_export_headers="${test_root}/semantic-export.headers"
semantic_compacted="$(curl --fail --silent --dump-header "${semantic_export_headers}" "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1/export" -H 'authorization: Bearer integration-key')"
assert_contains "${semantic_compacted}" '"@context"' 'semantic compacted export context'
assert_contains "${semantic_compacted}" '"name":"Ada"' 'semantic compacted export value'
grep -qi '^content-type: application/ld+json; charset=utf-8' "${semantic_export_headers}"
grep -qi '^cache-control: private, no-store' "${semantic_export_headers}"
grep -qi '^x-cognivium-export-profile: cognivium-semantic-safe-export-1' "${semantic_export_headers}"
grep -qi '^x-cognivium-dataset-digest: blake3:' "${semantic_export_headers}"
grep -qi '^x-cognivium-context-hash: blake3:' "${semantic_export_headers}"
semantic_nquads="$(curl --fail --silent "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1/export?format=n_quads" -H 'authorization: Bearer integration-key')"
assert_contains "${semantic_nquads}" '<urn:employee:1> <https://schema.example/name> "Ada" .' 'semantic N-Quads export'
semantic_export_limit_body="${test_root}/semantic-export-limit.json"
semantic_export_limit_status="$(curl --silent --output "${semantic_export_limit_body}" --write-out '%{http_code}' "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1/export?maximum_bytes=1" -H 'authorization: Bearer integration-key')"
test "${semantic_export_limit_status}" = "503"
grep -q '"code":"SEMANTIC_EXPORT_LIMIT"' "${semantic_export_limit_body}"
curl --fail --silent "http://127.0.0.1:${port}/v1/projections/e2e-person-view/rows" -H 'authorization: Bearer integration-key' | grep -q '"name":"Ada"'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/generations" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-bm25-build-3' -d '{"index_id":"claim-fulltext","provider":"builtin.bm25","config":{"k1":1.4}}' | grep -q '"commit_seq":26'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/claim-fulltext/activate" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-bm25-activate-3' -d '{"generation":3,"expected_active_generation":2}' | grep -q '"commit_seq":27'
reclamation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/claim-fulltext/reclaim" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-bm25-reclaim-2' -d '{"retain_retired_generations":0,"minimum_retired_commits":0,"max_reclaims":16,"quarantine_grace_seconds":3600}')"
echo "${reclamation}" | grep -q '"commit_seq":28'
echo "${reclamation}" | grep -q '"reclaimed_generations":\[2\]'
echo "${reclamation}" | grep -q '"physical_pending":0'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/claim-fulltext/generations" -H 'authorization: Bearer system-integration-key' | grep -q '"state":"reclaimed"'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/generations" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-bm25-build-4-low-overlay' -d '{"index_id":"claim-fulltext","provider":"builtin.bm25","config":{"max_overlay_documents":1}}' | grep -q '"commit_seq":29'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/claim-fulltext/activate" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-bm25-activate-4-low-overlay' -d '{"generation":4,"expected_active_generation":3}' | grep -q '"commit_seq":30'
for number in 1 2; do
  if [[ "${number}" = "1" ]]; then
    healing_subject="path:1"
    healing_object="entity:server-2"
  else
    healing_subject="path:2"
    healing_object="path:1"
  fi
  healing_payload="{\"subject\":\"${healing_subject}\",\"predicate\":\"status\",\"object\":{\"type\":\"resource\",\"value\":\"${healing_object}\"},\"valid_from\":0,\"confidence\":0.99,\"evidence\":{\"artifact_uri\":\"urn:healing:${number}\",\"content_hash\":\"sha256:healing${number}\",\"locator\":\"line:${number}\",\"trust\":0.96},\"embedding\":[0.2,0.7,0.1],\"text\":\"self healing delta ${number}\"}"
  curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H "idempotency-key: self-healing-delta-${number}" -d "${healing_payload}" | grep -q "\"commitSeq\":$((30 + number))"
done
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/health" -H 'authorization: Bearer system-integration-key' | grep -q '"status":"rebuild_pending"'
degraded_bundle="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/retrieval/graph-rag" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"query":"self healing delta 2","query_vector":[],"max_hops":1,"max_candidates":50,"max_evidence":20,"valid_time":1}')"
echo "${degraded_bundle}" | grep -q 'path:2'
echo "${degraded_bundle}" | grep -q '"text_index_generation":1'
echo "${degraded_bundle}" | grep -q '"index_degradation_reason":"INDEX_DELTA_LIMIT"'
maintenance="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/maintenance/run" -H 'authorization: Bearer system-integration-key')"
echo "${maintenance}" | grep -q '"success":true'
echo "${maintenance}" | grep -q '"previous_generation":4'
echo "${maintenance}" | grep -q '"current_generation":5'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/health" -H 'authorization: Bearer system-integration-key' | grep -q '"status":"healthy"'

relationship_resource="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: relationship-resource-1' -d '{"id":"resource-server-2","payload":{"kind":"entity","canonical_id":"entity:server-2","entity_type":"service","state":"ready"}}')"
echo "${relationship_resource}" | grep -q '"commit_seq":35'
index_access_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.kind = '\''artifact'\'' RETURN r.id ORDER BY r.id LIMIT 10","valid_time":1,"max_rows":10,"max_scan_rows":1000,"max_sort_rows":100,"deadline_ms":1000,"consistency":"strict"}')"
echo "${index_access_query}" | grep -q "${artifact_id}"
echo "${index_access_query}" | grep -q '"physical_operators":\["exact_index_lookup"'
echo "${index_access_query}" | grep -q '"actual_access_operator":"exact_index_lookup"'
echo "${index_access_query}" | grep -q '"candidate_rows":1'
echo "${index_access_query}" | grep -q '"statistics_source":"incremental_catalog"'
echo "${index_access_query}" | grep -q '"degraded":false'
typed_range_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.kind >= '\''artifact'\'' AND r.kind < '\''b'\'' RETURN COUNT(*) LIMIT 1","valid_time":1,"max_rows":10,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
echo "${typed_range_query}" | grep -q '"count":1'
echo "${typed_range_query}" | grep -q '"actual_access_operator":"range_index_lookup"'
echo "${typed_range_query}" | grep -q '"candidate_rows_by_path":\[1\]'
selective_range_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.kind < '\''b'\'' RETURN r.id LIMIT 10","valid_time":1,"max_rows":10,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
echo "${selective_range_query}" | grep -q "${artifact_id}"
echo "${selective_range_query}" | grep -q '"physical_operators":\["range_index_lookup"'
echo "${selective_range_query}" | grep -q '"actual_access_operator":"range_index_lookup"'
echo "${selective_range_query}" | grep -q '"candidate_rows":1'
typed_prefix_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"MATCH (r:Resource) WHERE r.kind STARTS WITH '\''art'\'' RETURN r.id LIMIT 10","valid_time":1,"max_rows":10,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
echo "${typed_prefix_query}" | grep -q "${artifact_id}"
echo "${typed_prefix_query}" | grep -q '"physical_operators":\["prefix_index_lookup"'
echo "${typed_prefix_query}" | grep -q '"actual_access_operator":"prefix_index_lookup"'
echo "${typed_prefix_query}" | grep -q '"candidate_rows":1'
relationship_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.subject = '\''entity:server-2'\'' AND r.kind = '\''entity'\'' RETURN c.id, r.id LIMIT 10","valid_time":1,"max_rows":10,"max_scan_rows":1000,"max_join_build_rows":100,"deadline_ms":1000,"consistency":"strict"}')"
echo "${relationship_query}" | grep -q '"r.id":"resource-server-2"'
echo "${relationship_query}" | grep -q '"relationship_expand"'
echo "${relationship_query}" | grep -q '"join_probe_rows":1'
echo "${relationship_query}" | grep -q '"planner_profile":"cognivium-cost-v1"'
echo "${relationship_query}" | grep -q '"physical_plan_digest":"blake3:'
echo "${relationship_query}" | grep -q '"statistics_stale":false'
echo "${relationship_query}" | grep -q '"relationship_endpoint_lookup"'
echo "${relationship_query}" | grep -q '"actual_access_operator":"relationship_endpoint_lookup"'
echo "${relationship_query}" | grep -q '"candidate_rows_by_path":\[1\]'
object_relationship_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (c:Claim)-[:OBJECT]->(r:Resource) WHERE r.id = '\''resource-server-2'\'' RETURN c.id, r.id LIMIT 10","valid_time":1,"max_rows":10,"max_scan_rows":1000,"max_join_build_rows":100,"deadline_ms":1000,"consistency":"strict"}')"
echo "${object_relationship_query}" | grep -q '"r.id":"resource-server-2"'
echo "${object_relationship_query}" | grep -Eq '"(claim_then_identity_lookup|resource_then_claim_adjacency)"'
echo "${object_relationship_query}" | grep -q '"actual_access_operator":"relationship_endpoint_lookup"'
relationship_count="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1","valid_time":1,"max_rows":10,"max_scan_rows":1000,"max_join_build_rows":100}')"
echo "${relationship_count}" | grep -q '"count":1'
path_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = '\''path:2'\'' RETURN c.id, n.subject LIMIT 10","valid_time":1,"max_rows":10,"max_scan_rows":1000,"max_join_build_rows":100,"max_path_frontier":100,"max_expanded_edges":1000}')"
echo "${path_query}" | grep -q '"n.subject":"path:1"'
echo "${path_query}" | grep -q '"n.subject":"entity:server-2"'
echo "${path_query}" | grep -q '"path_expand"'
echo "${path_query}" | grep -q '"expanded_edges":'
sorted_path_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = '\''path:2'\'' RETURN c.id, n.subject ORDER BY n.subject ASC SKIP 1 LIMIT 1","valid_time":1,"max_rows":10,"max_scan_rows":1000,"max_join_build_rows":100,"max_path_frontier":100,"max_expanded_edges":1000,"max_sort_rows":100}')"
echo "${sorted_path_query}" | grep -q '"n.subject":"path:1"'
echo "${sorted_path_query}" | grep -q '"sort"'
echo "${sorted_path_query}" | grep -q '"skip"'
echo "${sorted_path_query}" | grep -q '"sort_rows":2'

for number in $(seq 0 19); do
  first="other"
  second="other"
  valid_from=100
  if (( number < 8 )); then first="selected"; fi
  if (( number == 0 || (number >= 8 && number < 15) )); then second="selected"; fi
  if (( number == 0 )); then valid_from=0; fi
  curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H "idempotency-key: composed-access-${number}" -d "{\"id\":\"composed-access-${number}\",\"payload\":{\"kind\":\"resource\",\"iri\":\"urn:composed:${number}\",\"scope\":\"e2e\"},\"attributes\":{\"first\":\"${first}\",\"second\":\"${second}\",\"ordinal\":${number},\"valid_from\":${valid_from},\"valid_to\":200}}" >/dev/null
done
temporal_access_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) RETURN r.id LIMIT 100","valid_time":1,"max_rows":100,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
echo "${temporal_access_query}" | grep -q 'composed-access-0'
echo "${temporal_access_query}" | grep -q '"physical_operators":\["temporal_index_lookup"'
echo "${temporal_access_query}" | grep -q '"actual_access_operator":"temporal_index_lookup"'
echo "${temporal_access_query}" | grep -q '"candidate_rows":4'
echo "${temporal_access_query}" | grep -q '"statistics_source":"incremental_catalog"'
numeric_range_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.ordinal >= 0 AND r.attr.ordinal < 1 RETURN r.id LIMIT 100","valid_time":150,"max_rows":100,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
echo "${numeric_range_query}" | grep -q 'composed-access-0'
echo "${numeric_range_query}" | grep -q '"physical_operators":\["range_index_lookup"'
echo "${numeric_range_query}" | grep -q '"actual_access_operator":"range_index_lookup"'
echo "${numeric_range_query}" | grep -q '"candidate_rows":1'
intersection_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.first = '\''selected'\'' AND r.attr.second = '\''selected'\'' RETURN r.id LIMIT 100","valid_time":150,"max_rows":100,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
echo "${intersection_query}" | grep -q 'composed-access-0'
echo "${intersection_query}" | grep -q '"physical_operators":\["candidate_intersect"'
echo "${intersection_query}" | grep -q '"actual_access_operator":"candidate_intersect"'
echo "${intersection_query}" | grep -q '"candidate_rows_by_path":\[8,8\]'
echo "${intersection_query}" | grep -q '"candidate_rows":1'

graph_generation="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/generations" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-graph-build-2' -d '{"index_id":"claim-graph","provider":"builtin.graph.csr-csc","config":{}}')"
echo "${graph_generation}" | grep -q '"commit_seq":56'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/indexes/claim-graph/activate" -H 'content-type: application/json' -H 'authorization: Bearer system-integration-key' -H 'idempotency-key: claim-graph-activate-2' -d '{"generation":2,"expected_active_generation":null}' | grep -q '"commit_seq":57'
graph_bundle="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/retrieval/graph-rag" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"query":"persistent delta","query_vector":[],"max_hops":2,"max_candidates":50,"max_evidence":20,"valid_time":1}')"
echo "${graph_bundle}" | grep -q 'path:1'
echo "${graph_bundle}" | grep -q '"graph_index_generation":2'
echo "${graph_bundle}" | grep -q '"graph_access_operator":"CsrCscGraphExpand"'
echo "${graph_bundle}" | grep -q '"graph_adjacency_visits":'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/claim-graph/generations" -H 'authorization: Bearer system-integration-key' | grep -q '"artifact":{"manifest_digest"'

# Exercise the production HTTP boundary, opaque continuation rotation and exact
# completion receipt for constant-result-memory logical-order pagination.
streaming_page_one="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query/pages" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"query":{"cypher":"MATCH (r:Resource) WHERE r.attr.ordinal >= 0 RETURN r.id LIMIT 3","valid_time":150,"max_rows":3,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"},"page_rows":1,"execution":"streaming"}')"
assert_contains "${streaming_page_one}" '"id":"composed-access-0"' 'streaming page one row'
assert_contains "${streaming_page_one}" '"complete":false' 'streaming page one incomplete'
assert_contains "${streaming_page_one}" '"total_rows":null' 'streaming page one unknown total'
assert_contains "${streaming_page_one}" '"execution":"streaming"' 'streaming page one strategy'
assert_contains "${streaming_page_one}" '"source_complete":false' 'streaming page one source state'
streaming_cursor_one="$(echo "${streaming_page_one}" | sed -n 's/.*"continuation":"\([^"]*\)".*/\1/p')"
test -n "${streaming_cursor_one}"

streaming_page_two="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query/pages" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d "{\"continuation\":\"${streaming_cursor_one}\",\"page_rows\":1}")"
assert_contains "${streaming_page_two}" '"id":"composed-access-1"' 'streaming page two row'
assert_contains "${streaming_page_two}" '"ordinal":1' 'streaming page two ordinal'
streaming_cursor_two="$(echo "${streaming_page_two}" | sed -n 's/.*"continuation":"\([^"]*\)".*/\1/p')"
test -n "${streaming_cursor_two}"
test "${streaming_cursor_two}" != "${streaming_cursor_one}"

streaming_page_three="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query/pages" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d "{\"continuation\":\"${streaming_cursor_two}\",\"page_rows\":1}")"
assert_contains "${streaming_page_three}" '"id":"composed-access-10"' 'streaming page three row'
assert_contains "${streaming_page_three}" '"complete":true' 'streaming page completion'
assert_contains "${streaming_page_three}" '"total_rows":3' 'streaming exact completed total'
assert_contains "${streaming_page_three}" '"authority_point_batch_calls":3' 'streaming cumulative authority batches'
streaming_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
assert_contains "${streaming_metrics}" '"ordered_identity_provider_id":"builtin.ordered.persistent-avl"' 'streaming ordered provider identity'
assert_contains "${streaming_metrics}" '"ordered_identity_provider_version":1' 'streaming ordered provider version'

kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
verify_output="$("${server_binary}" verify --data-dir "${data_dir}")"
assert_contains "${verify_output}" '"valid": true' 'verify'
# Export a genuinely nonuniform v6 backup, not a v6 header normalized by a
# global checkpoint. Object projections move; WAL-record coverage remains Run.
range_wal_before="$(find "${data_dir}/wal" -type f -exec sha256sum {} + | sort)"
range_output="$("${server_binary}" checkpoint-range --data-dir "${data_dir}" --start 'system:object:1:' --end 'system:object:2:' --through 57)"
assert_contains "${range_output}" '"range_watermark": 57' 'range checkpoint'
assert_contains "${range_output}" '"durable_delta_watermark": 57' 'range durable coverage'
echo "${range_output}" | grep -Eq '"moved_rows": [1-9][0-9]*'
range_wal_after="$(find "${data_dir}/wal" -type f -exec sha256sum {} + | sort)"
test "${range_wal_before}" = "${range_wal_after}"
backup_output="$("${server_binary}" backup --data-dir "${data_dir}" --output "${test_root}/backup")"
assert_contains "${backup_output}" '"commit_seq": 57' 'backup'
backup_integrity="$("${server_binary}" verify-backup --directory "${test_root}/backup")"
assert_contains "${backup_integrity}" '"scope": "file-integrity"' 'backup integrity'
assert_contains "${backup_integrity}" '"commit_seq": 57' 'backup integrity snapshot'
backup_verify_output="$(COGNIVIUM_POINT_FILTER=off "${server_binary}" verify --data-dir "${test_root}/backup")"
assert_contains "${backup_verify_output}" '"valid": true' 'backup verify'
grep -q '"format_version": 6' "${test_root}/backup/base/MANIFEST.json"
checkpoint_output="$("${server_binary}" checkpoint --data-dir "${data_dir}")"
assert_contains "${checkpoint_output}" '"commit_seq": 57' 'checkpoint after range publication'

COGNIVIUM_API_KEYS='integration-key=tenant-e2e,system-integration-key=system' \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
  "${server_binary}" serve --data-dir "${data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!
wait_for_ready
restarted_memory_search="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories/search" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"agent_id":"agent-e2e","text":"durable inspection","event_from":7000,"event_to":7001,"trace":true}')"
echo "${restarted_memory_search}" | grep -q '"access_operator":"memory_index_intersection"'
echo "${restarted_memory_search}" | grep -q '"authority_examined":1'
claims="$(curl --fail --silent "http://127.0.0.1:${port}/v1/knowledge/claims/current?valid_time=1&snapshot_seq=1" -H 'authorization: Bearer integration-key')"
echo "${claims}" | grep -q 'entity:server-1'
echo "${claims}" | grep -q '"system_to":3'
authority_metrics_before="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
authority_gets_before="$(echo "${authority_metrics_before}" | sed -n 's/.*"storage_point_gets_total":\([0-9]*\).*/\1/p')"
curl --fail --silent "http://127.0.0.1:${port}/v1/resources/${artifact_id}?snapshot_seq=4" -H 'authorization: Bearer integration-key' | grep -q 'urn:e2e:artifact'
authority_metrics_after="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
authority_gets_after="$(echo "${authority_metrics_after}" | sed -n 's/.*"storage_point_gets_total":\([0-9]*\).*/\1/p')"
test -n "${authority_gets_before}"
test -n "${authority_gets_after}"
(( authority_gets_after > authority_gets_before ))
if [[ "${COGNIVIUM_POINT_FILTER:-off}" == 'blocked-bloom-12' ]]; then
  source scripts/lib/filter-metrics.sh
  assert_filter_metrics "${authority_metrics_after}"
fi
curl --fail --silent "http://127.0.0.1:${port}/v1/memories?agent_id=agent-e2e" -H 'authorization: Bearer integration-key' | grep -q '"kind":"episodic"'
curl --fail --silent "http://127.0.0.1:${port}/v1/execution-receipts/${receipt_id}" -H 'authorization: Bearer integration-key' | grep -q 'inv-e2e'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"MATCH (c:Claim) FOR VALID TIME AS OF 1 AS OF SYSTEM TIME 1 RETURN c","max_rows":10}' | grep -q 'entity:server-1'
restarted_relationship_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.subject = '\''entity:server-2'\'' AND r.kind = '\''entity'\'' RETURN c.id, r.id LIMIT 10","valid_time":1,"max_rows":10}')"
echo "${restarted_relationship_query}" | grep -q 'resource-server-2'
echo "${restarted_relationship_query}" | grep -q '"actual_access_operator":"relationship_endpoint_lookup"'
restarted_numeric_range_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.ordinal >= 0 AND r.attr.ordinal < 1 RETURN r.id LIMIT 100","valid_time":150,"max_rows":100,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
echo "${restarted_numeric_range_query}" | grep -q 'composed-access-0'
echo "${restarted_numeric_range_query}" | grep -q '"actual_access_operator":"range_index_lookup"'
restarted_temporal_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"EXPLAIN ANALYZE MATCH (r:Resource) RETURN r.id LIMIT 100","valid_time":1,"max_rows":100,"max_scan_rows":1000,"deadline_ms":1000,"consistency":"strict"}')"
echo "${restarted_temporal_query}" | grep -q 'composed-access-0'
echo "${restarted_temporal_query}" | grep -q '"actual_access_operator":"temporal_index_lookup"'
echo "${restarted_temporal_query}" | grep -q '"candidate_rows":4'
echo "${restarted_temporal_query}" | grep -q '"statistics_source":"incremental_catalog"'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"cypher":"MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = '\''path:2'\'' RETURN n.subject LIMIT 10","valid_time":1,"max_rows":10}' | grep -q 'entity:server-2'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/resource-current/generations" -H 'authorization: Bearer system-integration-key' | grep -q '"state":"active"'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/claim-fulltext/generations" -H 'authorization: Bearer system-integration-key' | grep -q '"state":"active"'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/claim-vector/generations" -H 'authorization: Bearer system-integration-key' | grep -q '"state":"active"'
curl --fail --silent "http://127.0.0.1:${port}/v1/indexes/claim-graph/generations" -H 'authorization: Bearer system-integration-key' | grep -q '"state":"active"'
curl --fail --silent "http://127.0.0.1:${port}/v1/schema/shapes" -H 'authorization: Bearer integration-key' | grep -q '"active":true'
curl --fail --silent "http://127.0.0.1:${port}/v1/schema/ontologies" -H 'authorization: Bearer integration-key' | grep -q '"active":true'
curl --fail --silent "http://127.0.0.1:${port}/v1/schema/projections" -H 'authorization: Bearer integration-key' | grep -q '"status":"active"'
curl --fail --silent "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1" -H 'authorization: Bearer integration-key' | grep -q '"projection_status":"succeeded"'
curl --fail --silent "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1/export" -H 'authorization: Bearer integration-key' | grep -q '"name":"Ada"'
curl --fail --silent "http://127.0.0.1:${port}/v1/semantic/documents/semantic-e2e-1/export?format=n_quads" -H 'authorization: Bearer integration-key' | grep -q '<urn:employee:1> <https://schema.example/name> "Ada" .'
curl --fail --silent "http://127.0.0.1:${port}/v1/projections/e2e-person-view/rows" -H 'authorization: Bearer integration-key' | grep -q '"name":"Ada"'
restarted_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
assert_contains "${restarted_metrics}" '"resource_index_generation":2' 'restarted resource index generation'
assert_contains "${restarted_metrics}" '"claim_index_generation":5' 'restarted full-text index generation'
assert_contains "${restarted_metrics}" '"claim_vector_index_generation":2' 'restarted vector index generation'
assert_contains "${restarted_metrics}" '"claim_graph_index_generation":2' 'restarted graph index generation'
assert_contains "${restarted_metrics}" '"index_artifact_opens_total":3' 'restarted artifact opens'
if [[ "${COGNIVIUM_ROW_GROUP_CACHE_BYTES:-}" = "1" ]]; then
  cache_metrics="${restarted_metrics}"
  assert_contains "${cache_metrics}" '"storage_row_group_cache_estimated_bytes":0' 'bounded cache bytes'
  assert_contains "${cache_metrics}" '"storage_row_group_cache_insertions":0' 'bounded cache admission'
  assert_matches "${cache_metrics}" '"storage_source_format_v3_readers":[1-9][0-9]*' 'v3 source readers'
  assert_matches "${cache_metrics}" '"storage_lazy_metadata_read_calls":[1-9][0-9]*' 'lazy metadata reads'
fi
restarted_graph_bundle="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/retrieval/graph-rag" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"query":"persistent delta","query_vector":[],"max_hops":2,"max_candidates":50,"max_evidence":20,"valid_time":1}')"
echo "${restarted_graph_bundle}" | grep -q 'path:1'
echo "${restarted_graph_bundle}" | grep -q '"graph_access_operator":"CsrCscGraphExpand"'
curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources/search" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{"filter":{"operator":"exact","field":"kind","value":"artifact"},"limit":10}' | grep -q "${artifact_id}"

bound_evidence_payload="{\"subject\":\"entity:artifact-bound\",\"predicate\":\"source\",\"object\":{\"type\":\"string\",\"value\":\"verified\"},\"valid_from\":0,\"confidence\":0.99,\"evidence\":{\"artifact_id\":\"${artifact_id}\",\"artifact_uri\":\"urn:e2e:artifact\",\"content_hash\":\"sha256:12345678\",\"locator\":\"line:1\",\"trust\":0.99},\"embedding\":[0.2,0.2,0.8],\"text\":\"version bound artifact evidence\"}"
bound_evidence="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: artifact-bound-evidence-1' -d "${bound_evidence_payload}")"
assert_contains "${bound_evidence}" '"commitSeq":58' 'artifact-bound evidence commit'
bound_evidence_query="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/query" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d "{\"cypher\":\"MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME 58 WHERE e.artifact_id = '${artifact_id}' RETURN e.artifact_id, e.artifact_version, e.artifact_system_from LIMIT 1\",\"valid_time\":1,\"max_rows\":1,\"max_scan_rows\":1000,\"max_join_build_rows\":100}")"
assert_contains "${bound_evidence_query}" "\"e.artifact_id\":\"${artifact_id}\"" 'artifact-bound evidence identity'
assert_contains "${bound_evidence_query}" '"e.artifact_version":1' 'artifact-bound evidence version'
assert_contains "${bound_evidence_query}" '"e.artifact_system_from":4' 'artifact-bound evidence system origin'

# Exercise nonempty memtable after all checkpoint/reopen assertions above.
for active_version in 1 2; do
  expected_active=null
  if [[ "${active_version}" = 2 ]]; then expected_active=1; fi
  active_write="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H "idempotency-key: active-memtable-${active_version}" -d "{\"id\":\"active-memtable\",\"expected_version\":${expected_active},\"payload\":{\"kind\":\"resource\",\"iri\":\"urn:active:${active_version}\",\"scope\":\"e2e\"}}")"
  assert_contains "${active_write}" '"id":"active-memtable"' 'active memtable write ID'
  assert_contains "${active_write}" "\"version\":${active_version}" 'active memtable write version'
done
active_metrics_before="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
active_current="$(curl --fail --silent "http://127.0.0.1:${port}/v1/resources/active-memtable" -H 'authorization: Bearer integration-key')"
assert_contains "${active_current}" 'urn:active:2' 'active memtable current'
active_history="$(curl --fail --silent "http://127.0.0.1:${port}/v1/resources/active-memtable?snapshot_seq=59" -H 'authorization: Bearer integration-key')"
assert_contains "${active_history}" 'urn:active:1' 'active memtable history'
assert_contains "${active_history}" '"system_to":60' 'active memtable closure'
active_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
assert_matches "${active_metrics}" '"storage_memtable_rows":[1-9][0-9]*' 'active memtable rows'
assert_matches "${active_metrics}" '"storage_memtable_retained_bytes":[1-9][0-9]*' 'active memtable retained bytes'
artifact_range_before="$(echo "${active_metrics_before}" | sed -n 's/.*"index_artifact_range_read":\({[^}]*}\).*/\1/p')"
artifact_range_after="$(echo "${active_metrics}" | sed -n 's/.*"index_artifact_range_read":\({[^}]*}\).*/\1/p')"
test -n "${artifact_range_before}"
test "${artifact_range_before}" = "${artifact_range_after}"
artifact_backend_calls="$(echo "${artifact_range_before}" | sed -n 's/.*"backend_calls":\([0-9]*\).*/\1/p')"
artifact_logical_bytes="$(echo "${artifact_range_before}" | sed -n 's/.*"logical_bytes":\([0-9]*\).*/\1/p')"
test -n "${artifact_backend_calls}"
test -n "${artifact_logical_bytes}"
(( artifact_backend_calls > 0 ))
(( artifact_logical_bytes > 0 ))
for metric in storage_source_read_calls storage_source_read_bytes storage_source_backend_calls storage_source_backend_interrupts storage_source_backend_short_progress storage_lazy_metadata_read_calls storage_lazy_payload_read_bytes; do
  before="$(echo "${active_metrics_before}" | sed -n "s/.*\"${metric}\":\([0-9]*\).*/\1/p")"
  after="$(echo "${active_metrics}" | sed -n "s/.*\"${metric}\":\([0-9]*\).*/\1/p")"
  test -n "${before}"
  test "${before}" = "${after}"
done
active_hits_before="$(echo "${active_metrics_before}" | sed -n 's/.*"storage_point_delta_hits_total":\([0-9]*\).*/\1/p')"
active_hits_after="$(echo "${active_metrics}" | sed -n 's/.*"storage_point_delta_hits_total":\([0-9]*\).*/\1/p')"
test -n "${active_hits_before}"
test -n "${active_hits_after}"
(( active_hits_after >= active_hits_before + 3 )) # Current object, historical object, closure.

# Exercise bounded durable Working Memory TTL maintenance after all fixed-sequence assertions.
ttl_clock="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories/search" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -d '{}')"
ttl_now="$(echo "${ttl_clock}" | sed -n 's/.*"effective_at":\(-\{0,1\}[0-9]*\).*/\1/p')"
test -n "${ttl_now}"
ttl_expiry=$((ttl_now + 200))
ttl_created="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: ttl-e2e-create' -d "{\"id\":\"ttl-e2e-memory\",\"kind\":\"working\",\"agent_id\":\"agent-ttl-e2e\",\"content\":{\"temporary\":true},\"text\":\"temporary ttl e2e\",\"expires_at\":${ttl_expiry}}")"
assert_contains "${ttl_created}" '"version":1' 'TTL create'
sleep 0.25
ttl_body="{\"cutoff\":${ttl_expiry},\"max_items\":1,\"deadline_ms\":1000}"
ttl_reaped="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories/maintenance/reap-expired" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: e2e-memory-ttl-batch' -d "${ttl_body}")"
assert_contains "${ttl_reaped}" '"scanned":1' 'TTL scan'
assert_contains "${ttl_reaped}" '"reaped":1' 'TTL tombstone'
assert_contains "${ttl_reaped}" '"concurrent_skips":0' 'TTL concurrency revalidation'
assert_contains "${ttl_reaped}" '"idempotent_replay":false' 'TTL first commit'
assert_matches "${ttl_reaped}" '"batch_id":"memory-expiry-batch:[0-9a-f]{64}"' 'TTL batch identity'
assert_matches "${ttl_reaped}" '"request_digest":"[0-9a-f]{64}"' 'TTL request digest'
assert_matches "${ttl_reaped}" '"candidate_digest":"[0-9a-f]{64}"' 'TTL candidate digest'
ttl_batch_id="$(echo "${ttl_reaped}" | sed -n 's/.*"batch_id":"\([^"]*\)".*/\1/p')"
ttl_commit_seq="$(echo "${ttl_reaped}" | sed -n 's/.*"commit_seq":\([0-9]*\).*/\1/p')"
test -n "${ttl_batch_id}"
test -n "${ttl_commit_seq}"
ttl_replay="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories/maintenance/reap-expired" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: e2e-memory-ttl-batch' -d "${ttl_body}")"
assert_contains "${ttl_replay}" '"idempotent_replay":true' 'TTL immediate replay'
assert_contains "${ttl_replay}" "\"batch_id\":\"${ttl_batch_id}\"" 'TTL replay batch identity'
assert_contains "${ttl_replay}" "\"commit_seq\":${ttl_commit_seq}" 'TTL replay commit sequence'
ttl_conflict_status="$(curl --silent --output /dev/null --write-out '%{http_code}' -X POST "http://127.0.0.1:${port}/v1/memories/maintenance/reap-expired" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: e2e-memory-ttl-batch' -d "{\"cutoff\":${ttl_expiry},\"max_items\":2,\"deadline_ms\":1000}")"
test "${ttl_conflict_status}" = '409'
ttl_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
assert_contains "${ttl_metrics}" '"memory_expiration_entries":0' 'TTL expiry directory'
assert_contains "${ttl_metrics}" '"memory_ttl_reaper_reaped_total":1' 'TTL metrics'

# Exercise one-commit Claim batch rejection after all fixed-sequence assertions.
batch_claim_one="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: batch-e2e-create-1' -d '{"subject":"entity:batch-e2e-1","predicate":"state","object":{"type":"string","value":"online"},"valid_from":0,"confidence":0.99,"evidence":{"artifact_uri":"urn:batch:e2e:1","content_hash":"sha256:batch-e2e-1","locator":"line:1","trust":0.99}}')"
batch_claim_two="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: batch-e2e-create-2' -d '{"subject":"entity:batch-e2e-2","predicate":"state","object":{"type":"string","value":"online"},"valid_from":0,"confidence":0.99,"evidence":{"artifact_uri":"urn:batch:e2e:2","content_hash":"sha256:batch-e2e-2","locator":"line:1","trust":0.99}}')"
batch_claim_id_one="$(echo "${batch_claim_one}" | sed -n 's/.*"claimIds":\["\([^"]*\)"\].*/\1/p')"
batch_claim_id_two="$(echo "${batch_claim_two}" | sed -n 's/.*"claimIds":\["\([^"]*\)"\].*/\1/p')"
batch_claim_seq_one="$(echo "${batch_claim_one}" | sed -n 's/.*"commitSeq":\([0-9]*\).*/\1/p')"
batch_claim_seq_two="$(echo "${batch_claim_two}" | sed -n 's/.*"commitSeq":\([0-9]*\).*/\1/p')"
test -n "${batch_claim_id_one}"
test -n "${batch_claim_id_two}"
test -n "${batch_claim_seq_one}"
test -n "${batch_claim_seq_two}"
batch_transition_body="{\"items\":[{\"claim_id\":\"${batch_claim_id_two}\",\"expected_system_from\":${batch_claim_seq_two}},{\"claim_id\":\"${batch_claim_id_one}\",\"expected_system_from\":${batch_claim_seq_one}}],\"new_status\":\"rejected\",\"actor\":\"e2e-admin\",\"reason\":\"E2E batch lifecycle check\"}"
batch_transition="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/claims/batch-transitions" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: batch-e2e-reject' -d "${batch_transition_body}")"
assert_contains "${batch_transition}" '"resource_id":"claim-batch:' 'Claim batch stable identity'
assert_contains "${batch_transition}" '"idempotent_replay":false' 'Claim batch first commit'
batch_transition_replay="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/knowledge/claims/batch-transitions" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: batch-e2e-reject' -d "${batch_transition_body}")"
assert_contains "${batch_transition_replay}" '"idempotent_replay":true' 'Claim batch idempotent replay'

kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
verify_output="$("${server_binary}" verify --data-dir "${data_dir}")"
assert_contains "${verify_output}" '"valid": true' 'post-TTL verify'
COGNIVIUM_API_KEYS='integration-key=tenant-e2e,system-integration-key=system' \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
  "${server_binary}" serve --data-dir "${data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!
wait_for_ready
if curl --fail --silent "http://127.0.0.1:${port}/v1/memories?agent_id=agent-ttl-e2e" -H 'authorization: Bearer integration-key' | grep -q 'ttl-e2e-memory'; then
  echo 'E2E TTL tombstone became visible after restart' >&2
  exit 1
fi
ttl_restart_replay="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/memories/maintenance/reap-expired" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: e2e-memory-ttl-batch' -d "${ttl_body}")"
assert_contains "${ttl_restart_replay}" '"idempotent_replay":true' 'TTL restart replay'
assert_contains "${ttl_restart_replay}" "\"batch_id\":\"${ttl_batch_id}\"" 'TTL restart batch identity'
assert_contains "${ttl_restart_replay}" "\"commit_seq\":${ttl_commit_seq}" 'TTL restart commit sequence'
batch_current="$(curl --fail --silent "http://127.0.0.1:${port}/v1/knowledge/claims/current?valid_time=0&limit=100" -H 'authorization: Bearer integration-key')"
if echo "${batch_current}" | grep -q "${batch_claim_id_one}\|${batch_claim_id_two}"; then
  echo 'E2E rejected batch Claim became visible after restart' >&2
  exit 1
fi
curl --fail --silent "http://127.0.0.1:${port}/v1/events/outbox?after_seq=60" -H 'authorization: Bearer integration-key' | grep -q '"event_type":"memory.expiry_batch_committed"'
curl --fail --silent "http://127.0.0.1:${port}/v1/audit?after_seq=60" -H 'authorization: Bearer integration-key' | grep -q '"action":"memory.ttl_batch_reap"'
kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
if [[ -n "${export_backup}" ]]; then
  if [[ "${export_backup}" != /* || "${export_backup}" = "/" || -e "${export_backup}" ]]; then
    echo 'COGNIVIUM_E2E_EXPORT_BACKUP must be an absolute nonexistent non-root path' >&2
    exit 1
  fi
  cp -a "${test_root}/backup" "${export_backup}"
  exported_verify_output="$("${server_binary}" verify --data-dir "${export_backup}")"
  assert_contains "${exported_verify_output}" '"valid": true' 'exported backup verify'
fi

# Publish and verify the final long-flow head, then seed a separate generation
# from that snapshot and open only the seed as a replica. This catches lifecycle
# drift where a catalog-bound artifact disappears after restart or maintenance.
replica_source="${test_root}/replica-source"
replica_data_dir="${test_root}/replica-generation"
replica_source_manifest="$("${server_binary}" backup --data-dir "${data_dir}" --output "${replica_source}")"
"${server_binary}" verify-backup --directory "${replica_source}" >/dev/null
replica_seed_manifest="$("${server_binary}" replica-seed --source "${replica_source}" --output "${replica_data_dir}")"
assert_contains "${replica_seed_manifest}" '"format_version": 1' 'replica seed manifest'
test "${replica_seed_manifest}" = "${replica_source_manifest}"
cmp "${replica_source}/BACKUP-MANIFEST.json" "${replica_data_dir}/BACKUP-MANIFEST.json"
COGNIVIUM_API_KEYS='integration-key=tenant-e2e,system-integration-key=system' \
  COGNIVIUM_ACCESS_MODE=read-only-replica \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=1 \
  "${server_binary}" serve --data-dir "${replica_data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!
wait_for_ready
replica_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
assert_contains "${replica_metrics}" '"access_mode":"read-only-replica"' 'replica access mode'
assert_contains "${replica_metrics}" '"writable":false' 'replica writable state'
curl --fail --silent "http://127.0.0.1:${port}/v1/resources/${artifact_id}" \
  -H 'authorization: Bearer integration-key' | grep -q 'urn:e2e:artifact'
replica_wal_before="$(find "${replica_data_dir}/wal" -type f -print | sort | while IFS= read -r replica_wal_file; do sha256sum "${replica_wal_file}"; done)"
replica_write="$(curl --silent --show-error --write-out '\n%{http_code}' -X POST "http://127.0.0.1:${port}/v1/knowledge/external-observations" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: replica-must-not-commit' -d "${payload}")"
test "${replica_write##*$'\n'}" = "409"
assert_contains "${replica_write}" '"code":"READ_ONLY_REPLICA"' 'replica write fence'
assert_contains "${replica_write}" '"retryable":false' 'replica non-retryable fence'
replica_wal_after="$(find "${replica_data_dir}/wal" -type f -print | sort | while IFS= read -r replica_wal_file; do sha256sum "${replica_wal_file}"; done)"
test "${replica_wal_after}" = "${replica_wal_before}"
kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
replica_verify="$("${server_binary}" verify --data-dir "${replica_data_dir}")"
assert_contains "${replica_verify}" '"valid": true' 'replica fenced generation verify'

source ./scripts/test-admission-e2e.sh
source ./scripts/test-source-pressure-e2e.sh

echo 'E2E PASS: auth, canonical semantic transaction, Shape gate, Ontology inference, Projection shadow build/materialization, parameterized time-travel query/explain, typed predicates, provider-neutral exact/string-range/numeric-range/prefix/temporal/intersection and relationship endpoint access, constant-result-memory streaming query pagination, version-bound Artifact evidence, typed resource/evidence relationship join/count and bounded RELATED paths, knowledge, atomic Claim batch transitions, resources, bounded durable Memory TTL reaping, provenance, receipts, CDC cursor, scalar/eager and paged BM25/paged exact vector/CSR-CSC graph generation activation, persistent delta catch-up, exact degradation and self-healing rebuild, lease-aware reclamation, artifact backup, restart recovery, verified replica snapshot seed, read-only fencing and pre-WAL admission/backpressure/cancellation/idempotent retry'
