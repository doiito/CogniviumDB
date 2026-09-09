# Sourced by test-e2e.sh. Uses real HTTP, WAL files and offline checkpoint.
data_dir="${test_root}/source-pressure"
log_file="${test_root}/source-pressure.log"
range_compaction_bytes=1
start_source_pressure_server() {
  COGNIVIUM_API_KEYS='integration-key=tenant-e2e' \
    COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 COGNIVIUM_RANGE_SOURCE_SOFT_LIMIT=1 \
    COGNIVIUM_RANGE_SOURCE_HARD_LIMIT=2 COGNIVIUM_FREEZE_ROWS=1 \
    COGNIVIUM_MAX_BATCH_ROWS=16 COGNIVIUM_MEMTABLE_HARD_ROWS=32 COGNIVIUM_MAX_COMPACTION_BYTES="${range_compaction_bytes}" \
    target/production/cogniviumd serve --data-dir "${data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
  server_pid=$!
  wait_for_ready
}
source_wal_state() {
  rg --files --hidden --no-ignore "${data_dir}/wal" | sort | while IFS= read -r range_wal_file; do
    sha256sum "${range_wal_file}"
  done
}

start_source_pressure_server
range_rejected=0
for range_seq in $(seq 1 64); do
  range_previous=$((range_seq - 1))
  range_expected=${range_previous}
  if (( range_previous == 0 )); then range_expected=null; fi
  range_payload="{\"id\":\"source-pressure\",\"expected_version\":${range_expected},\"payload\":{\"kind\":\"resource\",\"iri\":\"urn:range:${range_seq}\",\"scope\":\"e2e\"}}"
  range_wal_before="$(source_wal_state)"
  range_response="$(curl --silent --show-error --write-out '\n%{http_code}' -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H "idempotency-key: range-${range_seq}" -d "${range_payload}")"
  case "${range_response##*$'\n'}" in
    200|201) assert_contains "${range_response}" "\"commit_seq\":${range_seq}" 'source-pressure commit' ;;
    503)
      range_rejected=1
      assert_contains "${range_response}" '"code":"STORAGE_BACKPRESSURE"' 'source-pressure code'
      assert_contains "${range_response}" '"retryable":true' 'source-pressure retryability'
      test "$(source_wal_state)" = "${range_wal_before}"
      break ;;
    *) echo "unexpected source-pressure response: ${range_response}" >&2; exit 1 ;;
  esac
done
test "${range_rejected}" = 1
(( range_seq > 2 ))
range_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
range_bounds="$(sed -n 's/.*"storage_range_sources":\({[^}]*}\).*/\1/p' <<<"${range_metrics}")"
assert_contains "${range_metrics}" "\"commit_seq\":${range_previous}" 'source-pressure unchanged head'
assert_contains "${range_metrics}" '"storage_prepared_write_pending":false' 'source-pressure cancelled permit'
assert_contains "${range_bounds}" '"peak":2' 'source-pressure peak'
assert_contains "${range_bounds}" '"hard_limit":2' 'source-pressure configured hard bound'
[[ "${range_bounds}" =~ \"freeze_rejections\":[1-9][0-9]* ]]
curl --fail --silent "http://127.0.0.1:${port}/health/ready" >/dev/null
kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
range_verify="$(target/production/cogniviumd verify --data-dir "${data_dir}" --range-source-soft-limit 1 --range-source-hard-limit 2)"
assert_contains "${range_verify}" "\"commit_seq\": ${range_previous}" 'source-pressure durable head'
range_checkpoint="$(target/production/cogniviumd checkpoint --data-dir "${data_dir}" --range-source-soft-limit 1 --range-source-hard-limit 2)"
assert_contains "${range_checkpoint}" "\"commit_seq\": ${range_previous}" 'source-pressure checkpoint'
start_source_pressure_server
range_retry="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H "idempotency-key: range-${range_seq}" -d "${range_payload}")"
assert_contains "${range_retry}" "\"commit_seq\":${range_seq}" 'source-pressure same-key retry'
assert_contains "${range_retry}" '"idempotent_replay":false' 'source-pressure key was not consumed'
range_replay="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H "idempotency-key: range-${range_seq}" -d "${range_payload}")"
assert_contains "${range_replay}" '"idempotent_replay":true' 'source-pressure successful replay'
kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""

# Re-enable bounded merging; exercise its files through backup and history reads.
range_compaction_bytes=4294967296
start_source_pressure_server
range_end=$((range_seq + 6))
for ((range_next=range_seq+1; range_next<=range_end; range_next++)); do
  range_previous=$((range_next - 1))
  range_payload="{\"id\":\"source-pressure\",\"expected_version\":${range_previous},\"payload\":{\"kind\":\"resource\",\"iri\":\"urn:range:${range_next}\",\"scope\":\"e2e\"}}"
  range_merged="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H "idempotency-key: range-${range_next}" -d "${range_payload}")"
  assert_contains "${range_merged}" "\"commit_seq\":${range_next}" 'coalesced source commit'
done
range_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
range_bounds="$(sed -n 's/.*"storage_range_sources":\({[^}]*}\).*/\1/p' <<<"${range_metrics}")"
assert_contains "${range_bounds}" '"peak":1' 'coalesced source target'
[[ "${range_bounds}" =~ \"coalesces\":[1-9][0-9]* ]]
[[ "${range_bounds}" =~ \"coalesce_input_bytes\":[1-9][0-9]* ]]
[[ "${range_bounds}" =~ \"coalesce_output_bytes\":[1-9][0-9]* ]]
kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
target/production/cogniviumd backup --data-dir "${data_dir}" --output "${test_root}/source-merged-backup" --range-source-soft-limit 1 --range-source-hard-limit 2 >/dev/null
data_dir="${test_root}/source-merged-backup"
range_verify="$(target/production/cogniviumd verify --data-dir "${data_dir}" --range-source-soft-limit 1 --range-source-hard-limit 2)"
assert_contains "${range_verify}" "\"commit_seq\": ${range_end}" 'coalesced source backup head'
start_source_pressure_server
for range_history in 1 "${range_seq}" "${range_end}"; do
  range_restored="$(curl --fail --silent "http://127.0.0.1:${port}/v1/resources/source-pressure?snapshot_seq=${range_history}" -H 'authorization: Bearer integration-key')"
  assert_contains "${range_restored}" "\"iri\":\"urn:range:${range_history}\"" 'coalesced backup history'
done
kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
echo 'SOURCE PRESSURE E2E PASS: bounded sources, unchanged WAL/head on rejection, same-key recovery, coalescing and backup history'
