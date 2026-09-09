# Sourced by test-e2e.sh after its primary server has stopped. Reuses its
# persistent test_root, readiness/assertion helpers and process cleanup trap.
data_dir="${test_root}/admission"
log_file="${test_root}/admission.log"
COGNIVIUM_API_KEYS='integration-key=tenant-e2e' \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 COGNIVIUM_MEMTABLE_RETAINED_BYTES=128 \
  target/production/cogniviumd serve --data-dir "${data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!
wait_for_ready
admission_payload='{"id":"pre-wal","payload":{"kind":"resource","iri":"urn:pre-wal","scope":"e2e"}}'
for _ in 1 2 3; do
  admission_response="$(curl --silent --show-error --write-out '\n%{http_code}' -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: pre-wal-key' -d "${admission_payload}")"
  test "${admission_response##*$'\n'}" = 503
  assert_contains "${admission_response}" '"code":"STORAGE_BACKPRESSURE"' 'pre-WAL backpressure code'
  assert_contains "${admission_response}" '"retryable":true' 'pre-WAL retryability'
done
curl --fail --silent "http://127.0.0.1:${port}/health/ready" >/dev/null
admission_metrics="$(curl --fail --silent "http://127.0.0.1:${port}/metrics" -H 'authorization: Bearer integration-key')"
assert_contains "${admission_metrics}" '"commit_seq":0' 'pre-WAL head unchanged'
assert_contains "${admission_metrics}" '"storage_memtable_retained_bytes":0' 'pre-WAL reservation cancellation'
assert_contains "${admission_metrics}" '"storage_prepared_write_pending":false' 'pre-WAL permit cancellation'
kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
admission_verify="$(target/production/cogniviumd verify --data-dir "${data_dir}")"
assert_contains "${admission_verify}" '"commit_seq": 0' 'pre-WAL offline verification'

COGNIVIUM_API_KEYS='integration-key=tenant-e2e' \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 COGNIVIUM_MEMTABLE_RETAINED_BYTES=1048576 \
  target/production/cogniviumd serve --data-dir "${data_dir}" --listen "127.0.0.1:${port}" >"${log_file}" 2>&1 &
server_pid=$!
wait_for_ready
admission_write="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: pre-wal-key' -d "${admission_payload}")"
assert_contains "${admission_write}" '"commit_seq":1' 'same key first successful commit'
assert_contains "${admission_write}" '"idempotent_replay":false' 'capacity rejection did not consume key'
admission_retry="$(curl --fail --silent -X POST "http://127.0.0.1:${port}/v1/resources" -H 'content-type: application/json' -H 'authorization: Bearer integration-key' -H 'idempotency-key: pre-wal-key' -d "${admission_payload}")"
assert_contains "${admission_retry}" '"idempotent_replay":true' 'successful commit remains idempotent'
admission_value="$(curl --fail --silent "http://127.0.0.1:${port}/v1/resources/pre-wal" -H 'authorization: Bearer integration-key')"
assert_contains "${admission_value}" 'urn:pre-wal' 'reserved publication authority read'
kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
admission_verify="$(target/production/cogniviumd verify --data-dir "${data_dir}")"
assert_contains "${admission_verify}" '"commit_seq": 1' 'successful admission durable verification'
