#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/product-artifacts.sh
require_gate_tools curl kill mkdir mktemp python3 rm sed seq sleep

cognivium_product_pair_mode >/dev/null
server_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
mcp_binary="$(cognivium_product_executable \
  COGNIVIUM_MCP_BIN COGNIVIUM_MCP_BIN_SHA256 production cognivium-mcp cognivium-mcp)"
if [[ ! -x "${server_binary}" || ! -x "${mcp_binary}" ]]; then
  echo 'MCP E2E prerequisite missing: build cogniviumd and cognivium-mcp with the production profile' >&2
  exit 127
fi

mkdir -p target/mcp-e2e
test_root="$(mktemp -d target/mcp-e2e/run.XXXXXX)"
port="${COGNIVIUM_MCP_E2E_PORT:-18088}"
base_url="http://127.0.0.1:${port}"
token=mcp-e2e-token
server_log="${test_root}/server.log"
mcp_log="${test_root}/mcp.log"
server_pid=""
memory_tools=cognivium_memory_search,cognivium_memory_upsert,cognivium_memory_feedback_search,cognivium_memory_feedback_record,cognivium_memory_feedback_record_reviewed,cognivium_memory_consolidate

cleanup() {
  local status="$1"
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  if (( status != 0 )); then
    echo 'MCP E2E server log:' >&2
    sed -n '1,260p' "${server_log}" >&2 || true
    echo 'MCP E2E adapter log:' >&2
    sed -n '1,260p' "${mcp_log}" >&2 || true
  fi
  rm -rf "${test_root}"
}
trap 'cleanup $?' EXIT

start_server() {
  COGNIVIUM_API_KEYS="${token}=tenant-mcp-e2e|subject=mcp-e2e-caller|roles=owner" \
    COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
    "${server_binary}" serve --data-dir "${test_root}/data" --listen "127.0.0.1:${port}" \
    >>"${server_log}" 2>&1 &
  server_pid=$!
  for _ in $(seq 1 100); do
    if curl --fail --silent "${base_url}/health/ready" >/dev/null; then
      return
    fi
    if ! kill -0 "${server_pid}" 2>/dev/null; then
      echo 'MCP E2E service exited before readiness' >&2
      exit 1
    fi
    sleep 0.05
  done
  curl --fail --silent "${base_url}/health/ready" >/dev/null
}

stop_server() {
  kill -TERM "${server_pid}"
  wait "${server_pid}"
  server_pid=""
}

run_mcp() {
  local request_file="$1"
  local response_file="$2"
  local tools="${3:-}"
  local args=(--base-url "${base_url}" --allow-insecure-loopback)
  if [[ -n "${tools}" ]]; then
    args+=(--tools "${tools}")
  fi
  COGNIVIUM_API_TOKEN="${token}" "${mcp_binary}" "${args[@]}" \
    <"${request_file}" >"${response_file}" 2>>"${mcp_log}"
}

default_requests="${test_root}/default-requests.jsonl"
default_responses="${test_root}/default-responses.jsonl"
source_requests="${test_root}/source-requests.jsonl"
source_responses="${test_root}/source-responses.jsonl"
feedback_requests="${test_root}/feedback-requests.jsonl"
feedback_responses="${test_root}/feedback-responses.jsonl"
consolidation_requests="${test_root}/consolidation-requests.jsonl"
consolidation_responses="${test_root}/consolidation-responses.jsonl"
retry_requests="${test_root}/retry-requests.jsonl"
retry_responses="${test_root}/retry-responses.jsonl"
restart_requests="${test_root}/restart-requests.jsonl"
restart_responses="${test_root}/restart-responses.jsonl"
audit_requests="${test_root}/audit-requests.jsonl"
audit_responses="${test_root}/audit-responses.jsonl"

python3 - \
  "${default_requests}" "${source_requests}" "${feedback_requests}" \
  "${consolidation_requests}" "${retry_requests}" "${restart_requests}" \
  "${audit_requests}" <<'PY'
import json
import pathlib
import sys

meta = {
    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
    "io.modelcontextprotocol/clientCapabilities": {},
    "io.modelcontextprotocol/clientInfo": {"name": "cognivium-e2e", "version": "1.0.0"},
}


def call(request_id, name, arguments):
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "tools/call",
        "params": {"_meta": meta, "name": name, "arguments": arguments},
    }


def write(path, requests):
    with pathlib.Path(path).open("w", encoding="utf-8", newline="\n") as output:
        for request in requests:
            output.write(json.dumps(request, separators=(",", ":")) + "\n")


target_a = {"target_type": "memory", "memory_id": "mcp-e2e-memory-a", "version": 1}
target_b = {"target_type": "memory", "memory_id": "mcp-e2e-memory-b", "version": 1}
consolidation = {
    "id": "mcp-e2e-lesson",
    "mode": "derive_lesson",
    "source_memories": [
        {"memory_id": "mcp-e2e-memory-a", "version": 1},
        {"memory_id": "mcp-e2e-memory-b", "version": 1},
    ],
    "agent_id": "mcp-e2e-agent",
    "content": {"lesson": "independent MCP feedback confirms the durable workflow"},
    "text": "mcp durable lesson",
    "deadline_ms": 5000,
}

write(
    sys.argv[1],
    [
        {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {"_meta": meta}},
        {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {"_meta": meta}},
        call(
            3,
            "cognivium_query",
            {"request": {"cypher": "EXPLAIN MATCH (c:Claim) RETURN c.id LIMIT 1", "valid_time": 1}},
        ),
        call(
            4,
            "cognivium_semantic_export",
            {
                "document_id": "mcp-e2e-semantic-document",
                "format": "n_quads",
                "maximum_bytes": 1048576,
                "deadline_ms": 1000,
            },
        ),
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "resources/read",
            "params": {"_meta": meta, "uri": "cognivium://server/health"},
        },
        {
            "jsonrpc": "2.0",
            "id": 6,
            "method": "resources/read",
            "params": {"_meta": meta, "uri": "cognivium://server/tool-schemas"},
        },
        call(7, "cognivium_query_audit_history", {"expected_tenant": "tenant-mcp-e2e"}),
    ],
)
write(
    sys.argv[2],
    [
        call(
            101,
            "cognivium_memory_upsert",
            {
                "idempotency_key": "mcp-e2e-memory-a",
                "request": {
                    "id": "mcp-e2e-memory-a",
                    "kind": "episodic",
                    "agent_id": "mcp-e2e-agent",
                    "content": {"result": "primary"},
                    "text": "mcp primary outcome",
                    "source_digest": "sha256:mcp-e2e-memory-a",
                },
            },
        ),
        call(
            102,
            "cognivium_memory_upsert",
            {
                "idempotency_key": "mcp-e2e-memory-b",
                "request": {
                    "id": "mcp-e2e-memory-b",
                    "kind": "episodic",
                    "agent_id": "mcp-e2e-agent",
                    "content": {"result": "independent"},
                    "text": "mcp independent outcome",
                    "source_digest": "sha256:mcp-e2e-memory-b",
                },
            },
        ),
    ],
)
write(
    sys.argv[3],
    [
        call(
            201,
            "cognivium_memory_feedback_record",
            {
                "idempotency_key": "mcp-e2e-feedback-ordinary",
                "request": {
                    "target": target_a,
                    "actor_kind": "user",
                    "signal": "helpful",
                    "reason": "MCP caller confirmed the primary outcome",
                },
            },
        ),
        call(
            202,
            "cognivium_memory_feedback_record_reviewed",
            {
                "idempotency_key": "mcp-e2e-feedback-reviewed",
                "request": {
                    "target": target_b,
                    "actor_kind": "reviewer",
                    "signal": "correct",
                    "reason": "MCP reviewer independently confirmed the outcome",
                },
            },
        ),
    ],
)
write(
    sys.argv[4],
    [
        call(
            301,
            "cognivium_memory_feedback_search",
            {"request": {"target": target_a, "limit": 10, "deadline_ms": 1000}},
        ),
        call(
            302,
            "cognivium_memory_feedback_search",
            {"request": {"target": target_b, "limit": 10, "deadline_ms": 1000}},
        ),
        call(
            303,
            "cognivium_memory_consolidate",
            {"idempotency_key": "mcp-e2e-consolidation", "request": consolidation},
        ),
    ],
)
write(
    sys.argv[5],
    [
        call(
            401,
            "cognivium_memory_consolidate",
            {"idempotency_key": "mcp-e2e-consolidation", "request": consolidation},
        )
    ],
)
write(
    sys.argv[6],
    [
        call(
            501,
            "cognivium_memory_feedback_search",
            {"request": {"target": target_a, "limit": 10, "deadline_ms": 1000}},
        ),
        call(
            502,
            "cognivium_memory_feedback_search",
            {"request": {"target": target_b, "limit": 10, "deadline_ms": 1000}},
        ),
        call(
            503,
            "cognivium_memory_search",
            {"request": {"agent_id": "mcp-e2e-agent", "text": "durable lesson"}},
        ),
    ],
)
write(sys.argv[7], [call(601, "cognivium_query_audit_history", {"expected_tenant": "tenant-mcp-e2e"})])
PY

start_server
run_mcp "${audit_requests}" "${audit_responses}" "cognivium_query_audit_history"

context_response="$(curl --fail --silent --show-error \
  --request POST "${base_url}/v1/schema/contexts" \
  --header "authorization: Bearer ${token}" \
  --header 'content-type: application/json' \
  --header 'idempotency-key: mcp-e2e-context' \
  --data '{"context_id":"urn:cognivium:context:mcp-e2e:v1","document":{"@context":{"label":"urn:mcp-e2e:label"}},"actor":"mcp-e2e"}')"
context_hash="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["resource_id"])' <<<"${context_response}")"
curl --fail --silent --show-error \
  --request POST "${base_url}/v1/semantic/documents" \
  --header "authorization: Bearer ${token}" \
  --header 'content-type: application/json' \
  --header 'idempotency-key: mcp-e2e-semantic-document' \
  --data "{\"id\":\"mcp-e2e-semantic-document\",\"context_hash\":\"${context_hash}\",\"document\":{\"@id\":\"urn:mcp-e2e:subject\",\"label\":\"healthy\"},\"deadline_ms\":1000}" \
  >/dev/null

run_mcp "${default_requests}" "${default_responses}"
run_mcp "${source_requests}" "${source_responses}" "${memory_tools}"
run_mcp "${feedback_requests}" "${feedback_responses}" "${memory_tools}"
run_mcp "${consolidation_requests}" "${consolidation_responses}" "${memory_tools}"
run_mcp "${retry_requests}" "${retry_responses}" "${memory_tools}"

stop_server
"${server_binary}" verify --data-dir "${test_root}/data" >/dev/null
start_server
run_mcp "${restart_requests}" "${restart_responses}" "${memory_tools}"
stop_server
"${server_binary}" verify --data-dir "${test_root}/data" >/dev/null

python3 - \
  "${default_responses}" "${source_responses}" "${feedback_responses}" \
  "${consolidation_responses}" "${retry_responses}" "${restart_responses}" \
  "${audit_responses}" "${mcp_log}" <<'PY'
import json
import pathlib
import sys


def responses(path, expected_ids):
    lines = pathlib.Path(path).read_text(encoding="utf-8").splitlines()
    assert len(lines) == len(expected_ids), (path, lines)
    by_id = {response["id"]: response for response in map(json.loads, lines)}
    assert sorted(by_id) == expected_ids, (path, by_id)
    return by_id


def content(response):
    result = response["result"]
    assert result["isError"] is False, response
    return result["structuredContent"]


default = responses(sys.argv[1], [1, 2, 3, 4, 5, 6, 7])
assert default[1]["result"]["supportedVersions"] == ["2026-07-28"]
names = [tool["name"] for tool in default[2]["result"]["tools"]]
assert names == [
    "cognivium_query",
    "cognivium_graph_rag",
    "cognivium_memory_search",
    "cognivium_memory_feedback_search",
    "cognivium_semantic_export",
]
assert content(default[3])["mode"] == "explain"
export = content(default[4])
assert export["media_type"] == "application/n-quads"
assert "urn:mcp-e2e:label" in export["content"]
assert export["content_digest"].startswith("blake3:")
health = json.loads(default[5]["result"]["contents"][0]["text"])
assert health["status"] == "ready"
schemas = json.loads(default[6]["result"]["contents"][0]["text"])
assert [tool["name"] for tool in schemas] == names
assert default[7]["error"]["code"] == -32602

audit_page = content(responses(sys.argv[7], [601])[601])
assert isinstance(audit_page["through_seq"], str)
assert audit_page["entries"] == []
assert audit_page["next_after_seq"] is None

sources = responses(sys.argv[2], [101, 102])
assert content(sources[101])["id"] == "mcp-e2e-memory-a"
assert content(sources[102])["id"] == "mcp-e2e-memory-b"

feedback = responses(sys.argv[3], [201, 202])
ordinary_id = content(feedback[201])["id"]
reviewed_id = content(feedback[202])["id"]
assert ordinary_id != reviewed_id

consolidation = responses(sys.argv[4], [301, 302, 303])
ordinary = content(consolidation[301])["records"]
reviewed = content(consolidation[302])["records"]
assert [record["id"] for record in ordinary] == [ordinary_id]
assert ordinary[0]["actor_subject"] == "mcp-e2e-caller"
assert ordinary[0]["authority"] == "authenticated"
assert [record["id"] for record in reviewed] == [reviewed_id]
assert reviewed[0]["actor_subject"] == "mcp-e2e-caller"
assert reviewed[0]["authority"] == "reviewed"
committed = content(consolidation[303])
assert committed["id"]
assert committed["idempotent_replay"] is False

retry = content(responses(sys.argv[5], [401])[401])
assert retry["id"] == committed["id"]
assert retry["version"] == committed["version"]
assert retry["commit_seq"] == committed["commit_seq"]
assert retry["idempotent_replay"] is True

restart = responses(sys.argv[6], [501, 502, 503])
assert [record["id"] for record in content(restart[501])["records"]] == [ordinary_id]
assert [record["id"] for record in content(restart[502])["records"]] == [reviewed_id]
derived = content(restart[503])["records"]
assert [record["id"] for record in derived] == ["mcp-e2e-lesson"]
assert derived[0]["kind"] == "reflective"
assert derived[0]["derivation"]["consolidation_id"] == committed["id"]

log = pathlib.Path(sys.argv[8]).read_text(encoding="utf-8")
assert "mcp_tool_call" in log
assert "mcp-e2e-token" not in log
PY

echo 'MCP SERVER E2E PASS: default reads, opt-in Query audit and Memory feedback/consolidation survive daemon restart'
