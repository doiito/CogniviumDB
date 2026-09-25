#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools curl kill mkdir mktemp python3 rm sed seq sleep

server_binary=target/production/cogniviumd
mcp_binary=target/production/cognivium-mcp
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
requests="${test_root}/requests.jsonl"
responses="${test_root}/responses.jsonl"
server_pid=""

cleanup() {
  local status="$1"
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  if (( status != 0 )); then
    echo 'MCP E2E server log:' >&2
    sed -n '1,200p' "${server_log}" >&2 || true
    echo 'MCP E2E adapter log:' >&2
    sed -n '1,200p' "${mcp_log}" >&2 || true
  fi
  rm -rf "${test_root}"
}
trap 'cleanup $?' EXIT

COGNIVIUM_API_KEYS="${token}=tenant-mcp-e2e" \
  COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS=0 \
  "${server_binary}" serve --data-dir "${test_root}/data" --listen "127.0.0.1:${port}" \
  >"${server_log}" 2>&1 &
server_pid=$!
for _ in $(seq 1 100); do
  if curl --fail --silent "${base_url}/health/ready" >/dev/null; then
    break
  fi
  if ! kill -0 "${server_pid}" 2>/dev/null; then
    echo 'MCP E2E service exited before readiness' >&2
    exit 1
  fi
  sleep 0.05
done
curl --fail --silent "${base_url}/health/ready" >/dev/null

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

python3 - "${requests}" <<'PY'
import json
import sys

meta = {
    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
    "io.modelcontextprotocol/clientCapabilities": {},
    "io.modelcontextprotocol/clientInfo": {"name": "cognivium-e2e", "version": "1.0.0"},
}
requests = [
    {"jsonrpc": "2.0", "id": 1, "method": "server/discover", "params": {"_meta": meta}},
    {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {"_meta": meta}},
    {
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {
            "_meta": meta,
            "name": "cognivium_query",
            "arguments": {
                "request": {
                    "cypher": "EXPLAIN MATCH (c:Claim) RETURN c.id LIMIT 1",
                    "valid_time": 1,
                }
            },
        },
    },
    {
        "jsonrpc": "2.0",
        "id": 4,
        "method": "tools/call",
        "params": {
            "_meta": meta,
            "name": "cognivium_semantic_export",
            "arguments": {
                "document_id": "mcp-e2e-semantic-document",
                "format": "n_quads",
                "maximum_bytes": 1048576,
                "deadline_ms": 1000,
            },
        },
    },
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
]
with open(sys.argv[1], "w", encoding="utf-8", newline="\n") as output:
    for request in requests:
        output.write(json.dumps(request, separators=(",", ":")) + "\n")
PY

COGNIVIUM_API_TOKEN="${token}" "${mcp_binary}" \
  --base-url "${base_url}" \
  --allow-insecure-loopback \
  <"${requests}" >"${responses}" 2>"${mcp_log}"

python3 - "${responses}" "${mcp_log}" <<'PY'
import json
import pathlib
import sys

lines = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").splitlines()
assert len(lines) == 6, lines
responses = [json.loads(line) for line in lines]
by_id = {response["id"]: response for response in responses}
assert sorted(by_id) == [1, 2, 3, 4, 5, 6]
assert by_id[1]["result"]["supportedVersions"] == ["2026-07-28"]
names = [tool["name"] for tool in by_id[2]["result"]["tools"]]
assert names == [
    "cognivium_query",
    "cognivium_graph_rag",
    "cognivium_memory_search",
    "cognivium_semantic_export",
]
result = by_id[3]["result"]
assert result["isError"] is False, result
assert result["structuredContent"]["mode"] == "explain", result
export = by_id[4]["result"]
assert export["isError"] is False, export
structured = export["structuredContent"]
assert structured["media_type"] == "application/n-quads", structured
assert "urn:mcp-e2e:label" in structured["content"], structured
assert structured["content_digest"].startswith("blake3:"), structured
health = json.loads(by_id[5]["result"]["contents"][0]["text"])
assert health["status"] == "ready", health
schemas = json.loads(by_id[6]["result"]["contents"][0]["text"])
assert [tool["name"] for tool in schemas] == names
log = pathlib.Path(sys.argv[2]).read_text(encoding="utf-8")
assert "mcp_tool_call" in log
assert "mcp-e2e-token" not in log
PY

kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
"${server_binary}" verify --data-dir "${test_root}/data" >/dev/null
echo 'MCP SERVER E2E PASS: official protocol framing reaches the production daemon with clean stdout'
