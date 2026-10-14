#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/product-artifacts.sh
require_gate_tools cargo chmod curl go java kill mkdir mktemp node openssl python3 realpath rg rm sed seq sleep
configure_native_gcc_14_2

cognivium_product_pair_mode >/dev/null
server_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
mcp_binary="$(cognivium_product_executable \
  COGNIVIUM_MCP_BIN COGNIVIUM_MCP_BIN_SHA256 production cognivium-mcp cognivium-mcp)"
java_classes="${COGNIVIUM_JAVA_CLASSES:-target/client-sdk/java}"
if [[ ! -x "${server_binary}" || ! -x "${mcp_binary}" ]]; then
  echo 'client mTLS E2E prerequisite missing: production daemon and MCP binaries are required' >&2
  exit 127
fi
if [[ ! -d "${java_classes}" || ! -f sdk/typescript/dist-tests/tests/live-service.test.js ]]; then
  echo 'client mTLS E2E prerequisite missing: run client SDK gates first' >&2
  exit 127
fi

mkdir -p target/client-mtls-e2e
test_root="$(realpath "$(mktemp -d target/client-mtls-e2e/run.XXXXXX)")"
port="${COGNIVIUM_CLIENT_MTLS_E2E_PORT:-18089}"
base_url="https://localhost:${port}"
token=client-mtls-e2e-token
server_log="${test_root}/server.log"
mcp_log="${test_root}/mcp.log"
server_pid=""

cleanup() {
  local status="$1"
  if [[ -n "${server_pid}" ]]; then
    kill -TERM "${server_pid}" 2>/dev/null || true
    wait "${server_pid}" 2>/dev/null || true
  fi
  if (( status != 0 )); then
    echo 'client mTLS E2E server log:' >&2
    sed -n '1,260p' "${server_log}" >&2 || true
    echo 'client mTLS E2E MCP log:' >&2
    sed -n '1,180p' "${mcp_log}" >&2 || true
  fi
  rm -rf "${test_root}"
}
trap 'cleanup $?' EXIT

python3 - "${test_root}" "${port}" <<'PY'
import json
import os
import pathlib
import sys

root = pathlib.Path(sys.argv[1]).resolve()
port = int(sys.argv[2])
(root / "server.ext").write_text(
    "basicConstraints=critical,CA:FALSE\n"
    "keyUsage=critical,digitalSignature,keyEncipherment\n"
    "extendedKeyUsage=serverAuth\n"
    "subjectAltName=DNS:localhost\n",
    encoding="ascii",
)
(root / "client.ext").write_text(
    "basicConstraints=critical,CA:FALSE\n"
    "keyUsage=critical,digitalSignature\n"
    "extendedKeyUsage=clientAuth\n"
    "subjectAltName=URI:spiffe://example.org/agents/sdk\n",
    encoding="ascii",
)
configuration = {
    "format": "cognivium.transport-tls.v1",
    "generation": 1,
    "mode": "mutual-spiffe",
    "certificateChainFile": str(root / "server.pem"),
    "privateKeyFile": str(root / "server.key"),
    "clientCaFile": str(root / "ca.pem"),
    "trustDomains": ["example.org"],
    "bindings": [{
        "identity": "spiffe://example.org/agents/sdk",
        "tenants": ["tenant-client-mtls"],
        "subjects": ["client-mtls-sdk"],
    }],
    "handshake": {"timeoutMillis": 1000, "maximumConcurrent": 32, "acceptedQueue": 32},
}
(root / "transport-tls.json").write_text(
    json.dumps(configuration, separators=(",", ":")), encoding="utf-8"
)
(root / "api-keys.txt").write_text(
    "client-mtls-e2e-token=tenant-client-mtls|subject=client-mtls-sdk|roles=owner\n",
    encoding="ascii",
)
request = {
    "jsonrpc": "2.0",
    "id": 1,
    "method": "tools/call",
    "params": {
        "_meta": {
            "io.modelcontextprotocol/protocolVersion": "2026-07-28",
            "io.modelcontextprotocol/clientCapabilities": {},
            "io.modelcontextprotocol/clientInfo": {"name": "mtls-e2e", "version": "1"},
        },
        "name": "cognivium_query",
        "arguments": {"request": {"cypher": "RETURN 1"}},
    },
}
(root / "mcp-request.jsonl").write_text(
    json.dumps(request, separators=(",", ":")) + "\n", encoding="utf-8"
)
for name in ("server.ext", "client.ext", "transport-tls.json", "api-keys.txt", "mcp-request.jsonl"):
    os.chmod(root / name, 0o600)
PY

openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "${test_root}/ca.key" \
  >"${test_root}/ca-key.stdout" 2>"${test_root}/ca-key.stderr"
openssl req -x509 -new -key "${test_root}/ca.key" -sha256 -days 2 \
  -subj '/CN=CogniviumDB client mTLS E2E root' -out "${test_root}/ca.pem" \
  >"${test_root}/ca.stdout" 2>"${test_root}/ca.stderr"
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "${test_root}/server.key" \
  >"${test_root}/server-key.stdout" 2>"${test_root}/server-key.stderr"
openssl req -new -key "${test_root}/server.key" -subj '/CN=localhost' \
  -out "${test_root}/server.csr" >"${test_root}/server-csr.stdout" 2>"${test_root}/server-csr.stderr"
openssl x509 -req -in "${test_root}/server.csr" -CA "${test_root}/ca.pem" \
  -CAkey "${test_root}/ca.key" -CAcreateserial -days 2 -sha256 \
  -extfile "${test_root}/server.ext" -out "${test_root}/server.pem" \
  >"${test_root}/server-cert.stdout" 2>"${test_root}/server-cert.stderr"
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "${test_root}/client.key" \
  >"${test_root}/client-key.stdout" 2>"${test_root}/client-key.stderr"
openssl req -new -key "${test_root}/client.key" -subj '/CN=client-mtls-sdk' \
  -out "${test_root}/client.csr" >"${test_root}/client-csr.stdout" 2>"${test_root}/client-csr.stderr"
openssl x509 -req -in "${test_root}/client.csr" -CA "${test_root}/ca.pem" \
  -CAkey "${test_root}/ca.key" -CAcreateserial -days 2 -sha256 \
  -extfile "${test_root}/client.ext" -out "${test_root}/client.pem" \
  >"${test_root}/client-cert.stdout" 2>"${test_root}/client-cert.stderr"
chmod 0600 "${test_root}"/*

"${server_binary}" serve --data-dir "${test_root}/data" --listen "127.0.0.1:${port}" \
  --api-keys-file "${test_root}/api-keys.txt" --authorization-reload-interval-ms 250 \
  --tls-config-file "${test_root}/transport-tls.json" --tls-reload-interval-ms 250 \
  --index-maintenance-interval-ms 0 >"${server_log}" 2>&1 &
server_pid=$!
ready=false
for _ in $(seq 1 600); do
  if curl --fail --silent --tlsv1.3 --noproxy '*' --cacert "${test_root}/ca.pem" \
    --cert "${test_root}/client.pem" --key "${test_root}/client.key" \
    "${base_url}/health/ready" >/dev/null; then
    ready=true
    break
  fi
  if ! kill -0 "${server_pid}" 2>/dev/null; then
    echo 'client mTLS E2E daemon exited before readiness' >&2
    exit 1
  fi
  sleep 0.05
done
if [[ "${ready}" != true ]]; then
  echo 'client mTLS E2E readiness deadline exceeded' >&2
  exit 1
fi

export COGNIVIUM_CLIENT_E2E_BASE_URL="${base_url}"
export COGNIVIUM_CLIENT_E2E_TOKEN="${token}"
export COGNIVIUM_CLIENT_E2E_SUBJECT=client-mtls-sdk
export COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE="$(realpath "${test_root}/ca.pem")"
export COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE="$(realpath "${test_root}/client.pem")"
export COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE="$(realpath "${test_root}/client.key")"
export COGNIVIUM_CLIENT_E2E_SERVER_NAME=localhost

cargo test --locked --offline -p cognivium-client --test live_service -- --exact live_service_contract
(
  cd sdk/go
  go test ./cogniviumdb -run '^TestLiveServiceContract$' -count=1
)
java -cp "${java_classes}" io.cogniviumdb.ClientE2eTest "${base_url}" "${token}" \
  "${COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE}" "${COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE}" \
  "${COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE}" "${COGNIVIUM_CLIENT_E2E_SERVER_NAME}"
(
  cd sdk/python
  PYTHONPATH=src python3 -m pytest -q tests/test_live_service.py
)
(
  cd sdk/typescript
  node --test dist-tests/tests/live-service.test.js
)

COGNIVIUM_API_TOKEN="${token}" "${mcp_binary}" --base-url "${base_url}" \
  --server-ca-file "${COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE}" \
  --client-certificate-file "${COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE}" \
  --client-private-key-file "${COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE}" \
  --server-name localhost <"${test_root}/mcp-request.jsonl" \
  >"${test_root}/mcp-response.jsonl" 2>"${mcp_log}"
python3 - "${test_root}/mcp-response.jsonl" <<'PY'
import json
import pathlib
import sys

lines = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8").splitlines()
responses = [json.loads(line) for line in lines]
if len(responses) != 1 or responses[0].get("id") != 1 or "error" in responses[0]:
    raise SystemExit("MCP mTLS query did not return one successful response")
PY

if COGNIVIUM_API_TOKEN="${token}" "${mcp_binary}" --base-url "${base_url}" \
  --server-ca-file "${COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE}" \
  --client-certificate-file "${COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE}" \
  --client-private-key-file "${COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE}" \
  --server-name wrong.example --check-config >/dev/null 2>&1; then
  echo 'MCP accepted a server name that differs from the base URL host' >&2
  exit 1
fi

kill -TERM "${server_pid}"
wait "${server_pid}"
server_pid=""
"${server_binary}" verify --data-dir "${test_root}/data" >/dev/null
if rg --fixed-strings --quiet "${token}" "${server_log}" "${mcp_log}"; then
  echo 'client mTLS E2E log exposed the bearer token' >&2
  exit 1
fi
if rg --fixed-strings --quiet 'BEGIN PRIVATE KEY' "${server_log}" "${mcp_log}"; then
  echo 'client mTLS E2E log exposed a private key' >&2
  exit 1
fi

echo 'CLIENT mTLS E2E PASS: Rust, Go, Java, Python sync/async, TypeScript and MCP used one TLS 1.3 mutual-authenticated production daemon'
