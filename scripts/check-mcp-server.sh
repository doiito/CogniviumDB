#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/product-artifacts.sh
require_gate_tools cargo env python3 rg
configure_native_gcc_14_2
export CCACHE_DISABLE=1

cargo test --locked --offline -p cognivium-mcp --all-targets
cargo clippy --locked --offline -p cognivium-mcp --all-targets -- -D warnings
cognivium_product_pair_mode >/dev/null
daemon_binary="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
mcp_binary="$(cognivium_product_executable \
  COGNIVIUM_MCP_BIN COGNIVIUM_MCP_BIN_SHA256 production cognivium-mcp cognivium-mcp)"
COGNIVIUM_MCP_PROCESS_BIN="${mcp_binary}" \
  cargo test --locked --offline -p cognivium-mcp --test governance_process
COGNIVIUM_SIGNED_E2E_DAEMON_BIN="${daemon_binary}" \
COGNIVIUM_SIGNED_E2E_MCP_BIN="${mcp_binary}" \
  cargo test --locked --offline -p cognivium-mcp \
    --test signed_governance_e2e -- --ignored --exact \
    actual_production_daemon_and_mcp_enforce_signed_dual_approval_reload_and_restart
approval_reference="$(env -u COGNIVIUM_API_TOKEN "${mcp_binary}" --generate-approval-reference)"
if [[ ! "${approval_reference}" =~ ^cogap_[0-9a-f]{64}$ ]]; then
  echo 'MCP configuration gate failed: approval reference format differs' >&2
  exit 1
fi
first_digest="$(printf '%s\n' '{"z":2,"a":1}' | env -u COGNIVIUM_API_TOKEN "${mcp_binary}" --digest-approval-request)"
second_digest="$(printf '%s\n' '{ "a": 1, "z": 2 }' | env -u COGNIVIUM_API_TOKEN "${mcp_binary}" --digest-approval-request)"
if [[ "${first_digest}" != "${second_digest}" || ! "${first_digest}" =~ ^blake3:[0-9a-f]{64}$ ]]; then
  echo 'MCP configuration gate failed: canonical approval digest differs' >&2
  exit 1
fi
env -u COGNIVIUM_API_TOKEN "${mcp_binary}" \
  --base-url https://db.example \
  --list-capabilities \
  | python3 -c 'import json,sys; value=json.load(sys.stdin); assert value["protocol_revision"] == "2026-07-28"; assert value["transport"] == "stdio"'

if env -u COGNIVIUM_API_TOKEN "${mcp_binary}" \
  --base-url https://db.example \
  --check-config >/dev/null 2>&1; then
  echo 'MCP configuration gate failed: missing secret was accepted' >&2
  exit 1
fi

if COGNIVIUM_API_TOKEN=redaction-test-token "${mcp_binary}" \
  --base-url https://db.example \
  --tools cognivium_deletion_hold_establish \
  --check-config >/dev/null 2>&1; then
  echo 'MCP configuration gate failed: governance tool without approval provider was accepted' >&2
  exit 1
fi

check_output="$(COGNIVIUM_API_TOKEN=redaction-test-token "${mcp_binary}" \
  --base-url https://db.example \
  --check-config 2>&1)"
rg --quiet '^configuration valid$' <<<"${check_output}"
if rg --quiet 'redaction-test-token' <<<"${check_output}"; then
  echo 'MCP configuration gate failed: secret appeared in output' >&2
  exit 1
fi

for invalid_eof_drain in 0 5001; do
  if COGNIVIUM_API_TOKEN=redaction-test-token "${mcp_binary}" \
    --base-url https://db.example \
    --eof-drain-timeout-ms "${invalid_eof_drain}" \
    --check-config >/dev/null 2>&1; then
    echo "MCP configuration gate failed: invalid EOF drain ${invalid_eof_drain} was accepted" >&2
    exit 1
  fi
done

echo 'MCP SERVER PASS: protocol, bounds, allowlist, redaction, offline build and stdio tests'
