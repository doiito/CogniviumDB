#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cargo env python3 rg
export CCACHE_DISABLE=1

cargo test --locked --offline -p cognivium-mcp --all-targets
cargo clippy --locked --offline -p cognivium-mcp --all-targets -- -D warnings
cargo build --locked --offline -p cognivium-mcp --profile production

binary=target/production/cognivium-mcp
env -u COGNIVIUM_API_TOKEN "${binary}" \
  --base-url https://db.example \
  --list-capabilities \
  | python3 -c 'import json,sys; value=json.load(sys.stdin); assert value["protocol_revision"] == "2026-07-28"; assert value["transport"] == "stdio"'

if env -u COGNIVIUM_API_TOKEN "${binary}" \
  --base-url https://db.example \
  --check-config >/dev/null 2>&1; then
  echo 'MCP configuration gate failed: missing secret was accepted' >&2
  exit 1
fi

check_output="$(COGNIVIUM_API_TOKEN=redaction-test-token "${binary}" \
  --base-url https://db.example \
  --check-config 2>&1)"
rg --quiet '^configuration valid$' <<<"${check_output}"
if rg --quiet 'redaction-test-token' <<<"${check_output}"; then
  echo 'MCP configuration gate failed: secret appeared in output' >&2
  exit 1
fi

echo 'MCP SERVER PASS: protocol, bounds, allowlist, redaction, offline build and stdio tests'
