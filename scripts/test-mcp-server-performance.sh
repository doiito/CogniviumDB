#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2
source ./scripts/lib/gates.sh
require_gate_tools cargo

: "${COGNIVIUM_MCP_PROCESS_ROOT:?set a new persistent work directory}"
: "${COGNIVIUM_MCP_PROCESS_REPORT:?set a new persistent JSON report path}"
if [[ "${COGNIVIUM_MCP_PROCESS_ROOT}" != /* ]]; then
  COGNIVIUM_MCP_PROCESS_ROOT="$(pwd)/${COGNIVIUM_MCP_PROCESS_ROOT}"
fi
if [[ "${COGNIVIUM_MCP_PROCESS_REPORT}" != /* ]]; then
  COGNIVIUM_MCP_PROCESS_REPORT="$(pwd)/${COGNIVIUM_MCP_PROCESS_REPORT}"
fi
export COGNIVIUM_MCP_PROCESS_ROOT COGNIVIUM_MCP_PROCESS_REPORT
export COGNIVIUM_MCP_PROCESS_CERTIFY="${COGNIVIUM_MCP_PROCESS_CERTIFY:-1}"
export CCACHE_DISABLE=1

cargo test --locked --offline --profile production \
  -p cognivium-mcp --test process_performance \
  production_process_rss_and_stdio_throughput_gate -- \
  --ignored --exact --nocapture
