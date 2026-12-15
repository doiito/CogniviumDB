#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/musl-artifact-verification.sh
require_gate_tools file python3 readelf realpath rg sha256sum

if (( $# != 4 )); then
  echo 'usage: verify-musl-allocator-artifacts.sh FAMILY ARCH COGNIVIUMD COGNIVIUM_MCP' >&2
  exit 2
fi
readonly family="$1"
readonly expected_arch="$2"
cognivium_verify_musl_allocator_member "${family}" "${expected_arch}" cogniviumd "$3"
cognivium_verify_musl_allocator_member "${family}" "${expected_arch}" cognivium-mcp "$4"
echo "MUSL ALLOCATOR ARTIFACT PASS: family=${family} native ${expected_arch} static sealed-product pair"
