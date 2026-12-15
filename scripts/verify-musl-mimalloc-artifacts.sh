#!/usr/bin/env bash
set -euo pipefail

if (( $# != 3 )); then
  echo 'usage: verify-musl-mimalloc-artifacts.sh ARCH COGNIVIUMD COGNIVIUM_MCP' >&2
  exit 2
fi
exec ./scripts/verify-musl-allocator-artifacts.sh mimalloc "$1" "$2" "$3"
