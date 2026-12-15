#!/usr/bin/env bash
set -euo pipefail

if (( $# != 2 )); then
  echo 'usage: build-musl-mimalloc-artifacts.sh ARCH /ABSOLUTE/CARGO.jsonl' >&2
  exit 2
fi
exec ./scripts/build-musl-allocator-artifacts.sh mimalloc "$1" "$2"
