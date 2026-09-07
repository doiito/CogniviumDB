#!/usr/bin/env bash
set -euo pipefail

if rg -n 'cognivium-index-memory|cogniviumdb' crates/index-api/Cargo.toml crates/types/Cargo.toml crates/common/Cargo.toml; then
  echo 'architecture violation: a foundation crate depends on a concrete or high-level crate' >&2
  exit 1
fi

if rg -n 'unsafe[[:space:]]*\{' crates/common crates/types crates/storage-api crates/index-api; then
  echo 'architecture violation: unsafe block in a safe foundation crate' >&2
  exit 1
fi

cargo metadata --offline --no-deps --format-version 1 >/dev/null
echo 'ARCHITECTURE PASS: dependency direction and safe-core boundaries'
