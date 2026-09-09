#!/usr/bin/env bash
set -euo pipefail

max_rust_source_lines=3000
while IFS= read -r source_file; do
  source_lines="$(wc -l <"${source_file}")"
  if (( source_lines > max_rust_source_lines )); then
    echo "architecture violation: ${source_file} has ${source_lines} lines; maximum is ${max_rust_source_lines}" >&2
    exit 1
  fi
done < <(find src crates -type f -name '*.rs' -print | sort)

if rg -n 'cognivium-index-memory|cognivium-index-catalog|cognivium-storage-local|cogniviumdb' \
  crates/index-api/Cargo.toml \
  crates/analyzer-unicode/Cargo.toml \
  crates/index-artifact-local/Cargo.toml \
  crates/index-bm25/Cargo.toml \
  crates/vector-graph/Cargo.toml \
  crates/index-ann/Cargo.toml \
  crates/query/Cargo.toml \
  crates/semantic/Cargo.toml \
  crates/resource-api/Cargo.toml \
  crates/storage-api/Cargo.toml \
  crates/storage-columnar/Cargo.toml \
  crates/storage-delta/Cargo.toml \
  crates/scalar/Cargo.toml \
  crates/types/Cargo.toml \
  crates/common/Cargo.toml \
  crates/membership/Cargo.toml \
  crates/interval/Cargo.toml \
  crates/ordered-statistics/Cargo.toml \
  crates/persistent-map/Cargo.toml \
  crates/wal/Cargo.toml; then
  echo 'architecture violation: a foundation crate depends on a concrete or high-level crate' >&2
  exit 1
fi

if rg -n 'unsafe[[:space:]]*\{' \
  crates/common \
  crates/membership \
  crates/interval \
  crates/ordered-statistics \
  crates/persistent-map \
  crates/scalar \
  crates/types \
  crates/storage-api \
  crates/storage-columnar \
  crates/storage-delta \
  crates/storage-local \
  crates/index-api \
  crates/analyzer-unicode \
  crates/index-artifact-local \
  crates/index-bm25 \
  crates/vector-graph \
  crates/index-ann \
  crates/query \
  crates/semantic \
  crates/index-catalog \
  crates/index-scalar \
  crates/resource-api \
  crates/wal; then
  echo 'architecture violation: unsafe block in a safe foundation crate' >&2
  exit 1
fi

cargo metadata --offline --no-deps --format-version 1 >/dev/null
if rg -n 'crc32fast::|^crc32fast[[:space:]]*=' src crates/wal crates/storage-columnar crates/storage-delta crates/storage-local Cargo.toml; then
  echo 'architecture violation: storage CRC must use the common checksum adapter' >&2
  exit 1
fi
echo 'ARCHITECTURE PASS: source size, dependency direction and safe-core boundaries'
