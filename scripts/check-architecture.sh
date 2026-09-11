#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools rg find sort wc cargo

max_source_lines=3000
source_files="$(find src crates sdk scripts tests -type f \( -name '*.rs' -o -name '*.go' -o -name '*.java' -o -name '*.c' -o -name '*.h' -o -name '*.sh' \) -print | sort)"
while IFS= read -r source_file; do
  source_lines="$(wc -l <"${source_file}")"
  if (( source_lines > max_source_lines )); then
    echo "architecture violation: ${source_file} has ${source_lines} lines; maximum is ${max_source_lines}" >&2
    exit 1
  fi
done <<<"${source_files}"

gate_reject_matches 'architecture violation: a foundation crate depends on a concrete or high-level crate' \
  -n 'cognivium-index-memory|cognivium-index-catalog|cognivium-storage-local|cogniviumdb' \
  crates/index-api/Cargo.toml \
  crates/analyzer-unicode/Cargo.toml \
  crates/index-artifact-local/Cargo.toml \
  crates/index-bm25/Cargo.toml \
  crates/vector-graph/Cargo.toml \
  crates/index-ann/Cargo.toml \
  crates/query/Cargo.toml \
  crates/semantic/Cargo.toml \
  crates/resource-api/Cargo.toml \
  crates/client/Cargo.toml \
  crates/storage-api/Cargo.toml \
  crates/storage-columnar/Cargo.toml \
  crates/storage-delta/Cargo.toml \
  crates/scalar/Cargo.toml \
  crates/types/Cargo.toml \
  crates/common/Cargo.toml \
  crates/page-codec/Cargo.toml \
  crates/membership/Cargo.toml \
  crates/interval/Cargo.toml \
  crates/ordered-statistics/Cargo.toml \
  crates/persistent-map/Cargo.toml \
  crates/wal/Cargo.toml \
  crates/backup-local/Cargo.toml \
  crates/recovery-pack-local/Cargo.toml

gate_reject_matches 'architecture violation: unsafe block in a safe foundation crate' \
  -n 'unsafe[[:space:]]*\{' \
  crates/common \
  crates/page-codec \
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
  crates/client \
  crates/wal \
  crates/backup-local \
  crates/recovery-pack-local

gate_reject_matches 'architecture violation: C ABI unsafe escaped the audited adapter module' \
  -n 'unsafe[[:space:]]*\{|unsafe[[:space:]]+fn|unsafe[[:space:]]+extern' \
  crates/ffi/src/lib.rs \
  crates/ffi/src/dispatch.rs \
  crates/ffi/src/failure.rs \
  crates/ffi/src/registry.rs \
  crates/ffi/src/types.rs

cargo metadata --offline --no-deps --format-version 1 >/dev/null
gate_reject_matches 'architecture violation: storage CRC must use the common checksum adapter' \
  -n 'crc32fast::|^crc32fast[[:space:]]*=' src crates/wal crates/storage-columnar crates/storage-delta crates/storage-local crates/recovery-pack-local Cargo.toml
lz4_manifests="$(rg -l '^lz4_flex[[:space:]]*=' Cargo.toml crates/*/Cargo.toml || true)"
if [[ "${lz4_manifests}" != "crates/page-codec/Cargo.toml" ]]; then
  echo "architecture violation: lz4 dependency must be isolated in page-codec" >&2
  exit 1
fi
if ! rg -q '^lz4_flex = \{ version = "=0\.14\.0", default-features = false, features = \["std", "safe-encode", "safe-decode", "checked-decode"\] \}$' crates/page-codec/Cargo.toml; then
  echo "architecture violation: lz4 must use the frozen safe and checked feature set" >&2
  exit 1
fi
echo 'ARCHITECTURE PASS: cross-language source size, dependency direction and safe-core boundaries'
