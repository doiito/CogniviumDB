#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2
# Build the actual previous default-feature writer, never a reimplemented old reader.
legacy_commit=3bc7c7e4275966c463da8f0452c25e3284d5ea40
legacy_tree=137fae0a2f759be5ce398e94abfe27ce3e68b901
legacy_source="$(realpath -- "${1:?usage: test-wal-legacy-writer.sh CLEAN_PINNED_SOURCE}")"
./scripts/verify-pinned-source.sh "$legacy_source" "$legacy_tree"
legacy_target="$(pwd)/target/legacy-writer"
cargo build --locked --offline --manifest-path "$legacy_source/Cargo.toml" --bin cogniviumd --target-dir "$legacy_target"
COGNIVIUM_LEGACY_WRITER="$legacy_target/debug/cogniviumd" cargo test --locked --offline --test wal_compatibility wal_actual_previous_writer -- --ignored --nocapture
echo "WAL LEGACY WRITER PASS: revision=$legacy_commit tree=$legacy_tree rejects v2 before mutation (empty, partial and complete current)"
