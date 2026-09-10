#!/usr/bin/env bash
set -euo pipefail
# Build the actual previous default-feature writer, never a reimplemented old reader.
legacy_commit=3bc7c7e4275966c463da8f0452c25e3284d5ea40
legacy_source="$(realpath -- "${1:?usage: test-wal-legacy-writer.sh CLEAN_PINNED_SOURCE}")"
if [[ "$(git -C "$legacy_source" rev-parse HEAD)" != "$legacy_commit" ]] ||
   [[ -n "$(git -C "$legacy_source" status --porcelain --untracked-files=normal)" ]]; then
    echo 'legacy writer gate requires the exact clean pinned source' >&2
    exit 1
fi
legacy_target="$(pwd)/target/legacy-writer"
cargo build --locked --offline --manifest-path "$legacy_source/Cargo.toml" --bin cogniviumd --target-dir "$legacy_target"
COGNIVIUM_LEGACY_WRITER="$legacy_target/debug/cogniviumd" cargo test --locked --offline --test wal_compatibility wal_actual_previous_writer -- --ignored --nocapture
echo "WAL LEGACY WRITER PASS: $legacy_commit rejects v2 before mutation (empty, partial and complete current)"
