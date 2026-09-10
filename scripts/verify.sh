#!/usr/bin/env bash
set -euo pipefail
./scripts/test-gate-tools.sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo test --workspace --all-targets --offline
cargo build --locked --workspace --profile production --offline
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
./scripts/test-publication-faults.sh
./scripts/test-e2e.sh
COGNIVIUM_PAYLOAD_COMPRESSION=adaptive-zstd-level1 COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
COGNIVIUM_CRC32_KERNEL=portable ./scripts/test-e2e.sh
COGNIVIUM_CRC32_KERNEL=portable COGNIVIUM_PAYLOAD_COMPRESSION=adaptive-zstd-level1 COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
COGNIVIUM_WAL_SEGMENT_BYTES=4096 COGNIVIUM_POINT_FILTER=blocked-bloom-12 COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
COGNIVIUM_WAL_SEGMENT_BYTES=4096 COGNIVIUM_POINT_FILTER=blocked-bloom-12 COGNIVIUM_CRC32_KERNEL=portable COGNIVIUM_PAYLOAD_COMPRESSION=adaptive-zstd-level1 COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
