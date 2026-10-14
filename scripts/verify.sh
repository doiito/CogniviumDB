#!/usr/bin/env bash
set -euo pipefail
./scripts/test-gate-tools.sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --offline -- -D warnings
cargo test --workspace --all-targets --offline
cargo build --locked --workspace --profile production --offline
./scripts/check-client-sdk.sh
./scripts/check-client-abi.sh
./scripts/check-architecture.sh
./scripts/check-formal-docs.sh
./scripts/test-publication-faults.sh
# A clean pinned source is an explicit local prerequisite, also provisioned by both native CI jobs.
bash ./scripts/test-wal-legacy-writer.sh "${COGNIVIUM_LEGACY_SOURCE:-.legacy-writer}"
./scripts/test-client-sdk-e2e.sh
./scripts/test-retention-control-clients.sh
./scripts/test-authorization-reload-e2e.sh
./scripts/test-oidc-authorization-e2e.sh
./scripts/test-oidc-nonfunctional.sh
./scripts/test-e2e.sh
COGNIVIUM_PAYLOAD_COMPRESSION=adaptive-zstd-level1 COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
COGNIVIUM_PAYLOAD_COMPRESSION=adaptive-lz4-fast COGNIVIUM_RECOVERY_PACK_COMPRESSION=adaptive-lz4-fast COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
COGNIVIUM_CRC32_KERNEL=portable ./scripts/test-e2e.sh
COGNIVIUM_CRC32_KERNEL=portable COGNIVIUM_PAYLOAD_COMPRESSION=adaptive-zstd-level1 COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
COGNIVIUM_CRC32_KERNEL=portable COGNIVIUM_PAYLOAD_COMPRESSION=adaptive-lz4-fast COGNIVIUM_RECOVERY_PACK_COMPRESSION=adaptive-lz4-fast COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
COGNIVIUM_WAL_SEGMENT_BYTES=4096 COGNIVIUM_POINT_FILTER=blocked-bloom-12 COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
COGNIVIUM_WAL_SEGMENT_BYTES=4096 COGNIVIUM_POINT_FILTER=blocked-bloom-12 COGNIVIUM_CRC32_KERNEL=portable COGNIVIUM_PAYLOAD_COMPRESSION=adaptive-zstd-level1 COGNIVIUM_ROW_GROUP_CACHE_BYTES=1 ./scripts/test-e2e.sh
