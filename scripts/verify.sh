#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

verify_test_threads="${COGNIVIUM_VERIFY_TEST_THREADS:-4}"
if [[ ! "${verify_test_threads}" =~ ^[1-9][0-9]*$ ]]; then
  echo "COGNIVIUM_VERIFY_TEST_THREADS must be a positive integer" >&2
  exit 2
fi

# Bind before even the first plain Cargo invocation populates the cache.
python3 ./scripts/lib/cargo_target_owner.py prepare "" -- >/dev/null
./scripts/test-gate-tools.sh
python3 -B scripts/test-java-sdk-deps.py
python3 -B scripts/prepare-java-sdk-deps.py target/client-sdk/java-deps
cargo fmt --all --check
cargo clippy --workspace --all-targets --offline -- -D warnings
# Prepare the actual Rust consumer before starting the bounded live gRPC test.
source ./scripts/lib/grpc-live-consumer.sh
prepare_grpc_live_rust_consumer
cargo test --workspace --all-targets --offline -- --test-threads="${verify_test_threads}"
cargo build --locked --workspace --profile production --offline
./scripts/check-client-sdk.sh
./scripts/check-client-abi.sh
./scripts/check-mcp-server.sh
./scripts/test-mcp-server-e2e.sh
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
