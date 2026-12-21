#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/cargo-artifacts.sh
configure_native_gcc_14_2
./scripts/check-publication-feature.sh
# No injected build product is written into the normal deployment target.
export CARGO_TARGET_DIR=target/fault-injection
# Bind before even the first plain Cargo invocation populates the cache.
python3 ./scripts/lib/cargo_target_owner.py prepare "" -- >/dev/null
cargo clippy --locked --workspace --all-targets --all-features --offline -- -D warnings
cargo test --locked -p cognivium-external-sort --all-features --offline -- --test-threads=1
cargo test --locked --lib --features fault-injection --offline engine::authority::tests::epoch2_process_exit_at_every_sort_and_reconcile_boundary_recovers -- --exact --test-threads=1
cargo test --locked --workspace --lib --features fault-injection --offline publication
publication_artifacts="$(mktemp -d "${CARGO_TARGET_DIR}/publication-artifacts.XXXXXX")"
publication_bundle="$(cognivium_cargo_artifact_bundle test cogniviumdb publication_process integration-test \
    "${publication_artifacts}/publication" cogniviumd cognivium-publication-probe -- --features fault-injection)"
cognivium_run_cargo_artifact_bundle "${publication_bundle}"
cargo test --locked --workspace --lib --features fault-injection --offline wal_
wal_bundle="$(cognivium_cargo_artifact_bundle test cogniviumdb wal_process integration-test \
    "${publication_artifacts}/wal" cogniviumd cognivium-wal-probe -- --features fault-injection)"
cognivium_run_cargo_artifact_bundle "${wal_bundle}"
cargo test --locked --features fault-injection --offline --test backup_process
cargo test --locked --workspace --lib --features fault-injection --offline checkpoint_recovery_tests
cargo test --locked --features fault-injection --offline --test checkpoint_recovery_process
cargo test --locked --features fault-injection --offline --test replica_generation_process
cargo test --locked --features fault-injection --offline --test source_control_process
cargo test --locked --features fault-injection --offline --test retention_control_process
echo 'PUBLICATION FAULT PASS: storage, recovery pack, WAL and replica generation state machines, admission, HTTP, process recovery and kernel locks'
