#!/usr/bin/env bash
set -euo pipefail
./scripts/check-publication-feature.sh
# No injected build product is written into the normal deployment target.
export CARGO_TARGET_DIR=target/fault-injection
cargo clippy --locked --workspace --all-targets --all-features --offline -- -D warnings
cargo test --locked -p cognivium-external-sort --all-features --offline -- --test-threads=1
cargo test --locked --lib --features fault-injection --offline engine::authority::tests::epoch2_process_exit_at_every_sort_and_reconcile_boundary_recovers -- --exact --test-threads=1
cargo test --locked --workspace --lib --features fault-injection --offline publication
cargo test --locked --features fault-injection --offline --test publication_process
cargo test --locked --workspace --lib --features fault-injection --offline wal_
cargo test --locked --features fault-injection --offline --test wal_process
cargo test --locked --features fault-injection --offline --test backup_process
cargo test --locked --workspace --lib --features fault-injection --offline checkpoint_recovery_tests
cargo test --locked --features fault-injection --offline --test checkpoint_recovery_process
cargo test --locked --features fault-injection --offline --test replica_generation_process
cargo test --locked --features fault-injection --offline --test source_control_process
cargo test --locked --features fault-injection --offline --test retention_control_process
echo 'PUBLICATION FAULT PASS: storage, recovery pack, WAL and replica generation state machines, admission, HTTP, process recovery and kernel locks'
