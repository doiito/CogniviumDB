#!/usr/bin/env bash
set -euo pipefail
./scripts/check-publication-feature.sh
# No injected build product is written into the normal deployment target.
export CARGO_TARGET_DIR=target/fault-injection
cargo clippy --locked --workspace --all-targets --all-features --offline -- -D warnings
cargo test --locked --workspace --lib --features fault-injection --offline publication
cargo test --locked --features fault-injection --offline --test publication_process
cargo test --locked --workspace --lib --features fault-injection --offline wal_
cargo test --locked --features fault-injection --offline --test wal_process
cargo test --locked --features fault-injection --offline --test backup_process
cargo test --locked --workspace --lib --features fault-injection --offline checkpoint_recovery_tests
cargo test --locked --features fault-injection --offline --test checkpoint_recovery_process
echo 'PUBLICATION FAULT PASS: storage, recovery pack and WAL state machines, admission, HTTP, process recovery and kernel locks'
