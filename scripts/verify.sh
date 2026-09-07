#!/usr/bin/env bash
set -euo pipefail
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
cargo test --workspace --all-targets --offline
cargo build --locked --workspace --profile production --offline
./scripts/check-architecture.sh
./scripts/test-e2e.sh
