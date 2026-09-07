#!/usr/bin/env bash
set -euo pipefail
cargo fmt --check
cargo clippy --workspace --all-targets --all-features --offline -- -D warnings
cargo test --workspace --all-targets --offline
cargo build --profile production --offline
./scripts/check-architecture.sh
./scripts/test-e2e.sh
