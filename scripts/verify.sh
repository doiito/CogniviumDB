#!/usr/bin/env bash
set -euo pipefail
cargo fmt --check
cargo clippy --all-targets --all-features --offline -- -D warnings
cargo test --all-targets --offline
cargo build --profile production --offline
./scripts/test-e2e.sh
