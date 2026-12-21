#!/usr/bin/env bash
set -euo pipefail

repository="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${repository}"
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

target_dir="${CARGO_TARGET_DIR:-${repository}/target}"
test_tmp="${COGNIVIUM_AUDIT_TEST_TMPDIR:-$(dirname "${repository}")/cogniviumdb-test-tmp}"
mkdir -p "${target_dir}" "${test_tmp}"
target_dir="$(cd "${target_dir}" && pwd)"
test_tmp="$(cd "${test_tmp}" && pwd)"

cargo build --locked --offline -j 2 --all-features \
    -p cogniviumdb -p cognivium-audit-archive \
    --bin cogniviumd --bin cognivium-audit-export

TMPDIR="${test_tmp}" \
COGNIVIUM_AUDIT_DAEMON_BIN="${target_dir}/debug/cogniviumd" \
COGNIVIUM_AUDIT_EXPORT_BIN="${target_dir}/debug/cognivium-audit-export" \
cargo test --locked --offline -q -j 2 -p cogniviumdb --lib --all-features \
    real_daemon_and_export_process_resume_durable_query_audit -- --ignored --nocapture
