#!/usr/bin/env bash
set -euo pipefail

repository_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${repository_root}"
source ./scripts/lib/gates.sh
require_gate_tools cargo git grep sha256sum
configure_native_gcc_14_2
export CCACHE_DISABLE=1

if ! git diff --quiet || ! git diff --cached --quiet; then
    echo "INBOUND TLS ROTATION FAIL: tracked worktree must be clean" >&2
    exit 2
fi

source_commit="$(git rev-parse HEAD)"
source_tree="$(git rev-parse 'HEAD^{tree}')"

COGNIVIUM_EVIDENCE_COMMIT="${source_commit}" \
COGNIVIUM_EVIDENCE_TREE="${source_tree}" \
    cargo test --locked --test inbound_tls_rotation -- --nocapture

report="target/inbound-tls-rotation/report/FINAL.json"
if [[ ! -f "${report}" ]]; then
    echo "INBOUND TLS ROTATION FAIL: evidence report is missing" >&2
    exit 2
fi
if ! grep -Fq "\"sourceCommit\": \"${source_commit}\"" "${report}"; then
    echo "INBOUND TLS ROTATION FAIL: report commit binding is invalid" >&2
    exit 2
fi
if ! grep -Fq "\"sourceTree\": \"${source_tree}\"" "${report}"; then
    echo "INBOUND TLS ROTATION FAIL: report tree binding is invalid" >&2
    exit 2
fi

echo "INBOUND TLS ROTATION PASS: commit=${source_commit} tree=${source_tree}"
sha256sum "${report}"
