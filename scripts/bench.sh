#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/cargo-artifacts.sh
bench_binary="$(cognivium_cargo_artifact production cogniviumdb cognivium-bench binary)"
semantic_binary="$(cognivium_cargo_artifact production cogniviumdb cognivium-semantic-bench binary)"
relationship_binary="$(cognivium_cargo_artifact production cogniviumdb cognivium-relationship-access-bench binary)"
bench_parent="${TMPDIR:-/tmp}"
bench_root="$(mktemp -d "${bench_parent%/}/cognivium-bench.XXXXXX")"
trap 'rm -rf "${bench_root}"' EXIT
"${bench_binary}" --data-dir "${bench_root}/data" --records "${COGNIVIUM_BENCH_RECORDS:-1000}" --query-iterations "${COGNIVIUM_BENCH_QUERY_ITERATIONS:-200}" --persistent-indexes
"${semantic_binary}" --iterations "${COGNIVIUM_SEMANTIC_BENCH_ITERATIONS:-10000}"
"${relationship_binary}" --data-dir "${bench_root}/relationship-data" --records "${COGNIVIUM_RELATIONSHIP_BENCH_RECORDS:-10000}" --query-iterations "${COGNIVIUM_RELATIONSHIP_BENCH_QUERY_ITERATIONS:-100}"
