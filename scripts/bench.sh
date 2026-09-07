#!/usr/bin/env bash
set -euo pipefail
bench_root="$(mktemp -d /tmp/cognivium-bench.XXXXXX)"
trap 'rm -rf "${bench_root}"' EXIT
target/production/cognivium-bench --data-dir "${bench_root}/data" --records "${COGNIVIUM_BENCH_RECORDS:-1000}" --query-iterations "${COGNIVIUM_BENCH_QUERY_ITERATIONS:-200}" --persistent-indexes
target/production/cognivium-semantic-bench --iterations "${COGNIVIUM_SEMANTIC_BENCH_ITERATIONS:-10000}"
