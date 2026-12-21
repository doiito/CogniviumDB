#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

: "${COGNIVIUM_QUERY_PAGE_BENCH_ROOT:?set a new database path on persistent storage}"
: "${COGNIVIUM_QUERY_PAGE_BENCH_REPORT:?set a new report path on the same persistent mount}"

case "${COGNIVIUM_QUERY_PAGE_BENCH_ROOT}" in
  /tmp|/tmp/*|/dev/shm|/dev/shm/*)
    echo "benchmark root must not use a tmpfs-oriented path" >&2
    exit 2
    ;;
esac
case "${COGNIVIUM_QUERY_PAGE_BENCH_REPORT}" in
  /tmp|/tmp/*|/dev/shm|/dev/shm/*)
    echo "benchmark report must not use a tmpfs-oriented path" >&2
    exit 2
    ;;
esac

test ! -e "${COGNIVIUM_QUERY_PAGE_BENCH_REPORT}"
if test "${COGNIVIUM_QUERY_PAGE_BENCH_REUSE_EXISTING:-0}" = "1"; then
  test -d "${COGNIVIUM_QUERY_PAGE_BENCH_ROOT}"
else
  test ! -e "${COGNIVIUM_QUERY_PAGE_BENCH_ROOT}"
fi
mkdir -p "$(dirname "${COGNIVIUM_QUERY_PAGE_BENCH_ROOT}")"
mkdir -p "$(dirname "${COGNIVIUM_QUERY_PAGE_BENCH_REPORT}")"

root_parent="$(dirname "${COGNIVIUM_QUERY_PAGE_BENCH_ROOT}")"
report_parent="$(dirname "${COGNIVIUM_QUERY_PAGE_BENCH_REPORT}")"
test "$(stat -c %d "${root_parent}")" = "$(stat -c %d "${report_parent}")"
filesystem="$(findmnt -T "${root_parent}" -n -o FSTYPE)"
case "${filesystem}" in
  tmpfs|ramfs)
    echo "benchmark filesystem must be persistent" >&2
    exit 2
    ;;
esac

extra_args=()
if test "${COGNIVIUM_QUERY_PAGE_BENCH_FULL_TRAVERSAL:-0}" = "1"; then
  extra_args+=(--full-traversal)
fi
if test "${COGNIVIUM_QUERY_PAGE_BENCH_REUSE_EXISTING:-0}" = "1"; then
  extra_args+=(--reuse-existing)
fi

cargo run --profile production --all-features --bin cognivium-query-page-bench -- \
  --data-dir "${COGNIVIUM_QUERY_PAGE_BENCH_ROOT}" \
  --records "${COGNIVIUM_QUERY_PAGE_BENCH_RECORDS:-10000}" \
  --page-rows "${COGNIVIUM_QUERY_PAGE_BENCH_PAGE_ROWS:-256}" \
  --iterations "${COGNIVIUM_QUERY_PAGE_BENCH_ITERATIONS:-30}" \
  "${extra_args[@]}" \
  > "${COGNIVIUM_QUERY_PAGE_BENCH_REPORT}"

sha256sum "${COGNIVIUM_QUERY_PAGE_BENCH_REPORT}"
