#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cargo git mkdir mktemp python3 realpath sha256sum stat
configure_native_gcc_14_2
./scripts/check-rust-toolchain.sh

certify="${COGNIVIUM_TLS_PERF_CERTIFY:-1}"
pairs="${COGNIVIUM_TLS_PERF_PAIRS:-30}"
requests="${COGNIVIUM_TLS_PERF_REQUESTS:-128}"
if [[ "${certify}" != 0 && "${certify}" != 1 ]] \
    || [[ ! "${pairs}" =~ ^[0-9]+$ || ! "${requests}" =~ ^[0-9]+$ ]] \
    || (( pairs < 1 || pairs > 30 || requests < 4 || requests > 512 )); then
    echo 'TLS performance controls are outside their frozen boundaries' >&2
    exit 2
fi
if (( certify == 1 && (pairs != 30 || requests != 128) )); then
    echo 'TLS performance certification requires the complete 30-pair shape' >&2
    exit 2
fi
if (( certify == 1 )) && [[ -n "$(git status --porcelain=v1 --untracked-files=all)" ]]; then
    echo 'TLS performance certification requires a clean source tree' >&2
    exit 2
fi

parent="${PWD}/target/inbound-tls-performance"
source_commit="$(git rev-parse HEAD)"
source_tree="$(git rev-parse 'HEAD^{tree}')"
mkdir -p -- "${parent}"
parent="$(realpath -e -- "${parent}")"
filesystem="$(stat -f --format=%T -- "${parent}")"
if [[ "${parent}" == /tmp/* || "${parent}" == /dev/shm/* || "${filesystem}" == tmpfs || "${filesystem}" == ramfs ]]; then
    echo 'TLS performance evidence requires persistent source-tree storage' >&2
    exit 2
fi
root="$(mktemp -d --tmpdir="${parent}" 'run.XXXXXXXX')"
stream="${root}/cargo-build.jsonl"
# Build one stable production combination; select actual programs from Cargo JSON.
cargo test --no-run --locked --offline -p cogniviumdb --profile production -j 2 \
    --test inbound_tls_performance --test inbound_tls_rotation --test inbound_tls_load \
    --message-format=json-render-diagnostics >"${stream}"
daemon_binary="$(python3 scripts/lib/cargo_artifact.py cogniviumd binary <"${stream}")"
test_binary="$(python3 scripts/lib/cargo_artifact.py inbound_tls_performance integration-test <"${stream}")"
sha256sum -- "${daemon_binary}" "${test_binary}"

# Runtime admission requires an empty root; keep build provenance beside it.
runtime_root="${root}/run"
mkdir -- "${runtime_root}"
COGNIVIUMD_BIN="${daemon_binary}" \
COGNIVIUM_TLS_PERF_ROOT="${runtime_root}" \
COGNIVIUM_TLS_PERF_CERTIFY="${certify}" \
COGNIVIUM_TLS_PERF_PAIRS="${pairs}" \
COGNIVIUM_TLS_PERF_REQUESTS="${requests}" \
COGNIVIUM_TLS_PERF_SOURCE_COMMIT="${source_commit}" \
COGNIVIUM_TLS_PERF_SOURCE_TREE="${source_tree}" \
    "${test_binary}" --ignored --exact production_inbound_tls_performance_gate --nocapture --test-threads=1

report="${runtime_root}/report/FINAL.json"
python3 scripts/lib/tls_performance_acceptance.py "${report}" --certify "${certify}" \
    --commit "${source_commit}" --tree "${source_tree}"

sha256sum -- "${report}"
echo "INBOUND TLS PERFORMANCE PASS: certify=${certify} pairs=${pairs}"
