#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh

require_gate_tools cargo git mkdir mktemp python3 realpath rm sha256sum stat uname
configure_native_gcc_14_2
./scripts/check-rust-toolchain.sh

certify="${COGNIVIUM_MULTI_SCALE_CERTIFY:-1}"
if [[ "${certify}" != 0 && "${certify}" != 1 ]]; then
  echo 'COGNIVIUM_MULTI_SCALE_CERTIFY must be exactly 0 or 1' >&2
  exit 2
fi
case "$(uname -m)" in
  x86_64|aarch64) ;;
  *) echo 'multi-database scale gate requires native x86-64 or ARM64 Linux' >&2; exit 2 ;;
esac

source_revision="$(git rev-parse --verify HEAD)"
source_tree="$(git rev-parse --verify 'HEAD^{tree}')"
source_status="$(git status --porcelain=v1 --untracked-files=all)"
source_dirty=0
if [[ -n "${source_status}" ]]; then
  source_dirty=1
fi
if (( certify == 1 && source_dirty == 1 )); then
  echo 'multi-database scale certification requires a clean source checkout' >&2
  exit 2
fi

parent="${COGNIVIUM_MULTI_SCALE_PARENT:-${PWD}/target/encrypted-multi-database-scale}"
if [[ "${parent}" != /* || "${parent}" == /tmp || "${parent}" == /tmp/* \
    || "${parent}" == /dev/shm || "${parent}" == /dev/shm/* ]]; then
  echo 'multi-database scale parent must be an absolute non-temporary path' >&2
  exit 2
fi
mkdir -p -- "${parent}"
parent="$(realpath -e -- "${parent}")"
filesystem="$(stat -f --format=%T -- "${parent}")"
if [[ "${filesystem}" == tmpfs || "${filesystem}" == ramfs ]]; then
  echo 'multi-database scale evidence requires persistent storage' >&2
  exit 2
fi

if [[ -n "${COGNIVIUM_MULTI_SCALE_ROOT:-}" ]]; then
  root="${COGNIVIUM_MULTI_SCALE_ROOT}"
  if [[ "${root}" != /* || -L "${root}" ]]; then
    echo 'explicit multi-database scale root must be an absolute non-link path' >&2
    exit 2
  fi
  mkdir -- "${root}"
else
  root="$(mktemp -d --tmpdir="${parent}" 'run.XXXXXXXX')"
fi
root="$(realpath -e -- "${root}")"
report="${root}/report/FINAL.json"

mkdir -p -- "${PWD}/.tmp"
export TMPDIR="${PWD}/.tmp"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
build_stream="$(mktemp --tmpdir="${parent}" 'build.XXXXXXXX.jsonl')"
cleanup_build_stream() {
  rm -f -- "${build_stream}"
}
trap cleanup_build_stream EXIT
if ! cargo test --no-run --locked --offline -p cogniviumdb --profile production --test encrypted_multi_database_scale --message-format=json-render-diagnostics >"${build_stream}"; then
  echo "multi-database production build failed; Cargo stream retained at ${build_stream}" >&2
  trap - EXIT
  exit 1
fi
daemon_binary="$(python3 ./scripts/lib/cargo_artifact.py cogniviumd binary <"${build_stream}")"
test_binary="$(python3 ./scripts/lib/cargo_artifact.py encrypted_multi_database_scale integration-test <"${build_stream}")"
for artifact in "${daemon_binary}" "${test_binary}"; do
  if [[ ! -f "${artifact}" || ! -x "${artifact}" ]]; then
    echo 'multi-database build selected a missing executable artifact' >&2
    exit 1
  fi
done
sha256sum -- "${daemon_binary}" "${test_binary}"
cleanup_build_stream
trap - EXIT

printf 'Multi-database scale root: %s\n' "${root}"
printf 'Multi-database scale source: revision=%s tree=%s filesystem=%s certify=%s\n' "${source_revision}" "${source_tree}" "${filesystem}" "${certify}"

env COGNIVIUMD_BIN="${daemon_binary}" COGNIVIUM_MULTI_SCALE_ROOT="${root}" COGNIVIUM_MULTI_SCALE_REPORT="${report}" COGNIVIUM_MULTI_SCALE_CERTIFY="${certify}" COGNIVIUM_MULTI_SCALE_SOURCE_REVISION="${source_revision}" COGNIVIUM_MULTI_SCALE_SOURCE_TREE="${source_tree}" COGNIVIUM_MULTI_SCALE_SOURCE_DIRTY="${source_dirty}" "${test_binary}" --ignored --exact production_encrypted_multi_database_scale_gate --test-threads=1 --nocapture

python3 - "${report}" "${certify}" <<'PY'
import json
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
expected_certified = sys.argv[2] == "1"
with path.open("rb") as source:
    report = json.load(source)
if report.get("format") != "cognivium.encrypted-multi-database-scale-report.v1":
    raise SystemExit("multi-database report format is invalid")
if report.get("passed") is not True or report.get("certified") is not expected_certified:
    raise SystemExit("multi-database report status is invalid")
if report.get("smokeOnly") is expected_certified:
    raise SystemExit("multi-database smoke/certification status is inconsistent")
counts = report.get("outcome", {}).get("counts", [])
expected_counts = [2, 8, 32] if expected_certified else [2]
expected_cases = 30 if expected_certified else 1
if [item.get("databases") for item in counts] != expected_counts:
    raise SystemExit("multi-database report database counts are incomplete or reordered")
if any(len(item.get("cases", [])) != expected_cases for item in counts):
    raise SystemExit("multi-database report case count is invalid")
if report.get("host", {}).get("osCacheControlled") is not False:
    raise SystemExit("multi-database report made an unsupported cache-control claim")
if report.get("host", {}).get("physicalMediaCertified") is not False:
    raise SystemExit("multi-database report made an unsupported physical-media claim")
PY

sha256sum -- "${report}"
echo 'ENCRYPTED MULTI-DATABASE SCALE PASS: isolation, crash recovery, resources and shared device admission'
