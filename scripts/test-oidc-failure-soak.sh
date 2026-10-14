#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh

require_gate_tools cargo findmnt git mkdir mktemp python3 realpath rm sha256sum stat uname
configure_native_gcc_14_2
./scripts/check-rust-toolchain.sh

duration_seconds="${COGNIVIUM_OIDC_SOAK_DURATION_SECONDS:-180}"
certify="${COGNIVIUM_OIDC_SOAK_CERTIFY:-0}"
sample_interval_millis="${COGNIVIUM_OIDC_SOAK_SAMPLE_INTERVAL_MILLIS:-1000}"

if [[ ! "${duration_seconds}" =~ ^[0-9]+$ \
    || ! "${sample_interval_millis}" =~ ^[0-9]+$ \
    || ( "${certify}" != 0 && "${certify}" != 1 ) ]]; then
  echo 'OIDC soak duration/sample interval must be unsigned integers and certify must be 0 or 1' >&2
  exit 2
fi
if (( duration_seconds < 120 || duration_seconds > 2678400 )); then
  echo 'OIDC soak duration must be in 120..=2678400 seconds' >&2
  exit 2
fi
if (( sample_interval_millis < 250 || sample_interval_millis > 5000 )); then
  echo 'OIDC soak sample interval must be in 250..=5000 milliseconds' >&2
  exit 2
fi
if (( certify == 1 && duration_seconds < 86400 )); then
  echo 'OIDC soak certification requires at least 86400 seconds' >&2
  exit 2
fi

case "$(uname -m)" in
  x86_64|aarch64) ;;
  *) echo 'OIDC soak requires a native x86-64 or ARM64 host' >&2; exit 2 ;;
esac

source_revision="$(git rev-parse --verify HEAD)"
source_tree="$(git rev-parse --verify 'HEAD^{tree}')"
source_status="$(git status --porcelain=v1 --untracked-files=all)"
source_dirty=0
if [[ -n "${source_status}" ]]; then
  source_dirty=1
fi
if (( certify == 1 )) && [[ -n "${source_status}" ]]; then
  echo 'OIDC soak certification requires a clean source tree' >&2
  exit 2
fi

parent="${COGNIVIUM_OIDC_SOAK_PARENT:-${PWD}/target/oidc-failure-soak}"
if [[ "${parent}" != /* || "${parent}" == /tmp || "${parent}" == /tmp/* \
    || "${parent}" == /dev/shm || "${parent}" == /dev/shm/* ]]; then
  echo 'OIDC soak parent must be an absolute non-temporary path' >&2
  exit 2
fi
mkdir -p -- "${parent}"
parent="$(realpath -e -- "${parent}")"
filesystem="$(stat -f --format=%T -- "${parent}")"
if [[ "${filesystem}" == tmpfs || "${filesystem}" == ramfs ]]; then
  echo 'OIDC soak parent must use persistent storage' >&2
  exit 2
fi

if [[ -n "${COGNIVIUM_OIDC_SOAK_ROOT:-}" ]]; then
  root="${COGNIVIUM_OIDC_SOAK_ROOT}"
  if [[ "${root}" != /* || -L "${root}" ]]; then
    echo 'explicit OIDC soak root must be an absolute non-link path' >&2
    exit 2
  fi
  mkdir -- "${root}"
else
  root="$(mktemp -d --tmpdir="${parent}" 'run.XXXXXXXX')"
fi
root="$(realpath -e -- "${root}")"
report="${root}/report/FINAL.json"

build_stream="$(mktemp --tmpdir="${parent}" 'oidc-soak-build.XXXXXXXX.jsonl')"
cleanup_build_stream() {
  rm -f -- "${build_stream}"
}
trap cleanup_build_stream EXIT
if ! cargo test --no-run --locked --offline -p cogniviumdb --profile production \
    --test oidc_failure_soak --message-format=json-render-diagnostics >"${build_stream}"; then
  echo "OIDC soak production build failed; Cargo stream retained at ${build_stream}" >&2
  trap - EXIT
  exit 1
fi
daemon_binary="$(python3 ./scripts/lib/cargo_artifact.py \
  cogniviumd binary <"${build_stream}")"
test_binary="$(python3 ./scripts/lib/cargo_artifact.py \
  oidc_failure_soak integration-test <"${build_stream}")"
for artifact in "${daemon_binary}" "${test_binary}"; do
  if [[ ! -f "${artifact}" || ! -x "${artifact}" ]]; then
    echo 'OIDC soak Cargo stream selected a missing or non-executable artifact' >&2
    exit 1
  fi
done
sha256sum -- "${daemon_binary}" "${test_binary}"
cleanup_build_stream
trap - EXIT

printf 'OIDC soak root: %s\n' "${root}"
printf 'OIDC soak source: revision=%s tree=%s filesystem=%s certify=%s duration_seconds=%s\n' \
  "${source_revision}" "${source_tree}" "${filesystem}" "${certify}" "${duration_seconds}"

COGNIVIUMD_BIN="${daemon_binary}" \
COGNIVIUM_OIDC_SOAK_ROOT="${root}" \
COGNIVIUM_OIDC_SOAK_REPORT="${report}" \
COGNIVIUM_OIDC_SOAK_DURATION_SECONDS="${duration_seconds}" \
COGNIVIUM_OIDC_SOAK_SAMPLE_INTERVAL_MILLIS="${sample_interval_millis}" \
COGNIVIUM_OIDC_SOAK_CERTIFY="${certify}" \
COGNIVIUM_OIDC_SOAK_SOURCE_REVISION="${source_revision}" \
COGNIVIUM_OIDC_SOAK_SOURCE_TREE="${source_tree}" \
COGNIVIUM_OIDC_SOAK_SOURCE_DIRTY="${source_dirty}" \
"${test_binary}" --ignored --exact production_oidc_wall_clock_failure_soak \
  --test-threads=1 --nocapture

python3 - "${report}" "${certify}" <<'PY'
import json
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
expected_certified = sys.argv[2] == "1"
with path.open("rb") as source:
    report = json.load(source)
if report.get("format") != "cognivium.oidc-wall-clock-soak-report.v1":
    raise SystemExit("OIDC soak report format is invalid")
if report.get("passed") is not True or report.get("certified") is not expected_certified:
    raise SystemExit("OIDC soak report status does not match the requested tier")
if not isinstance(report.get("completed_cycles"), int) or report["completed_cycles"] < 1:
    raise SystemExit("OIDC soak did not complete a full failure/recovery cycle")
PY

sha256sum -- "${report}"
echo 'OIDC WALL-CLOCK FAILURE SOAK PASS: production daemon stale close, restart, recovery, rotation, resources and durable evidence'
