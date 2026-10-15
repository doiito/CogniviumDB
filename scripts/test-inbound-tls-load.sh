#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh

require_gate_tools cargo git mkdir mktemp python3 realpath rm sha256sum stat uname
configure_native_gcc_14_2
./scripts/check-rust-toolchain.sh

certify="${COGNIVIUM_TLS_LOAD_CERTIFY:-1}"
accepted_per_stage="${COGNIVIUM_TLS_LOAD_ACCEPTED_PER_STAGE:-10000}"
if [[ "${certify}" != 0 && "${certify}" != 1 ]]; then
  echo 'COGNIVIUM_TLS_LOAD_CERTIFY must be exactly 0 or 1' >&2
  exit 2
fi
if [[ ! "${accepted_per_stage}" =~ ^[0-9]+$ ]] \
    || (( accepted_per_stage < 32 || accepted_per_stage > 10000 )); then
  echo 'accepted connections per stage must be in 32..=10000' >&2
  exit 2
fi
if (( certify == 1 && accepted_per_stage != 10000 )); then
  echo 'certification requires exactly 10000 accepted connections per stage' >&2
  exit 2
fi
case "$(uname -m)" in
  x86_64|aarch64) ;;
  *) echo 'inbound TLS load gate requires native x86-64 or ARM64 Linux' >&2; exit 2 ;;
esac

source_revision="$(git rev-parse --verify HEAD)"
source_tree="$(git rev-parse --verify 'HEAD^{tree}')"
source_status="$(git status --porcelain=v1 --untracked-files=all)"
source_dirty=0
if [[ -n "${source_status}" ]]; then
  source_dirty=1
fi
if (( certify == 1 && source_dirty == 1 )); then
  echo 'inbound TLS load certification requires a clean source checkout' >&2
  exit 2
fi

parent="${COGNIVIUM_TLS_LOAD_PARENT:-${PWD}/target/inbound-tls-load}"
if [[ "${parent}" != /* || "${parent}" == /tmp || "${parent}" == /tmp/* \
    || "${parent}" == /dev/shm || "${parent}" == /dev/shm/* ]]; then
  echo 'inbound TLS load parent must be an absolute non-temporary path' >&2
  exit 2
fi
mkdir -p -- "${parent}"
parent="$(realpath -e -- "${parent}")"
filesystem="$(stat -f --format=%T -- "${parent}")"
if [[ "${filesystem}" == tmpfs || "${filesystem}" == ramfs ]]; then
  echo 'inbound TLS load evidence requires persistent storage' >&2
  exit 2
fi

if [[ -n "${COGNIVIUM_TLS_LOAD_ROOT:-}" ]]; then
  root="${COGNIVIUM_TLS_LOAD_ROOT}"
  if [[ "${root}" != /* || -L "${root}" ]]; then
    echo 'explicit inbound TLS load root must be an absolute non-link path' >&2
    exit 2
  fi
  mkdir -- "${root}"
else
  root="$(mktemp -d --tmpdir="${parent}" 'run.XXXXXXXX')"
fi
root="$(realpath -e -- "${root}")"
report="${root}/report/FINAL.json"

build_stream="$(mktemp --tmpdir="${parent}" 'build.XXXXXXXX.jsonl')"
cleanup_build_stream() {
  rm -f -- "${build_stream}"
}
trap cleanup_build_stream EXIT
if ! cargo test --no-run --locked --offline -p cogniviumdb --profile production \
    --test inbound_tls_load --message-format=json-render-diagnostics >"${build_stream}"; then
  echo "inbound TLS load production build failed; Cargo stream retained at ${build_stream}" >&2
  trap - EXIT
  exit 1
fi
daemon_binary="$(python3 ./scripts/lib/cargo_artifact.py \
  cogniviumd binary <"${build_stream}")"
test_binary="$(python3 ./scripts/lib/cargo_artifact.py \
  inbound_tls_load integration-test <"${build_stream}")"
for artifact in "${daemon_binary}" "${test_binary}"; do
  if [[ ! -f "${artifact}" || ! -x "${artifact}" ]]; then
    echo 'inbound TLS load build selected a missing executable artifact' >&2
    exit 1
  fi
done
sha256sum -- "${daemon_binary}" "${test_binary}"
cleanup_build_stream
trap - EXIT

printf 'Inbound TLS load root: %s\n' "${root}"
printf 'Inbound TLS load source: revision=%s tree=%s filesystem=%s certify=%s accepted_per_stage=%s\n' \
  "${source_revision}" "${source_tree}" "${filesystem}" "${certify}" "${accepted_per_stage}"

COGNIVIUMD_BIN="${daemon_binary}" \
COGNIVIUM_TLS_LOAD_ROOT="${root}" \
COGNIVIUM_TLS_LOAD_REPORT="${report}" \
COGNIVIUM_TLS_LOAD_CERTIFY="${certify}" \
COGNIVIUM_TLS_LOAD_ACCEPTED_PER_STAGE="${accepted_per_stage}" \
COGNIVIUM_TLS_LOAD_SOURCE_REVISION="${source_revision}" \
COGNIVIUM_TLS_LOAD_SOURCE_TREE="${source_tree}" \
COGNIVIUM_TLS_LOAD_SOURCE_DIRTY="${source_dirty}" \
"${test_binary}" --ignored --exact production_inbound_tls_connection_load_gate \
  --test-threads=1 --nocapture

python3 - "${report}" "${certify}" "${accepted_per_stage}" <<'PY'
import json
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
expected_certified = sys.argv[2] == "1"
expected_accepted = int(sys.argv[3])
with path.open("rb") as source:
    report = json.load(source)
if report.get("format") != "cognivium.inbound-tls-load-report.v1":
    raise SystemExit("inbound TLS load report format is invalid")
if report.get("passed") is not True or report.get("certified") is not expected_certified:
    raise SystemExit("inbound TLS load report status is invalid")
stages = report.get("outcome", {}).get("stages", [])
expected_names = [
    "silent_client_hello",
    "malformed_tls",
    "untrusted_client_certificate",
    "authenticated_idle",
]
if [stage.get("name") for stage in stages] != expected_names:
    raise SystemExit("inbound TLS load stages are incomplete or reordered")
if any(stage.get("daemonAccepted", 0) < expected_accepted for stage in stages):
    raise SystemExit("inbound TLS load stage did not reach the accepted connection target")
PY

sha256sum -- "${report}"
echo 'INBOUND TLS LOAD PASS: lifetime admission, per-IP fairness, metric conservation, resources and recovery'
