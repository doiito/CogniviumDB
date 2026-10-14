#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh
require_gate_tools basename cargo dirname findmnt git mkdir python3 realpath rustc sha256sum stat tr
configure_native_gcc_14_2

toolchain="${COGNIVIUM_OIDC_MIRI_TOOLCHAIN:-nightly-2026-09-03}"
root="${COGNIVIUM_OIDC_MIRI_ROOT:-${PWD}/target/oidc-miri}"
report="${COGNIVIUM_OIDC_MIRI_REPORT:-${root}/report.json}"
for evidence_path in "${root}" "${report}"; do
  if [[ "${evidence_path}" != /* || "${evidence_path}" == /tmp || \
        "${evidence_path}" == /tmp/* || "${evidence_path}" == /dev/shm || \
        "${evidence_path}" == /dev/shm/* ]]; then
    echo 'OIDC Miri evidence must use absolute persistent non-/tmp paths' >&2
    exit 2
  fi
done
if [[ -e "${report}" || -L "${report}" ]]; then
  echo "OIDC Miri report already exists: ${report}" >&2
  exit 2
fi
mkdir -p -- \
  "${root}/cache" \
  "${root}/ccache/tmp" \
  "${root}/target" \
  "$(dirname "${report}")"
root="$(realpath "${root}")"
report_parent="$(realpath "$(dirname "${report}")")"
report="${report_parent}/$(basename "${report}")"
for evidence_path in "${root}" "${report}"; do
  if [[ "${evidence_path}" == /tmp || "${evidence_path}" == /tmp/* || \
        "${evidence_path}" == /dev/shm || "${evidence_path}" == /dev/shm/* ]]; then
    echo "OIDC Miri evidence resolved onto temporary storage: ${evidence_path}" >&2
    exit 2
  fi
done
root_filesystem="$(findmnt --noheadings --output FSTYPE --target "${root}" | tr -d '[:space:]')"
report_filesystem="$(findmnt --noheadings --output FSTYPE --target "${report_parent}" | tr -d '[:space:]')"
case "${root_filesystem}:${report_filesystem}" in
  *tmpfs*|*ramfs*|:*|*:)
    echo "OIDC Miri evidence requires persistent filesystems (root=${root_filesystem:-unknown}, report=${report_filesystem:-unknown})" >&2
    exit 2
    ;;
esac
if [[ "$(stat -c %d "${root}")" != "$(stat -c %d "${report_parent}")" ]]; then
  echo 'OIDC Miri root and report must use the same persistent device' >&2
  exit 2
fi

verbose="$(rustc "+${toolchain}" -vV)"
if ! python3 - "${verbose}" <<'PY'
import sys

lines = set(sys.argv[1].splitlines())
expected = {
    "commit-hash: a69a63265cfd9e006d43137f98301b8d274ad4c9",
    "release: 1.100.0-nightly",
    "LLVM version: 23.1.1",
}
raise SystemExit(0 if expected <= lines else 1)
PY
then
  echo "OIDC Miri toolchain identity does not match the pinned nightly: ${toolchain}" >&2
  exit 2
fi

export XDG_CACHE_HOME="${root}/cache"
export CCACHE_DIR="${root}/ccache"
export CCACHE_TEMPDIR="${root}/ccache/tmp"
export CARGO_TARGET_DIR="${root}/target"
export MIRIFLAGS='-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check'

cargo "+${toolchain}" miri setup
cargo "+${toolchain}" miri test --locked -p cognivium-oidc-jwks --all-features --lib \
  fuzzing::tests::harnesses_reach_valid_and_adversarial_production_paths -- \
  --exact --test-threads=1
cargo "+${toolchain}" miri test --locked -p cognivium-oidc-jwks --all-features --lib \
  schedule::tests:: -- --test-threads=1

python3 - "${report}" "${toolchain}" "${verbose}" "${MIRIFLAGS}" <<'PY'
import json
import pathlib
import platform
import subprocess
import sys

report_path = pathlib.Path(sys.argv[1])
status = subprocess.run(
    ["git", "status", "--porcelain=v1", "--untracked-files=all"],
    check=True,
    capture_output=True,
    text=True,
).stdout.splitlines()
source_changes = [line for line in status if line[3:].strip() != ".gitignore"]
report = {
    "schema_version": 1,
    "test_name": "oidc_parser_and_schedule_miri",
    "status": "passed",
    "scope": "pure production parsers and freshness/backoff core; no network, filesystem, or cryptographic assembly",
    "source": {
        "commit": subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        "clean_except_caller_gitignore": not source_changes,
        "changes_except_caller_gitignore": source_changes,
    },
    "environment": {
        "architecture": platform.machine(),
        "toolchain": sys.argv[2],
        "rustc_verbose": sys.argv[3].splitlines(),
        "miri_flags": sys.argv[4].split(),
    },
    "tests": [
        {"filter": "fuzzing::tests::harnesses_reach_valid_and_adversarial_production_paths", "passed": 1},
        {"filter": "schedule::tests::", "passed": 2},
    ],
    "passed": 3,
    "failed": 0,
}
with report_path.open("x", encoding="utf-8", newline="\n") as output:
    json.dump(report, output, ensure_ascii=False, indent=2, sort_keys=True)
    output.write("\n")
PY

sha256sum "${report}"
echo 'OIDC MIRI PASS: production config/discovery/JWKS/cache harness and freshness/backoff core'
