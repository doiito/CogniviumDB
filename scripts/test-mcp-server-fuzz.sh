#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh
require_gate_tools basename cargo cp dirname find findmnt git mkdir python3 realpath rustc sha256sum stat tail tr uname
configure_native_gcc_14_2

: "${COGNIVIUM_MCP_FUZZ_ROOT:?set a new run root on persistent storage}"
: "${COGNIVIUM_MCP_FUZZ_REPORT:?set a new report path on persistent storage}"

runs="${COGNIVIUM_MCP_FUZZ_RUNS:-1000000}"
seed="${COGNIVIUM_MCP_FUZZ_SEED:-20260930}"
rss_limit_mb="${COGNIVIUM_MCP_FUZZ_RSS_LIMIT_MB:-2048}"
detect_leaks="${COGNIVIUM_MCP_FUZZ_DETECT_LEAKS:-1}"
toolchain="${COGNIVIUM_MCP_FUZZ_TOOLCHAIN:-nightly}"
tool_root="${COGNIVIUM_CARGO_FUZZ_ROOT:-target/fuzz-tools}"
allow_dirty="${COGNIVIUM_MCP_FUZZ_ALLOW_DIRTY:-0}"
suite="${COGNIVIUM_FUZZ_SUITE:-mcp}"

case "${suite}" in
  mcp)
    targets=(mcp-framing mcp-json-validation)
    maximum_input_bytes=4096
    report_test_name=mcp_coverage_guided_fuzz
    ;;
  authorization)
    targets=(auth-token-parsing oidc-config-discovery oidc-jwks-cache)
    maximum_input_bytes=1048576
    report_test_name=authorization_parser_coverage_guided_fuzz
    ;;
  tls)
    targets=(tls-config-material tls-x509-revocation)
    maximum_input_bytes=1048576
    report_test_name=inbound_tls_parser_coverage_guided_fuzz
    ;;
  *)
    echo "unsupported fuzz suite: ${suite}" >&2
    exit 2
    ;;
esac

for numeric in "${runs}" "${seed}" "${rss_limit_mb}"; do
  if [[ ! "${numeric}" =~ ^[1-9][0-9]*$ ]]; then
    echo "fuzz numeric controls must be positive base-10 integers: ${numeric}" >&2
    exit 2
  fi
done
if ! python3 - "${runs}" "${seed}" "${rss_limit_mb}" <<'PY'
import sys

runs, seed, rss_limit = map(int, sys.argv[1:])
valid = 1 <= runs <= 1_000_000_000_000 and 1 <= seed < 2**31 - 1 and 1 <= rss_limit <= 1_000_000
raise SystemExit(0 if valid else 1)
PY
then
  echo 'fuzz controls exceed their supported numeric ranges' >&2
  exit 2
fi
if [[ "${detect_leaks}" != "0" && "${detect_leaks}" != "1" ]]; then
  echo 'COGNIVIUM_MCP_FUZZ_DETECT_LEAKS must be 0 or 1' >&2
  exit 2
fi

reject_temporary_path() {
  local candidate="$1"
  case "${candidate}" in
    /tmp|/tmp/*|/dev/shm|/dev/shm/*)
      echo "coverage fuzz evidence must use persistent storage: ${candidate}" >&2
      exit 2
      ;;
  esac
}

resolve_new_path() {
  local candidate="$1"
  local parent
  if [[ -e "${candidate}" || -L "${candidate}" ]]; then
    echo "coverage fuzz output already exists: ${candidate}" >&2
    exit 2
  fi
  mkdir -p "$(dirname "${candidate}")"
  parent="$(realpath "$(dirname "${candidate}")")"
  reject_temporary_path "${parent}"
  printf '%s/%s\n' "${parent}" "$(basename "${candidate}")"
}

run_root="$(resolve_new_path "${COGNIVIUM_MCP_FUZZ_ROOT}")"
report="$(resolve_new_path "${COGNIVIUM_MCP_FUZZ_REPORT}")"
run_parent="$(dirname "${run_root}")"
report_parent="$(dirname "${report}")"

run_filesystem="$(findmnt --noheadings --output FSTYPE --target "${run_parent}" | tr -d '[:space:]')"
report_filesystem="$(findmnt --noheadings --output FSTYPE --target "${report_parent}" | tr -d '[:space:]')"
case "${run_filesystem}" in
  ''|tmpfs|ramfs)
    echo "coverage fuzz run root is not on an accepted persistent filesystem: ${run_filesystem:-unknown}" >&2
    exit 2
    ;;
esac
case "${report_filesystem}" in
  ''|tmpfs|ramfs)
    echo "coverage fuzz report is not on an accepted persistent filesystem: ${report_filesystem:-unknown}" >&2
    exit 2
    ;;
esac
if [[ "$(stat -c %d "${run_parent}")" != "$(stat -c %d "${report_parent}")" ]]; then
  echo 'coverage fuzz run root and report must use the same persistent device' >&2
  exit 2
fi
if [[ ! -r /proc/self/status ]]; then
  echo 'coverage fuzz resource evidence requires Linux procfs' >&2
  exit 2
fi

source_changes="$(git status --porcelain=v1 --untracked-files=all \
  | python3 -c 'import sys; print("".join(line for line in sys.stdin if line[3:].strip() != ".gitignore"), end="")')"
if [[ -n "${source_changes}" && "${allow_dirty}" != "1" ]]; then
  echo 'coverage fuzz certification requires a clean source tree except the caller-owned .gitignore' >&2
  printf '%s' "${source_changes}" >&2
  exit 2
fi
source_commit="$(git rev-parse HEAD)"
source_tree="$(git rev-parse 'HEAD^{tree}')"

tool_root="$(realpath -m "${tool_root}")"
export PATH="${tool_root}/bin:${PATH}"
if [[ ! -x "${tool_root}/bin/cargo-fuzz" ]]; then
  echo "cargo-fuzz 0.13.2 is required at ${tool_root}/bin/cargo-fuzz" >&2
  exit 127
fi
cargo_fuzz_version="$(cargo fuzz --version)"
if [[ "${cargo_fuzz_version}" != 'cargo-fuzz 0.13.2' ]]; then
  echo "unexpected cargo-fuzz version: ${cargo_fuzz_version}" >&2
  exit 2
fi
nightly_verbose="$(rustc "+${toolchain}" -vV)"
if ! printf '%s\n' "${nightly_verbose}" | python3 -c '
import sys
lines = set(sys.stdin.read().splitlines())
expected = {
    "commit-hash: a69a63265cfd9e006d43137f98301b8d274ad4c9",
    "release: 1.100.0-nightly",
    "LLVM version: 23.1.1",
}
raise SystemExit(0 if expected <= lines else 1)
'; then
  echo "Rust fuzz toolchain identity does not match the pinned nightly: ${toolchain}" >&2
  exit 2
fi

mkdir "${run_root}"
mkdir "${run_root}/build"
mkdir "${run_root}/targets"

run_target() {
  local target="$1"
  local target_seed="$2"
  local target_root="${run_root}/targets/${target}"
  local corpus="${target_root}/corpus"
  local artifacts="${target_root}/artifacts"
  local log="${target_root}/libfuzzer.log"
  local timing="${target_root}/time.txt"

  mkdir -p "${corpus}" "${artifacts}"
  cp -a "fuzz/corpus/${target}/." "${corpus}/"

  if ! python3 - "${timing}" "${log}" "${run_root}/build" "${detect_leaks}" \
    cargo "+${toolchain}" fuzz run "${target}" "${corpus}" --sanitizer address -- \
      "-runs=${runs}" \
      "-max_len=${maximum_input_bytes}" \
      -timeout=5 \
      "-rss_limit_mb=${rss_limit_mb}" \
      "-seed=${target_seed}" \
      -print_final_stats=1 \
      "-artifact_prefix=${artifacts}/" <<'PY'
import json
import os
import pathlib
import subprocess
import sys
import time

timing_path = pathlib.Path(sys.argv[1])
log_path = pathlib.Path(sys.argv[2])
target_dir = sys.argv[3]
detect_leaks = sys.argv[4]
command = sys.argv[5:]
environment = os.environ.copy()
environment["CARGO_TARGET_DIR"] = target_dir
environment["ASAN_OPTIONS"] = f"detect_leaks={detect_leaks}"
ccache_dir = pathlib.Path(target_dir) / "ccache"
ccache_temp = ccache_dir / "tmp"
ccache_temp.mkdir(parents=True, exist_ok=True)
environment["CCACHE_DIR"] = str(ccache_dir)
environment["CCACHE_TEMPDIR"] = str(ccache_temp)


def process_tree(root):
    pending = [root]
    seen = set()
    while pending:
        process = pending.pop()
        if process in seen:
            continue
        seen.add(process)
        children = pathlib.Path(f"/proc/{process}/task/{process}/children")
        try:
            pending.extend(int(value) for value in children.read_text().split())
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            pass
    return seen


def resident_kib(processes):
    total = 0
    for process in processes:
        try:
            for line in pathlib.Path(f"/proc/{process}/status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    total += int(line.split()[1])
                    break
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            pass
    return total


started = time.monotonic()
peak_tree_rss_kib = 0
with log_path.open("xb") as log:
    child = subprocess.Popen(
        command,
        stdin=subprocess.DEVNULL,
        stdout=log,
        stderr=subprocess.STDOUT,
        env=environment,
    )
    while child.poll() is None:
        peak_tree_rss_kib = max(peak_tree_rss_kib, resident_kib(process_tree(child.pid)))
        time.sleep(0.01)
    return_code = child.returncode
elapsed_seconds = time.monotonic() - started
with timing_path.open("x", encoding="utf-8", newline="\n") as output:
    json.dump(
        {
            "elapsed_seconds": elapsed_seconds,
            "exit_code": return_code,
            "peak_process_tree_rss_kib": peak_tree_rss_kib,
            "poll_interval_ms": 10,
        },
        output,
        indent=2,
        sort_keys=True,
    )
    output.write("\n")
raise SystemExit(return_code if return_code >= 0 else 128 - return_code)
PY
  then
    echo "coverage fuzz target failed: ${target}" >&2
    tail -n 160 "${log}" >&2 || true
    exit 1
  fi

  if [[ -n "$(find "${artifacts}" -type f -print -quit)" ]]; then
    echo "coverage fuzz target emitted a failure artifact: ${target}" >&2
    find "${artifacts}" -maxdepth 1 -type f -print >&2
    exit 1
  fi
  if ! python3 - "${log}" "${runs}" <<'PY'
import pathlib
import re
import sys

text = pathlib.Path(sys.argv[1]).read_text(encoding="utf-8", errors="replace")
expected = int(sys.argv[2])
done = list(re.finditer(r"(?m)^#(\d+)\s+DONE\s+.*?\bcov:\s*(\d+)\b.*?\bft:\s*(\d+)\b", text))
if not done:
    raise SystemExit("instrumented libFuzzer DONE line with coverage counters is missing")
executions, coverage, features = map(int, done[-1].groups())
if executions != expected or coverage <= 0 or features <= 0:
    raise SystemExit(
        f"invalid libFuzzer completion: executions={executions} coverage={coverage} features={features}"
    )
PY
  then
    echo "coverage fuzz target did not prove coverage-guided completion: ${target}" >&2
    tail -n 160 "${log}" >&2 || true
    exit 1
  fi
}

for index in "${!targets[@]}"; do
  run_target "${targets[index]}" "$((seed + index))"
done

export COGNIVIUM_MCP_FUZZ_REPORT_PATH="${report}"
export COGNIVIUM_MCP_FUZZ_RUN_ROOT_PATH="${run_root}"
export COGNIVIUM_MCP_FUZZ_RUNS_VALUE="${runs}"
export COGNIVIUM_MCP_FUZZ_SEED_VALUE="${seed}"
export COGNIVIUM_MCP_FUZZ_RSS_LIMIT_VALUE="${rss_limit_mb}"
export COGNIVIUM_MCP_FUZZ_DETECT_LEAKS_VALUE="${detect_leaks}"
export COGNIVIUM_MCP_FUZZ_TOOLCHAIN_VALUE="${toolchain}"
export COGNIVIUM_MCP_FUZZ_CARGO_FUZZ_VERSION="${cargo_fuzz_version}"
export COGNIVIUM_MCP_FUZZ_NIGHTLY_VERBOSE="${nightly_verbose}"
export COGNIVIUM_MCP_FUZZ_FILESYSTEM="${run_filesystem}"
export COGNIVIUM_MCP_FUZZ_ALLOW_DIRTY_VALUE="${allow_dirty}"
export COGNIVIUM_FUZZ_TARGETS_VALUE="${targets[*]}"
export COGNIVIUM_FUZZ_MAXIMUM_INPUT_BYTES_VALUE="${maximum_input_bytes}"
export COGNIVIUM_FUZZ_REPORT_TEST_NAME_VALUE="${report_test_name}"
export COGNIVIUM_FUZZ_SOURCE_COMMIT_VALUE="${source_commit}"
export COGNIVIUM_FUZZ_SOURCE_TREE_VALUE="${source_tree}"

python3 - <<'PY'
import hashlib
import json
import os
import pathlib
import platform
import re
import shlex
import subprocess

root = pathlib.Path(os.environ["COGNIVIUM_MCP_FUZZ_RUN_ROOT_PATH"])
report_path = pathlib.Path(os.environ["COGNIVIUM_MCP_FUZZ_REPORT_PATH"])
runs = int(os.environ["COGNIVIUM_MCP_FUZZ_RUNS_VALUE"])
seed = int(os.environ["COGNIVIUM_MCP_FUZZ_SEED_VALUE"])


def sha256_file(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def corpus_summary(path):
    digest = hashlib.sha256()
    files = sorted(item for item in path.rglob("*") if item.is_file())
    total_bytes = 0
    for item in files:
        relative = item.relative_to(path).as_posix().encode("utf-8")
        payload = item.read_bytes()
        total_bytes += len(payload)
        digest.update(len(relative).to_bytes(8, "little"))
        digest.update(relative)
        digest.update(len(payload).to_bytes(8, "little"))
        digest.update(payload)
    return {"files": len(files), "bytes": total_bytes, "sha256": digest.hexdigest()}


def parse_target(name, target_seed):
    target_root = root / "targets" / name
    log_path = target_root / "libfuzzer.log"
    time_path = target_root / "time.txt"
    text = log_path.read_text(encoding="utf-8", errors="replace")
    done = list(re.finditer(r"(?m)^#(\d+)\s+DONE\s+(.*)$", text))
    if not done:
        raise RuntimeError(f"missing instrumented DONE status for {name}")
    executions, fields = done[-1].groups()
    corpus = re.search(r"\bcorp:\s*(\d+)/([^\s]+)", fields)
    coverage = re.search(r"\bcov:\s*(\d+)", fields)
    features = re.search(r"\bft:\s*(\d+)", fields)
    if not corpus or not coverage or not features:
        raise RuntimeError(f"incomplete instrumented DONE status for {name}")
    corpus_files, corpus_bytes = corpus.groups()
    timing = json.loads(time_path.read_text(encoding="utf-8"))
    if timing.get("exit_code") != 0 or timing.get("peak_process_tree_rss_kib", 0) <= 0:
        raise RuntimeError(f"missing resource evidence for {name}")
    if timing["peak_process_tree_rss_kib"] > int(os.environ["COGNIVIUM_MCP_FUZZ_RSS_LIMIT_VALUE"]) * 1024:
        raise RuntimeError(f"sampled process tree exceeded RSS policy for {name}")
    host = next(
        line.removeprefix("host: ")
        for line in os.environ["COGNIVIUM_MCP_FUZZ_NIGHTLY_VERBOSE"].splitlines()
        if line.startswith("host: ")
    )
    executable = root / "build" / host / "release" / name
    if not executable.is_file() or not os.access(executable, os.X_OK):
        raise RuntimeError(f"instrumented executable is missing for {name}")
    launched = [
        pathlib.Path(shlex.split(command)[0]).resolve()
        for command in re.findall(r"(?m)^\s*Running `([^`]+)`$", text)
    ]
    if executable.resolve() not in launched:
        raise RuntimeError(f"Cargo execution did not bind the expected executable for {name}")
    artifact_files = sorted(
        item for item in (target_root / "artifacts").rglob("*") if item.is_file()
    )
    if artifact_files:
        raise RuntimeError(f"unexpected artifacts for {name}")
    committed = corpus_summary(pathlib.Path("fuzz/corpus") / name)
    final = corpus_summary(target_root / "corpus")
    return {
        "name": name,
        "executable_sha256": sha256_file(executable),
        "seed": target_seed,
        "executions": int(executions),
        "coverage_edges": int(coverage.group(1)),
        "coverage_features": int(features.group(1)),
        "libfuzzer_reported_corpus_files": int(corpus_files),
        "libfuzzer_reported_corpus_bytes": corpus_bytes,
        "committed_seed_corpus": committed,
        "final_corpus": final,
        "peak_process_tree_resident_kib": timing["peak_process_tree_rss_kib"],
        "elapsed_seconds": timing["elapsed_seconds"],
        "rss_poll_interval_ms": timing["poll_interval_ms"],
        "failure_artifacts": [],
        "log_sha256": sha256_file(log_path),
        "time_report_sha256": sha256_file(time_path),
    }


status = subprocess.run(
    ["git", "status", "--porcelain=v1", "--untracked-files=all"],
    check=True,
    capture_output=True,
    text=True,
).stdout.splitlines()
source_changes = [line for line in status if line[3:].strip() != ".gitignore"]
commit = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
if commit != os.environ["COGNIVIUM_FUZZ_SOURCE_COMMIT_VALUE"] or tree != os.environ["COGNIVIUM_FUZZ_SOURCE_TREE_VALUE"]:
    raise RuntimeError("frozen source identity changed during fuzz campaign")
if source_changes and os.environ["COGNIVIUM_MCP_FUZZ_ALLOW_DIRTY_VALUE"] != "1":
    raise RuntimeError("frozen source acquired changes during fuzz campaign")
target_names = os.environ["COGNIVIUM_FUZZ_TARGETS_VALUE"].split()
targets = [parse_target(name, seed + index) for index, name in enumerate(target_names)]
report = {
    "schema_version": 1,
    "test_name": os.environ["COGNIVIUM_FUZZ_REPORT_TEST_NAME_VALUE"],
    "status": "passed",
    "scope": "finite single-native campaign; not long-duration or dual-native certification by itself",
    "source": {
        "commit": commit,
        "tree": tree,
        "clean_except_caller_gitignore": not source_changes,
        "changes_except_caller_gitignore": source_changes,
        "caller_gitignore_present": any(line[3:].strip() == ".gitignore" for line in status),
        "dirty_override": os.environ["COGNIVIUM_MCP_FUZZ_ALLOW_DIRTY_VALUE"] == "1",
    },
    "environment": {
        "architecture": platform.machine(),
        "platform": platform.platform(),
        "filesystem": os.environ["COGNIVIUM_MCP_FUZZ_FILESYSTEM"],
        "run_root": str(root),
        "cargo_fuzz": os.environ["COGNIVIUM_MCP_FUZZ_CARGO_FUZZ_VERSION"],
        "fuzz_toolchain": os.environ["COGNIVIUM_MCP_FUZZ_TOOLCHAIN_VALUE"],
        "rustc_verbose": os.environ["COGNIVIUM_MCP_FUZZ_NIGHTLY_VERBOSE"].splitlines(),
    },
    "parameters": {
        "runs_per_target": runs,
        "maximum_input_bytes": int(os.environ["COGNIVIUM_FUZZ_MAXIMUM_INPUT_BYTES_VALUE"]),
        "timeout_seconds": 5,
        "rss_limit_mb": int(os.environ["COGNIVIUM_MCP_FUZZ_RSS_LIMIT_VALUE"]),
        "sanitizer": "address",
        "leak_detection": os.environ["COGNIVIUM_MCP_FUZZ_DETECT_LEAKS_VALUE"] == "1",
    },
    "targets": targets,
    "total_executions": sum(target["executions"] for target in targets),
    "failure_artifact_count": 0,
    "fuzz_lock_sha256": sha256_file(pathlib.Path("fuzz/Cargo.lock")),
}
with report_path.open("x", encoding="utf-8", newline="\n") as output:
    json.dump(report, output, ensure_ascii=False, indent=2, sort_keys=True)
    output.write("\n")
PY

sha256sum "${report}"
echo "${suite} FUZZ PASS: $((runs * ${#targets[@]})) instrumented executions, zero failure artifacts"
