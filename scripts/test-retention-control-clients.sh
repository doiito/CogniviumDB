#!/usr/bin/env bash
# Stable-batch integration gate, not a per-edit/component test command.
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/product-artifacts.sh
require_gate_tools bash cargo date find findmnt git go gzip java javac mkdir mktemp node python3 sha256sum sort tar tee xargs
umask 077
profile=production
if (( $# != 0 )); then
  if (( $# != 2 )) || [[ "$1" != --profile || ( "$2" != dev && "$2" != production ) ]]; then
    echo 'usage: test-retention-control-clients.sh [--profile production|dev]' >&2
    exit 2
  fi
  profile="$2"
fi
test -z "$(git status --porcelain)" || { echo 'Retention gate requires a clean frozen worktree' >&2; exit 1; }
repo_root="$(pwd -P)"
mkdir -p target/verification
evidence="$(mktemp -d "$repo_root/target/verification/retention-control.XXXXXXXX")"
echo "Retention control evidence: $evidence"
gate_complete=false
exec {diagnostics}>&2
finish() {
  local status=$?
  trap - EXIT
  if (( status == 0 )) && [[ "$gate_complete" != true ]]; then
    status=1
  fi
  printf 'TERMINAL exit=%s %s\n' "$status" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" | tee -a "$evidence/stages.log" >&"$diagnostics"
  exit "$status"
}
trap finish EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
filesystem="$(findmnt -n -T "$evidence" -o FSTYPE)"
if [[ -z "$filesystem" || "$filesystem" == tmpfs || "$filesystem" == ramfs ]]; then
  echo 'Retention gate requires persistent storage (not HDD certification)' >&2
  exit 1
fi
printf 'filesystem=%s\nbinary_profile=%s\nengine_profile=dev\n' "$filesystem" "$profile" > "$evidence/environment.txt"
export TMPDIR="$evidence/tmp" CARGO_BUILD_JOBS=2 CARGO_INCREMENTAL=0
export GOTOOLCHAIN=local GOFLAGS=-p=2
configure_native_gcc_14_2
export GOCACHE="$repo_root/target/client-sdk/go-cache"
export PYTHONDONTWRITEBYTECODE=1 PYTHONPYCACHEPREFIX="$evidence/python-cache"
export COGNIVIUM_TEST_EVIDENCE_DIR="$evidence/daemon-evidence"
mkdir -p "$TMPDIR" "$evidence/classes" "$COGNIVIUM_TEST_EVIDENCE_DIR"
git rev-parse HEAD > "$evidence/source.txt"
git ls-files -z | xargs -0 sha256sum > "$evidence/source-files.sha256"
for tool in cargo go java javac node python3; do
  sha256sum "$(command -v "$tool")"
done > "$evidence/tools.sha256"
cargo --version >> "$evidence/environment.txt"
go version >> "$evidence/environment.txt"
java -version >> "$evidence/environment.txt" 2>&1
node --version >> "$evidence/environment.txt"
python3 --version >> "$evidence/environment.txt"

stage() {
  local name="$1" status=0
  shift
  printf '%q ' "$@" > "$evidence/$name.command"
  printf '\n' >> "$evidence/$name.command"
  printf 'START %s %s\n' "$name" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" | tee -a "$evidence/stages.log"
  TIMEFORMAT=$'real %R\nuser %U\nsys %S'
  { time python3 scripts/lib/capacity_guard.py --path "$evidence" --path "${CARGO_TARGET_DIR:-target}" -- "$@"; } \
    > "$evidence/$name.stdout" 2> "$evidence/$name.stderr" || status=$?
  printf 'END %s exit=%s %s\n' "$name" "$status" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" | tee -a "$evidence/stages.log"
  if (( status != 0 )); then
    echo "Retention stage failed; inspect $evidence/$name.stderr" >&2
  fi
  return "$status"
}

stage engine-build cargo test --locked --offline -p cogniviumdb --lib --all-features --no-run --profile dev --message-format=json-render-diagnostics -j 2
engine="$(python3 scripts/lib/cargo_artifact.py cogniviumdb lib-test < "$evidence/engine-build.stdout")"
stage product-features ./scripts/check-publication-feature.sh
product_pair_mode="$(cognivium_product_pair_mode)"
if [[ "${product_pair_mode}" = sealed ]]; then
  stage sealed-binaries-verify bash -euo pipefail -c '
    source ./scripts/lib/product-artifacts.sh
    cognivium_product_executable COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd >/dev/null
    cognivium_product_executable COGNIVIUM_MCP_BIN COGNIVIUM_MCP_BIN_SHA256 production cognivium-mcp cognivium-mcp >/dev/null
  '
  daemon="$(cognivium_product_executable \
    COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
  mcp="$(cognivium_product_executable \
    COGNIVIUM_MCP_BIN COGNIVIUM_MCP_BIN_SHA256 production cognivium-mcp cognivium-mcp)"
else
  stage binaries-build cargo build --locked --offline -p cogniviumdb -p cognivium-mcp --bin cogniviumd --bin cognivium-mcp --profile "$profile" --message-format=json-render-diagnostics -j 2
  stage product-build-verify python3 scripts/lib/retention_control_gate.py product-build "$evidence/binaries-build.stdout" "$profile"
  daemon="$(python3 scripts/lib/cargo_artifact.py cogniviumd binary < "$evidence/binaries-build.stdout")"
  mcp="$(python3 scripts/lib/cargo_artifact.py cognivium-mcp binary < "$evidence/binaries-build.stdout")"
fi
for program in "$engine" "$daemon" "$mcp"; do
  test -x "$program"
done
sha256sum "$engine" "$daemon" "$mcp" > "$evidence/artifacts.sha256"
gzip -n -1 -c "$engine" > "$evidence/engine.gz"
gzip -n -1 -c "$daemon" > "$evidence/daemon.gz"
gzip -n -1 -c "$mcp" > "$evidence/mcp.gz"

for kind in read write switch scrub reclamation catch-up; do
  package="retention-$kind-live"
  if [[ "$kind" == read ]]; then package=retention-live; fi
  stage "go-$kind-build" bash -euo pipefail -c 'cd sdk/go; go build -o "$1/go-$2-live" "./cmd/$3"' _ "$evidence" "$kind" "$package"
  sha256sum "$evidence/go-$kind-live" >> "$evidence/artifacts.sha256"
done
stage java-build ./scripts/compile-java-sdk.sh "$evidence/classes"
git archive HEAD sdk/python sdk/typescript/package.json | tar -xf - -C "$evidence"
stage typescript-build sdk/typescript/node_modules/.bin/tsc --project sdk/typescript/tsconfig.test.json --outDir "$evidence/sdk/typescript/dist-tests"
find "$evidence/classes" "$evidence/sdk" -type f -print0 | sort -z | xargs -0 sha256sum > "$evidence/sdk-programs.sha256"
tar -czf "$evidence/sdk-programs.tgz" -C "$evidence" classes sdk

for kind in READ WRITE; do
  lower="${kind,,}"
  export "COGNIVIUM_RETENTION_${kind}_DAEMON=$daemon" "COGNIVIUM_RETENTION_${kind}_MCP=$mcp"
  export "COGNIVIUM_RETENTION_${kind}_GO=$evidence/go-$lower-live"
  export "COGNIVIUM_RETENTION_${kind}_JAVA=$(command -v java)" "COGNIVIUM_RETENTION_${kind}_JAVA_CLASSES=$evidence/classes"
  export "COGNIVIUM_RETENTION_${kind}_PYTHON=$(command -v python3)" "COGNIVIUM_RETENTION_${kind}_NODE=$(command -v node)"
  export "COGNIVIUM_RETENTION_${kind}_SDK_ROOT=$evidence/sdk"
done
export COGNIVIUM_RETENTION_BUILD_DAEMON="$daemon" COGNIVIUM_RETENTION_SWITCH_DAEMON="$daemon" COGNIVIUM_RETENTION_SWITCH_MCP="$mcp"
export COGNIVIUM_RETENTION_SCRUB_DAEMON="$daemon"
export COGNIVIUM_RETENTION_TERMINAL_DAEMON="$daemon"
export COGNIVIUM_RETENTION_CATCH_UP_DAEMON="$daemon"
export COGNIVIUM_RETENTION_CATCH_UP_MCP="$mcp"
export COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_DAEMON="$daemon" COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_SDK_ROOT="$evidence/sdk"
export COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_PYTHON="$(command -v python3)" COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_NODE="$(command -v node)"
export COGNIVIUM_RETENTION_TERMINAL_MCP="$mcp"
export COGNIVIUM_RETENTION_SCRUB_MCP="$mcp"
export COGNIVIUM_RETENTION_LANGUAGE_SCRUB_DAEMON="$daemon" COGNIVIUM_RETENTION_LANGUAGE_SCRUB_SDK_ROOT="$evidence/sdk"
export COGNIVIUM_RETENTION_LANGUAGE_SCRUB_PYTHON="$(command -v python3)" COGNIVIUM_RETENTION_LANGUAGE_SCRUB_NODE="$(command -v node)"
export COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_DAEMON="$daemon" COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_SDK_ROOT="$evidence/sdk"
export COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_PYTHON="$(command -v python3)" COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_NODE="$(command -v node)"
export COGNIVIUM_RETENTION_LANGUAGE_SWITCH_DAEMON="$daemon" COGNIVIUM_RETENTION_LANGUAGE_SWITCH_SDK_ROOT="$evidence/sdk"
export COGNIVIUM_RETENTION_LANGUAGE_SWITCH_PYTHON="$(command -v python3)" COGNIVIUM_RETENTION_LANGUAGE_SWITCH_NODE="$(command -v node)"
export COGNIVIUM_RETENTION_NATIVE_SWITCH_DAEMON="$daemon" COGNIVIUM_RETENTION_NATIVE_SWITCH_GO="$evidence/go-switch-live"
export COGNIVIUM_RETENTION_NATIVE_SWITCH_JAVA="$(command -v java)" COGNIVIUM_RETENTION_NATIVE_SWITCH_JAVA_CLASSES="$evidence/classes"
export COGNIVIUM_RETENTION_NATIVE_SCRUB_DAEMON="$daemon" COGNIVIUM_RETENTION_NATIVE_SCRUB_GO="$evidence/go-scrub-live"
export COGNIVIUM_RETENTION_NATIVE_SCRUB_JAVA="$(command -v java)" COGNIVIUM_RETENTION_NATIVE_SCRUB_JAVA_CLASSES="$evidence/classes"
export COGNIVIUM_RETENTION_NATIVE_TERMINAL_DAEMON="$daemon" COGNIVIUM_RETENTION_NATIVE_TERMINAL_GO="$evidence/go-reclamation-live"
export COGNIVIUM_RETENTION_NATIVE_TERMINAL_JAVA="$(command -v java)" COGNIVIUM_RETENTION_NATIVE_TERMINAL_JAVA_CLASSES="$evidence/classes"
export COGNIVIUM_RETENTION_NATIVE_CATCH_UP_DAEMON="$daemon" COGNIVIUM_RETENTION_NATIVE_CATCH_UP_GO="$evidence/go-catch-up-live"
export COGNIVIUM_RETENTION_NATIVE_CATCH_UP_JAVA="$(command -v java)" COGNIVIUM_RETENTION_NATIVE_CATCH_UP_JAVA_CLASSES="$evidence/classes"
sha256sum --check --quiet "$evidence/source-files.sha256" "$evidence/tools.sha256" "$evidence/artifacts.sha256" "$evidence/sdk-programs.sha256"
stage inventory "$engine" --list --ignored --format terse
stage inventory-verify python3 scripts/lib/retention_control_gate.py inventory "$evidence/inventory.stdout"
python3 scripts/lib/retention_control_gate.py list > "$evidence/cases.txt"
status=0
ordinal=0
while IFS= read -r name; do
  ordinal=$((ordinal+1))
  if stage "case-$ordinal" "$engine" "$name" --exact --ignored --nocapture; then
    if ! stage "result-$ordinal" python3 scripts/lib/retention_control_gate.py result "$name" "$evidence/case-$ordinal.stdout"; then status=1; fi
  else
    child_status=$?
    if (( child_status == 75 )); then exit 75; fi
    status=1
  fi
done < "$evidence/cases.txt"
test "$ordinal" = 26
sha256sum --check --quiet "$evidence/source-files.sha256" "$evidence/tools.sha256" "$evidence/artifacts.sha256" "$evidence/sdk-programs.sha256"
test "$(git rev-parse HEAD)" = "$(< "$evidence/source.txt")"
test -z "$(git status --porcelain)"
sha256sum "$evidence/engine.gz" "$evidence/daemon.gz" "$evidence/mcp.gz" "$evidence/sdk-programs.tgz" "$evidence/cases.txt" > "$evidence/archives.sha256"
if (( status != 0 )); then exit "$status"; fi
echo "RETENTION CONTROL CLIENTS PASS: 26 exact contracts, binary profile=$profile; not full L3/N certification"
gate_complete=true
