#!/usr/bin/env bash
set -euo pipefail
repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
cd "$repo_root"
source scripts/lib/gates.sh
require_gate_tools cargo rustc python3 git sha256sum mktemp mkdir date tee cut xargs
configure_native_gcc_14_2
test "$CC" = /usr/local/gcc-14.2.0/bin/gcc
test "$("$CC" -dumpfullversion)" = 14.2.0
test "$(rustc --version | cut -d' ' -f2)" = 1.98.1
export CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="${COGNIVIUM_REVIEW_CODEC_TARGET_DIR:-$repo_root/target/review-codec-gcc14}"
export TMPDIR="$repo_root/.tmp"
mkdir -p "$TMPDIR" "$CARGO_TARGET_DIR" target/verification/adr-0708
evidence="$(mktemp -d "$repo_root/target/verification/adr-0708/codec-gate.XXXXXXXX")"
finish() {
  local result=$?
  printf 'TERMINAL exit=%s %s\n' "$result" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" | tee -a "$evidence/stages.log"
}
trap finish EXIT
python3 - "$repo_root" "$evidence" <<'PY'
import json, pathlib, shutil, sys
root, out=map(pathlib.Path,sys.argv[1:])
manifest='''[package]
name = "cognivium-review-directory-codec-harness"
version = "0.0.0"
edition = "2024"
rust-version = "1.98.1"
publish = false
[workspace]
[dependencies]
cognivium-common = { path = COMMON_PATH }
[lib]
path = "lib.rs"
'''.replace('COMMON_PATH',json.dumps(str(root/'crates/common'),ensure_ascii=False))
(out/'Cargo.toml').write_text(manifest)
source=json.dumps(str(root/'src/engine/authority/review_directory/format.rs'),ensure_ascii=False)
(out/'lib.rs').write_text(f'#[path = {source}]\npub mod codec;\n')
(out/'build.sh').write_text('''#!/usr/bin/env bash
set -euo pipefail
source "$1/scripts/lib/cargo-artifacts.sh"
cognivium_cargo_artifact dev cognivium-review-directory-codec-harness cognivium_review_directory_codec_harness lib-test --manifest-path "$2/Cargo.toml" > "$2/program.path"
''')
shutil.copyfile(root/'Cargo.lock',out/'Cargo.lock')
PY
cargo metadata --offline --manifest-path "$evidence/Cargo.toml" --format-version=1 > "$evidence/metadata.json"
python3 - "$repo_root/Cargo.lock" "$evidence/Cargo.lock" <<'PY'
import pathlib,sys
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
original,isolated=[tomllib.loads(pathlib.Path(p).read_text())['package'] for p in sys.argv[1:]]
locked={(p['name'],p['version'],p.get('source'),p.get('checksum')) for p in original}
resolved=[p for p in isolated if p.get('source')]
if not all((p['name'],p['version'],p['source'],p.get('checksum')) in locked for p in resolved):
    raise SystemExit('isolated codec registry graph differs from the repository lock')
print(f'REVIEW CODEC LOCK PASS: {len(resolved)} exact repository registry entries')
PY
cargo fmt --manifest-path "$evidence/Cargo.toml" --all --check
git rev-parse HEAD 'HEAD^{tree}' > "$evidence/source.txt"
sha256sum "$CC" "$CXX" "$AR" "$RANLIB" "$repo_root/scripts/test-review-locator-codec.sh" \
  src/engine/authority/review_directory/format.rs \
  src/engine/authority/review_directory/format_tests.rs \
  src/engine/authority/review_directory/range.rs \
  src/engine/authority/review_directory/range_tests.rs \
  src/engine/authority/review_directory/golden_locator.hex \
  src/engine/authority/review_directory/golden_locator_key.txt "$evidence/Cargo.toml" "$evidence/Cargo.lock" \
  "$evidence/lib.rs" "$evidence/build.sh" scripts/lib/cargo-artifacts.sh \
  scripts/lib/cargo_artifact.py scripts/lib/gates.sh scripts/lib/capacity_guard.py Cargo.lock > "$evidence/inputs.sha256"
git ls-files -z crates/common | xargs -0 sha256sum > "$evidence/common.sha256"
stage() {
  local label="$1" result=0
  shift
  printf 'START %s %s\n' "$label" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" | tee -a "$evidence/stages.log"
  printf '%q ' "$@" > "$evidence/$label.command"
  printf '\n' >> "$evidence/$label.command"
  python3 scripts/lib/capacity_guard.py --path "$evidence" --path "$CARGO_TARGET_DIR" -- "$@" \
    2>&1 | tee "$evidence/$label.log" || result=$?
  printf 'END %s exit=%s %s\n' "$label" "$result" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" | tee -a "$evidence/stages.log"
  return "$result"
}
stage build bash "$evidence/build.sh" "$repo_root" "$evidence"
IFS= read -r program < "$evidence/program.path"
test -x "$program"
sha256sum "$program" > "$evidence/program.sha256"
stage format-l1 "$program" --test-threads=4
stage strict cargo clippy --locked --offline --manifest-path "$evidence/Cargo.toml" --all-targets -- -D warnings
sha256sum --check --quiet "$evidence/inputs.sha256" "$evidence/common.sha256" "$evidence/program.sha256"
printf 'REVIEW LOCATOR CODEC L1 PASS: %s\n' "$evidence"
