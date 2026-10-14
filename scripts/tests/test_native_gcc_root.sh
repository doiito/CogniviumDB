#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh

native_gcc_machine_matches_host x86_64 x86_64-linux-gnu
native_gcc_machine_matches_host aarch64 aarch64-linux-gnu
if native_gcc_machine_matches_host x86_64 aarch64-linux-gnu \
    || native_gcc_machine_matches_host aarch64 x86_64-linux-gnu \
    || native_gcc_machine_matches_host riscv64 riscv64-linux-gnu; then
  echo 'native GCC host/target predicate accepted an unsupported pair' >&2
  exit 1
fi

readonly repo_root="$(pwd -P)"
readonly inherited_native_gcc_root="${COGNIVIUM_NATIVE_GCC_ROOT:-}"
readonly effective_native_gcc_root="${inherited_native_gcc_root:-/usr/local/gcc-14.2.0}"
mkdir -p "$repo_root/target/gate-tools"
fixture="$(mktemp -d "$repo_root/target/gate-tools/native-gcc-root.XXXXXXXX")"
case "$fixture" in
  "$repo_root"/target/gate-tools/native-gcc-root.*) ;;
  *) echo "unsafe native GCC fixture path: $fixture" >&2; exit 1 ;;
esac
cleanup() {
  rm -rf -- "$fixture"
}
trap cleanup EXIT

make_fake_root() {
  local root="$1" version="$2" gcc_machine="$3" gxx_machine="$4"
  mkdir -p "$root/bin"
  printf '%s\n' "$version" > "$root/version"
  printf '%s\n' "$gcc_machine" > "$root/gcc-machine"
  printf '%s\n' "$gxx_machine" > "$root/gxx-machine"
  printf '%s\n' \
    '#!/usr/bin/env bash' \
    'set -euo pipefail' \
    'root="$(cd -- "$(dirname -- "$0")/.." && pwd -P)"' \
    'case "${1:-}" in' \
    '  -dumpfullversion) cat "$root/version" ;;' \
    '  -dumpmachine)' \
    '    case "$(basename -- "$0")" in' \
    '      gcc) cat "$root/gcc-machine" ;;' \
    '      g++) cat "$root/gxx-machine" ;;' \
    '      *) exit 2 ;;' \
    '    esac' \
    '    ;;' \
    '  *) exit 2 ;;' \
    'esac' > "$root/bin/gcc"
  chmod 500 "$root/bin/gcc"
  cp "$root/bin/gcc" "$root/bin/g++"
}

assert_rejected() {
  local root="$1"
  if (COGNIVIUM_NATIVE_GCC_ROOT="$root" configure_native_gcc_14_2) \
      >/dev/null 2>&1; then
    echo "invalid native GCC root was accepted: $root" >&2
    exit 1
  fi
}

(
  unset CC CXX
  if [[ -n "$inherited_native_gcc_root" ]]; then
    export COGNIVIUM_NATIVE_GCC_ROOT="$inherited_native_gcc_root"
  else
    unset COGNIVIUM_NATIVE_GCC_ROOT
  fi
  configure_native_gcc_14_2
  test "$CC" = "$effective_native_gcc_root/bin/gcc"
  test "$CXX" = "$effective_native_gcc_root/bin/g++"
)

test "$(rg -F -c 'native_gcc_root="${COGNIVIUM_NATIVE_GCC_ROOT:-/usr/local/gcc-14.2.0}"' \
  scripts/lib/gates.sh)" = 1

valid_root="$fixture/valid root"
make_fake_root "$valid_root" 14.2.0 x86_64-linux-gnu x86_64-linux-gnu
(
  unset CC CXX
  COGNIVIUM_NATIVE_GCC_ROOT="$valid_root"
  export COGNIVIUM_NATIVE_GCC_ROOT
  configure_native_gcc_14_2
  test "$CC" = "$valid_root/bin/gcc"
  test "$CXX" = "$valid_root/bin/g++"
)

wrong_version="$fixture/wrong-version"
make_fake_root "$wrong_version" 14.1.0 x86_64-linux-gnu x86_64-linux-gnu
assert_rejected "$wrong_version"

wrong_target="$fixture/wrong-target"
make_fake_root "$wrong_target" 14.2.0 aarch64-linux-gnu aarch64-linux-gnu
assert_rejected "$wrong_target"

mismatched_target="$fixture/mismatched-target"
make_fake_root "$mismatched_target" 14.2.0 x86_64-linux-gnu x86_64-linux-musl
assert_rejected "$mismatched_target"

missing_cxx="$fixture/missing-cxx"
make_fake_root "$missing_cxx" 14.2.0 x86_64-linux-gnu x86_64-linux-gnu
rm -- "$missing_cxx/bin/g++"
assert_rejected "$missing_cxx"
assert_rejected relative/native-gcc

test "$(rg -c '^configure_native_gcc_14_2$' scripts/check-client-sdk.sh)" = 1
test "$(rg -c '^configure_native_gcc_14_2$' scripts/test-retention-control-clients.sh)" = 1

echo 'NATIVE GCC ROOT TEST PASS: effective, default and relocatable GCC 14.2.0 roots fail closed'
