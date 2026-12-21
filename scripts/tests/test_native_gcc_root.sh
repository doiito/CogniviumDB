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
case "$(uname -m)" in
  x86_64) readonly expected_linker_variable=CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER ;;
  aarch64) readonly expected_linker_variable=CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER ;;
  *) echo 'unsupported native GCC test host' >&2; exit 1 ;;
esac
readonly host_target="$(uname -m)-linux-gnu"
readonly cc_environment="CC_$(uname -m)_unknown_linux_gnu"
case "$(uname -m)" in
  x86_64) readonly other_target=aarch64-linux-gnu ;;
  aarch64) readonly other_target=x86_64-linux-gnu ;;
esac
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
  cp "$root/bin/gcc" "$root/bin/gcc-ar"
  cp "$root/bin/gcc" "$root/bin/gcc-ranlib"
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
  test "$AR" = "$effective_native_gcc_root/bin/gcc-ar"
  test "$RANLIB" = "$effective_native_gcc_root/bin/gcc-ranlib"
  test "${!expected_linker_variable}" = "$effective_native_gcc_root/bin/gcc"
)

test "$(rg -F -c 'native_gcc_root="${COGNIVIUM_NATIVE_GCC_ROOT:-/usr/local/gcc-14.2.0}"' \
  scripts/lib/gates.sh)" = 1

valid_root="$fixture/valid root"
make_fake_root "$valid_root" 14.2.0 "$host_target" "$host_target"
(
  export CC=/usr/bin/gcc CXX=/usr/bin/g++ AR=/usr/bin/ar RANLIB=/usr/bin/ranlib
  export HOST_CC=/usr/bin/gcc HOST_CXX=/usr/bin/g++ HOST_AR=/usr/bin/ar
  export "$expected_linker_variable=/usr/bin/gcc"
  export "$cc_environment=/usr/bin/gcc"
  COGNIVIUM_NATIVE_GCC_ROOT="$valid_root"
  export COGNIVIUM_NATIVE_GCC_ROOT
  configure_native_gcc_14_2 > "$fixture/stdout" 2> "$fixture/stderr"
  test ! -s "$fixture/stdout"
  rg -F -q "RUST_LINKER=$valid_root/bin/gcc VERSION=14.2.0 TARGET=$host_target" "$fixture/stderr"
  test "$CC" = "$valid_root/bin/gcc"
  test "$CXX" = "$valid_root/bin/g++"
  test "$AR" = "$valid_root/bin/gcc-ar"
  test "$RANLIB" = "$valid_root/bin/gcc-ranlib"
  test "$HOST_CC" = "$CC"
  test "$HOST_CXX" = "$CXX"
  test "$HOST_AR" = "$AR"
  test "${!expected_linker_variable}" = "$valid_root/bin/gcc"
  test "${!cc_environment}" = "$valid_root/bin/gcc"
)

for flag_environment in RUSTFLAGS CARGO_ENCODED_RUSTFLAGS CARGO_BUILD_RUSTFLAGS \
    "CARGO_TARGET_$(uname -m | tr '[:lower:]' '[:upper:]')_UNKNOWN_LINUX_GNU_RUSTFLAGS"; do
  if (export "$flag_environment=-Clinker=/usr/bin/gcc"; configure_native_gcc_14_2) \
      > "$fixture/flags.stdout" 2> "$fixture/flags.stderr"; then
    echo "native GCC accepted a linker override from $flag_environment" >&2
    exit 1
  fi
  rg -F -q "must not be overridden through $flag_environment" "$fixture/flags.stderr"
done

wrong_version="$fixture/wrong-version"
make_fake_root "$wrong_version" 14.1.0 "$host_target" "$host_target"
assert_rejected "$wrong_version"

wrong_target="$fixture/wrong-target"
make_fake_root "$wrong_target" 14.2.0 "$other_target" "$other_target"
assert_rejected "$wrong_target"

mismatched_target="$fixture/mismatched-target"
make_fake_root "$mismatched_target" 14.2.0 "$host_target" "$other_target"
assert_rejected "$mismatched_target"

missing_cxx="$fixture/missing-cxx"
make_fake_root "$missing_cxx" 14.2.0 "$host_target" "$host_target"
rm -- "$missing_cxx/bin/g++"
assert_rejected "$missing_cxx"

missing_ar="$fixture/missing-ar"
make_fake_root "$missing_ar" 14.2.0 "$host_target" "$host_target"
rm -- "$missing_ar/bin/gcc-ar"
assert_rejected "$missing_ar"

missing_ranlib="$fixture/missing-ranlib"
make_fake_root "$missing_ranlib" 14.2.0 "$host_target" "$host_target"
rm -- "$missing_ranlib/bin/gcc-ranlib"
assert_rejected "$missing_ranlib"
assert_rejected relative/native-gcc
assert_rejected "$valid_root"$'\n'
assert_rejected "$valid_root"$'\r'

# Exercise real entrypoints with a broken compiler root; Cargo must never run.
(
  cargo() { touch "$fixture/cargo-called"; return 99; }
  export -f cargo
  export fixture COGNIVIUM_NATIVE_GCC_ROOT="$wrong_version"
  for entrypoint in scripts/verify.sh scripts/check-client-abi.sh scripts/test-gate-tools.sh \
      scripts/test-publication-faults.sh scripts/test-wal-legacy-writer.sh; do
    status=0
    bash "$entrypoint" > "$fixture/entrypoint.stdout" 2> "$fixture/entrypoint.stderr" || status=$?
    test "$status" = 2
    test ! -e "$fixture/cargo-called"
    rg -q 'native GCC and G\+\+ must both be 14.2.0' "$fixture/entrypoint.stderr"
  done
  status=0
  bash -c 'source scripts/lib/cargo-artifacts.sh; cognivium_cargo_artifact production cogniviumdb cogniviumd binary' \
    > "$fixture/entrypoint.stdout" 2> "$fixture/entrypoint.stderr" || status=$?
  test "$status" = 2
  test ! -e "$fixture/cargo-called"
  test ! -s "$fixture/entrypoint.stdout"
)

test "$(sed -n '3p' scripts/verify.sh)" = 'source ./scripts/lib/gates.sh'
test "$(sed -n '4p' scripts/verify.sh)" = 'configure_native_gcc_14_2'
test "$(sed -n '3p' scripts/test-gate-tools.sh)" = 'source ./scripts/lib/gates.sh'
test "$(sed -n '4p' scripts/test-gate-tools.sh)" = 'configure_native_gcc_14_2'
test "$(rg -c '^configure_native_gcc_14_2$' scripts/check-client-abi.sh)" = 1
test "$(rg -c '^configure_native_gcc_14_2$' scripts/check-client-sdk.sh)" = 1
test "$(rg -c '^configure_native_gcc_14_2$' scripts/test-retention-control-clients.sh)" = 1
test "$(rg -c '^      - uses: \./\.github/actions/setup-native-gcc$' .github/workflows/ci.yml)" = 4
for workflow in authorization-fuzz mcp-fuzz; do
  test "$(rg -c '^      - uses: \./\.github/actions/setup-native-gcc$' ".github/workflows/$workflow.yml")" = 1
done

echo 'NATIVE GCC ROOT TEST PASS: C/C++, archive tools and Rust linker use one validated GCC 14.2.0 root'
