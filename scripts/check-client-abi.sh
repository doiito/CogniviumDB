#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
source ./scripts/lib/cargo-artifacts.sh
configure_native_gcc_14_2
readonly c_compiler="${CC:-cc}"
readonly cxx_compiler="${CXX:-c++}"
require_gate_tools awk cargo diff mkdir mktemp nm python3 rm sort "${c_compiler}" "${cxx_compiler}"
echo "CLIENT ABI TOOLCHAIN: C=${c_compiler} CXX=${cxx_compiler}"

# Bind before even the first plain Cargo invocation populates the cache.
python3 ./scripts/lib/cargo_target_owner.py prepare "" -- >/dev/null
cargo test --locked --offline -p cognivium-ffi
cargo clippy --locked --offline -p cognivium-ffi --all-targets -- -D warnings
ffi_directory="$(cognivium_cargo_artifact production cognivium-ffi cognivium_ffi ffi-libraries)"

abi_target=target/client-abi
header_dir=crates/ffi/include
shared_library="${ffi_directory}/libcognivium_ffi.so"
static_library="${ffi_directory}/libcognivium_ffi.a"
mkdir -p "${abi_target}"

"${c_compiler}" -std=c11 -Wall -Wextra -Wpedantic -Werror -I"${header_dir}" \
  -fsyntax-only crates/ffi/tests/c_smoke.c
"${cxx_compiler}" -std=c++17 -Wall -Wextra -Wpedantic -Werror -I"${header_dir}" \
  -fsyntax-only crates/ffi/tests/header_cpp.cpp

nm -D --defined-only "${shared_library}" \
  | awk '{print $3}' \
  | awk '/^cognivium/ {print}' \
  | sort >"${abi_target}/exports-actual.txt"
diff -u crates/ffi/exports-v1.txt "${abi_target}/exports-actual.txt"

"${c_compiler}" -std=c11 -Wall -Wextra -Wpedantic -Werror -I"${header_dir}" \
  crates/ffi/tests/c_smoke.c -L"${ffi_directory}" -lcognivium_ffi \
  -Xlinker -rpath -Xlinker "${ffi_directory}" -o "${abi_target}/c-shared-smoke"
"${c_compiler}" -std=c11 -Wall -Wextra -Wpedantic -Werror -I"${header_dir}" \
  crates/ffi/tests/c_smoke.c "${static_library}" -ldl -lpthread -lm \
  -o "${abi_target}/c-static-smoke"
"${c_compiler}" -std=c11 -Wall -Wextra -Wpedantic -Werror -fsanitize=address,undefined \
  -fno-omit-frame-pointer -I"${header_dir}" crates/ffi/tests/c_smoke.c \
  -L"${ffi_directory}" -lcognivium_ffi -Xlinker -rpath -Xlinker "${ffi_directory}" \
  -o "${abi_target}/c-sanitized-smoke"

shared_root="$(mktemp -d target/client-abi/shared.XXXXXX)"
static_root="$(mktemp -d target/client-abi/static.XXXXXX)"
sanitized_root="$(mktemp -d target/client-abi/sanitized.XXXXXX)"
cleanup() {
  rm -rf "${shared_root}" "${static_root}" "${sanitized_root}"
}
trap cleanup EXIT
"${abi_target}/c-shared-smoke" "${shared_root}/data"
"${abi_target}/c-static-smoke" "${static_root}/data"
ASAN_OPTIONS="detect_leaks=${COGNIVIUM_ABI_LEAK_SANITIZER:-0}" UBSAN_OPTIONS=halt_on_error=1 \
  "${abi_target}/c-sanitized-smoke" "${sanitized_root}/data"

asan_runtime="$("${c_compiler}" -print-file-name=libasan.so)"
if [[ ! -f "${asan_runtime}" ]]; then
  echo "CLIENT ABI FAIL: ASan runtime not found: ${asan_runtime}" >&2
  exit 1
fi
ffi_test_binary="$(cargo test --locked --offline -p cognivium-ffi --lib --no-run --message-format=json \
  | python3 -c 'import json,sys; a=[json.loads(x) for x in sys.stdin if x.startswith("{")]; p=[x["executable"] for x in a if x.get("reason")=="compiler-artifact" and x.get("executable") and x.get("target",{}).get("name")=="cognivium_ffi"]; assert len(p)==1,p; print(p[0])')"
COGNIVIUM_ARROW_CONSUMER_SANITIZE=1 LD_PRELOAD="${asan_runtime}" \
  ASAN_OPTIONS="detect_leaks=${COGNIVIUM_ABI_LEAK_SANITIZER:-0}" UBSAN_OPTIONS=halt_on_error=1 \
  "${ffi_test_binary}" \
  --exact dispatch::tests::authenticated_arrow_stream_keeps_array_lease_after_stream_release

echo "CLIENT ABI PASS: Rust tests, C11/C++17 header and authenticated Arrow consumers, symbol allowlist, shared/static link, ASan/UBSan; LSan=${COGNIVIUM_ABI_LEAK_SANITIZER:-0}"
