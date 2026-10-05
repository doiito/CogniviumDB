#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
readonly c_compiler="${CC:-cc}"
readonly cxx_compiler="${CXX:-c++}"
require_gate_tools awk cargo diff mkdir mktemp nm rm sort "${c_compiler}" "${cxx_compiler}"
echo "CLIENT ABI TOOLCHAIN: C=${c_compiler} CXX=${cxx_compiler}"

cargo test --locked --offline -p cognivium-ffi
cargo clippy --locked --offline -p cognivium-ffi --all-targets -- -D warnings
cargo build --locked --offline --profile production -p cognivium-ffi

abi_target=target/client-abi
header_dir=crates/ffi/include
shared_library=target/production/libcognivium_ffi.so
static_library=target/production/libcognivium_ffi.a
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
  crates/ffi/tests/c_smoke.c -Ltarget/production -lcognivium_ffi \
  -Wl,-rpath,"${PWD}/target/production" -o "${abi_target}/c-shared-smoke"
"${c_compiler}" -std=c11 -Wall -Wextra -Wpedantic -Werror -I"${header_dir}" \
  crates/ffi/tests/c_smoke.c "${static_library}" -ldl -lpthread -lm \
  -o "${abi_target}/c-static-smoke"
"${c_compiler}" -std=c11 -Wall -Wextra -Wpedantic -Werror -fsanitize=address,undefined \
  -fno-omit-frame-pointer -I"${header_dir}" crates/ffi/tests/c_smoke.c \
  -Ltarget/production -lcognivium_ffi -Wl,-rpath,"${PWD}/target/production" \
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

echo "CLIENT ABI PASS: Rust tests, C11/C++17 header, symbol allowlist, shared/static link, ASan/UBSan; LSan=${COGNIVIUM_ABI_LEAK_SANITIZER:-0}"
