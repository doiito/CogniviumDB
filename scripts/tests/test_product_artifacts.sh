#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/product-artifacts.sh

mkdir -p target/gate-tools/product-artifacts
fixture="$(mktemp -d target/gate-tools/product-artifacts/case.XXXXXXXX)"
cleanup() {
  rm -rf "${fixture}"
}
trap cleanup EXIT

artifact="$(realpath -m "${fixture}/cogniviumd")"
allocator_identity='cognivium-process-allocator-v1 family=system wrapper=none source=rust-std tls=system target-env=gnu'
printf '#!/usr/bin/env bash\nif [[ "${1:-}" == "--allocator-build-info" && $# == 1 ]]; then\n  printf "%%s\\n" "%s"\nfi\nexit 0\n' \
  "${allocator_identity}" >"${artifact}"
chmod 755 "${artifact}"
digest="$(sha256sum "${artifact}")"
digest="${digest%% *}"
marker="${fixture}/cargo-called"

cognivium_cargo_artifact() {
  : >"${marker}"
  printf '%s\n' "${artifact}"
}

expect_reject() {
  local label="$1"
  shift
  if "$@" >/dev/null 2>&1; then
    echo "product artifact resolver accepted ${label}" >&2
    exit 1
  fi
}

COGNIVIUMD_BIN="${artifact}"
COGNIVIUMD_BIN_SHA256="${digest}"
receipt="${fixture}/receipt"
resolved="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd \
  2>"${receipt}")"
test "${resolved}" = "${artifact}"
test ! -e "${marker}"
rg --quiet "^SEALED ARTIFACT CONSUMED: name=cogniviumd sha256=${digest} allocator=${allocator_identity} path=${artifact}$" \
  "${receipt}"

COGNIVIUM_MCP_BIN="${artifact}"
COGNIVIUM_MCP_BIN_SHA256="${digest}"
test "$(cognivium_product_pair_mode)" = sealed
unset COGNIVIUM_MCP_BIN_SHA256
expect_reject 'mixed daemon/MCP product mode' cognivium_product_pair_mode
unset COGNIVIUM_MCP_BIN

COGNIVIUMD_BIN_SHA256="${digest%?}0"
if [[ "${COGNIVIUMD_BIN_SHA256}" = "${digest}" ]]; then
  COGNIVIUMD_BIN_SHA256="${digest%?}1"
fi
expect_reject 'wrong digest' cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd

COGNIVIUMD_BIN_SHA256="${digest^^}"
expect_reject 'uppercase digest' cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd

COGNIVIUMD_BIN_SHA256=""
expect_reject 'partial declaration' cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd

COGNIVIUMD_BIN="relative/path"
COGNIVIUMD_BIN_SHA256="${digest}"
expect_reject 'relative path' cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd

linked="$(realpath -m "${fixture}/linked")"
ln -s "${artifact}" "${linked}"
COGNIVIUMD_BIN="${linked}"
expect_reject 'symbolic link' cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd

chmod 644 "${artifact}"
COGNIVIUMD_BIN="${artifact}"
expect_reject 'non-executable file' cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd
chmod 755 "${artifact}"

unset COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256
test "$(cognivium_product_pair_mode)" = build
fallback="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd)"
test "${fallback}" = "${artifact}"
test -e "${marker}"

echo 'PRODUCT ARTIFACT RESOLVER PASS: authenticated explicit artifacts bypass Cargo; invalid declarations fail closed'
