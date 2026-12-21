#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/product-artifacts.sh

mkdir -p target/gate-tools/sealed-product-flow
fixture="$(mktemp -d target/gate-tools/sealed-product-flow/case.XXXXXXXX)"
cleanup() {
  if [[ -d "${fixture}/sealed" ]]; then
    chmod -R u+w "${fixture}/sealed"
  fi
  rm -rf "${fixture}"
}
trap cleanup EXIT
fixture="$(realpath -e "${fixture}")"
daemon="${fixture}/original-daemon"
mcp="${fixture}/original-mcp"
cargo_json="${fixture}/cargo.json"
sealed="${fixture}/sealed"
tree=2222222222222222222222222222222222222222
allocator_identity='cognivium-process-allocator-v1 family=system wrapper=none source=rust-std tls=system target-env=gnu'
for artifact in "${daemon}" "${mcp}"; do
  printf '#!/usr/bin/env bash\nif [[ "${1:-}" == "--allocator-build-info" && $# == 1 ]]; then\n  printf "%%s\\n" "%s"\nfi\nexit 0\n' \
    "${allocator_identity}" >"${artifact}"
done
chmod 500 "${daemon}" "${mcp}"
python3 - "${cargo_json}" "${daemon}" "${mcp}" <<'PY'
import json
import pathlib
import sys

output, daemon, mcp = sys.argv[1:]
records = []
for package, target, executable in [
    ("fixture#cogniviumdb@0.1.0", "cogniviumd", daemon),
    ("fixture#cognivium-mcp@0.1.0", "cognivium-mcp", mcp),
]:
    records.append({
        "reason": "compiler-artifact",
        "package_id": package,
        "manifest_path": "/fixture/Cargo.toml",
        "target": {"name": target, "kind": ["bin"]},
        "features": ["default"],
        "profile": {
            "test": False, "opt_level": "3", "debug_assertions": False, "overflow_checks": True,
        },
        "filenames": [executable],
        "executable": executable,
    })
records.append({"reason": "build-finished", "success": True})
path = pathlib.Path(output)
path.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")
for index, profile in enumerate([{"test": False}, {
    "test": False, "opt_level": "0", "debug_assertions": True, "overflow_checks": True
}]):
    variant = list(records)
    variant[index] = {**variant[index], "profile": profile}
    path.with_name(f"invalid-{index}.json").write_text(
        "".join(json.dumps(record) + "\n" for record in variant), encoding="utf-8"
    )
PY

for invalid in "${fixture}"/invalid-*.json; do
  if ./scripts/seal-production-artifacts.sh "$invalid" "${fixture}/unexpected" "$tree" >/dev/null 2>&1; then
    echo 'sealed product flow accepted a pair without two production build records' >&2
    exit 1
  fi
  test ! -e "${fixture}/unexpected"
done

./scripts/seal-production-artifacts.sh "${cargo_json}" "${sealed}" "${tree}" >/dev/null
python3 scripts/lib/sealed_artifacts.py verify \
  --root "${sealed}" --expected-source-tree "${tree}" >/dev/null
test "$(stat -c '%a' "${sealed}")" = 555
test "$(stat -c '%a' "${sealed}/cogniviumd")" = 555
test "$(stat -c '%a' "${sealed}/cognivium-mcp")" = 555
test "$(stat -c '%a' "${sealed}/manifest.json")" = 444
sealed_daemon="$(python3 scripts/lib/sealed_artifacts.py resolve \
  --root "${sealed}" --expected-source-tree "${tree}" --name cogniviumd --field path)"
sealed_daemon_digest="$(python3 scripts/lib/sealed_artifacts.py resolve \
  --root "${sealed}" --expected-source-tree "${tree}" --name cogniviumd --field sha256)"

chmod 700 "${daemon}"
printf '#!/usr/bin/env bash\nexit 99\n' >"${daemon}"
COGNIVIUMD_BIN="${sealed_daemon}"
COGNIVIUMD_BIN_SHA256="${sealed_daemon_digest}"
resolved="$(cognivium_product_executable \
  COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 production cogniviumdb cogniviumd \
  2>"${fixture}/receipt")"
test "${resolved}" = "${sealed_daemon}"
"${resolved}"
rg --quiet "sha256=${sealed_daemon_digest} allocator=${allocator_identity} path=${sealed_daemon}$" \
  "${fixture}/receipt"

sealed_mcp="$(python3 scripts/lib/sealed_artifacts.py resolve \
  --root "${sealed}" --expected-source-tree "${tree}" --name cognivium-mcp --field path)"
sealed_mcp_digest="$(python3 scripts/lib/sealed_artifacts.py resolve \
  --root "${sealed}" --expected-source-tree "${tree}" --name cognivium-mcp --field sha256)"
evidence="${fixture}/evidence"
mkdir "${evidence}"
daemon_receipt="SEALED ARTIFACT CONSUMED: name=cogniviumd sha256=${sealed_daemon_digest} allocator=${allocator_identity} path=${sealed_daemon}"
mcp_receipt="SEALED ARTIFACT CONSUMED: name=cognivium-mcp sha256=${sealed_mcp_digest} allocator=${allocator_identity} path=${sealed_mcp}"
printf '%s\n' "${mcp_receipt}" >"${evidence}/mcp-contract.stderr"
printf '%s\n' "${daemon_receipt}" >"${evidence}/client-sdk-e2e.stderr"
printf '%s\n%s\n' "${daemon_receipt}" "${mcp_receipt}" >"${evidence}/retention-control.stderr"
for stage in \
  daemon-e2e-normal daemon-e2e-zstd daemon-e2e-lz4 daemon-e2e-portable \
  daemon-e2e-portable-zstd daemon-e2e-portable-lz4 daemon-e2e-filtered \
  daemon-e2e-filtered-portable; do
  printf '%s\n' "${daemon_receipt}" >"${evidence}/${stage}.stderr"
done
printf '%s\n%s\n' "${daemon_receipt}" "${mcp_receipt}" >"${evidence}/mcp-e2e.stderr"
./scripts/verify-sealed-production-consumption.sh \
  "${sealed}" "${tree}" "${evidence}" >/dev/null
printf '%s\n' "${daemon_receipt}" >>"${evidence}/mcp-contract.stderr"
if ./scripts/verify-sealed-production-consumption.sh \
    "${sealed}" "${tree}" "${evidence}" >/dev/null 2>&1; then
  echo 'sealed consumption verifier accepted an undeclared artifact receipt' >&2
  exit 1
fi

if ./scripts/seal-production-artifacts.sh "${cargo_json}" "${sealed}" "${tree}" >/dev/null 2>&1; then
  echo 'sealed product flow overwrote an existing bundle' >&2
  exit 1
fi
echo 'SEALED PRODUCT FLOW PASS: Cargo JSON selection, atomic bundle, source independence and authenticated consumption'
