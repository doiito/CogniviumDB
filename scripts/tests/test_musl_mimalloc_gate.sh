#!/usr/bin/env bash
set -euo pipefail

for script in \
  ./scripts/build-musl-allocator-artifacts.sh \
  ./scripts/build-musl-mimalloc-artifacts.sh \
  ./scripts/build-grpc-performance-musl-mimalloc.sh \
  ./scripts/verify-musl-allocator-artifacts.sh \
  ./scripts/verify-musl-mimalloc-artifacts.sh \
  ./scripts/generate-production-supply-chain.sh \
  ./scripts/verify-production-supply-chain.sh; do
  bash -n "${script}"
  if "${script}" >/dev/null 2>&1; then
    echo "${script} accepted missing arguments" >&2
    exit 1
  fi
done

bash -n ./scripts/lib/musl-artifact-verification.sh

if ./scripts/verify-musl-allocator-artifacts.sh unknown x86-64 /missing/daemon /missing/mcp \
    >/dev/null 2>&1; then
  echo 'musl allocator verifier accepted an unknown family' >&2
  exit 1
fi

if ./scripts/verify-musl-mimalloc-artifacts.sh unknown /missing/daemon /missing/mcp \
    >/dev/null 2>&1; then
  echo 'musl allocator verifier accepted an unknown architecture' >&2
  exit 1
fi

mkdir -p target/gate-tools
fixture="$(mktemp -d target/gate-tools/musl-mimalloc.XXXXXXXX)"
dirty_probe=""
trap 'rm -f -- "${dirty_probe}"; rm -rf "${fixture}"' EXIT
fixture="$(realpath -e -- "${fixture}")"
fake="${fixture}/fake"
printf '#!/usr/bin/env bash\nexit 0\n' >"${fake}"
chmod 500 "${fake}"
case "$(uname -m)" in
  x86_64 | amd64) native_arch='x86-64' ;;
  aarch64 | arm64) native_arch='arm64' ;;
  *) echo 'unsupported native architecture for musl allocator gate self-test' >&2; exit 1 ;;
esac
non_elf_error="${fixture}/non-elf.stderr"
if ./scripts/verify-musl-allocator-artifacts.sh system "${native_arch}" "${fake}" "${fake}" \
    >/dev/null 2>"${non_elf_error}"; then
  echo 'musl system allocator verifier accepted a non-ELF fixture' >&2
  exit 1
fi
if ! rg --fixed-strings --quiet 'cogniviumd is not a static PIE ELF' "${non_elf_error}" \
    || rg --fixed-strings --quiet 'readonly variable' "${non_elf_error}"; then
  echo 'musl system allocator verifier did not enter the shared member verifier' >&2
  exit 1
fi
if ./scripts/verify-musl-mimalloc-artifacts.sh "${native_arch}" "${fake}" "${fake}" \
    >/dev/null 2>&1; then
  echo 'musl allocator verifier accepted a non-ELF fixture' >&2
  exit 1
fi

if ./scripts/build-grpc-performance-musl-mimalloc.sh \
    "${fixture}/cargo.jsonl" "${fixture}/daemon" "${fixture}/tools" \
    0000000000000000000000000000000000000000 >/dev/null 2>&1; then
  echo 'gRPC performance musl+mimalloc builder accepted the wrong source tree' >&2
  exit 1
fi
for output in "${fixture}/cargo.jsonl" "${fixture}/daemon" "${fixture}/tools"; do
  if [[ -e "${output}" || -L "${output}" ]]; then
    echo "failed gRPC performance build created output: ${output}" >&2
    exit 1
  fi
done

current_tree="$(git rev-parse 'HEAD^{tree}')"
existing="${fixture}/existing-output"
printf 'must not be replaced\n' >"${existing}"
existing_error="${fixture}/existing.stderr"
if ./scripts/build-grpc-performance-musl-mimalloc.sh \
    "${existing}" "${fixture}/new-daemon" "${fixture}/new-tools" \
    "${current_tree}" >/dev/null 2>"${existing_error}"; then
  echo 'gRPC performance musl+mimalloc builder accepted an existing output' >&2
  exit 1
fi
if ! rg --fixed-strings --quiet \
    'gRPC performance Cargo JSON must be a new absolute non-link path' "${existing_error}"; then
  echo 'gRPC performance musl+mimalloc builder did not identify the existing output' >&2
  exit 1
fi

dirty_probe="musl-builder-dirty-probe.$$"
printf 'temporary untracked dirty-worktree probe\n' >"${dirty_probe}"
dirty_error="${fixture}/dirty.stderr"
if ./scripts/build-grpc-performance-musl-mimalloc.sh \
    "${fixture}/dirty-cargo.jsonl" "${fixture}/dirty-daemon" "${fixture}/dirty-tools" \
    "${current_tree}" >/dev/null 2>"${dirty_error}"; then
  echo 'gRPC performance musl+mimalloc builder accepted a dirty worktree' >&2
  exit 1
fi
if ! rg --fixed-strings --quiet \
    'gRPC performance production build requires a clean worktree' "${dirty_error}"; then
  echo 'gRPC performance musl+mimalloc builder did not identify the dirty worktree' >&2
  exit 1
fi
rm -f -- "${dirty_probe}"
dirty_probe=""

echo 'MUSL ALLOCATOR GATE TEST PASS: family, syntax, architecture, source tree, output immutability, dirty tree and non-ELF failures block'
