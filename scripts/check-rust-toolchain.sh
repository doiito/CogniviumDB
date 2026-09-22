#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
expected='1.98.1'

if [[ "$(rustc --version | cut -d ' ' -f 2)" != "${expected}" ]]; then
  echo "RUST TOOLCHAIN FAIL: rustc must be ${expected}" >&2
  exit 1
fi
if [[ "$(cargo --version | cut -d ' ' -f 2)" != "${expected}" ]]; then
  echo "RUST TOOLCHAIN FAIL: cargo must be ${expected}" >&2
  exit 1
fi
if ! command rg -q "^channel = \"${expected}\"$" rust-toolchain.toml; then
  echo "RUST TOOLCHAIN FAIL: rust-toolchain.toml is not pinned to ${expected}" >&2
  exit 1
fi

manifest_list="$(command rg --files crates -g Cargo.toml)" || {
  echo 'RUST TOOLCHAIN FAIL: cannot enumerate crate manifests' >&2
  exit 1
}
mapfile -t manifests < <(printf '%s\n' "${manifest_list}" | sort)
manifests=(Cargo.toml "${manifests[@]}")
for manifest in "${manifests[@]}"; do
  if [[ "$(command rg -c '^rust-version = ' "${manifest}" || true)" != 1 ]] \
    || ! command rg -q "^rust-version = \"${expected}\"$" "${manifest}"; then
    echo "RUST TOOLCHAIN FAIL: ${manifest} must declare one rust-version = ${expected}" >&2
    exit 1
  fi
done

ci_toolchains="$(command rg '^\s+toolchain: ' .github/workflows/ci.yml || true)"
if [[ "$(printf '%s\n' "${ci_toolchains}" | command rg -c "toolchain: ${expected}$" || true)" != 3 ]] \
  || [[ "$(printf '%s\n' "${ci_toolchains}" | command rg -c 'toolchain:' || true)" != 3 ]]; then
  echo "RUST TOOLCHAIN FAIL: all three native CI jobs must pin ${expected}" >&2
  exit 1
fi
if ! command rg -q "^FROM rust:${expected}-bookworm AS builder$" Dockerfile; then
  echo "RUST TOOLCHAIN FAIL: Docker builder must pin ${expected}" >&2
  exit 1
fi

echo "RUST TOOLCHAIN PASS: ${expected}, ${#manifests[@]} manifests, CI and Docker pinned"
