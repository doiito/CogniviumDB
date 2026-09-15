#!/usr/bin/env bash
set -euo pipefail

expected="${COGNIVIUM_EXPECTED_NATIVE_ARCH:-}"
case "${expected}" in
  x86-64 | arm64) ;;
  '')
    echo 'COGNIVIUM_EXPECTED_NATIVE_ARCH is required' >&2
    exit 1
    ;;
  *)
    echo "unsupported expected native architecture: ${expected}" >&2
    exit 1
    ;;
esac

kernel_machine="$(uname -m)"
case "${kernel_machine}" in
  x86_64 | amd64) kernel_arch='x86-64' ;;
  aarch64 | arm64) kernel_arch='arm64' ;;
  *)
    echo "unsupported kernel machine architecture: ${kernel_machine}" >&2
    exit 1
    ;;
esac

rust_host="$(rustc -vV | sed -n 's/^host: //p')"
case "${rust_host%%-*}" in
  x86_64) rust_arch='x86-64' ;;
  aarch64) rust_arch='arm64' ;;
  *)
    echo "unsupported Rust host architecture: ${rust_host:-missing}" >&2
    exit 1
    ;;
esac

if [[ "${kernel_arch}" != "${expected}" || "${rust_arch}" != "${expected}" ]]; then
  echo "native architecture mismatch: expected=${expected} kernel=${kernel_machine} rust_host=${rust_host}" >&2
  exit 1
fi

echo "NATIVE ARCHITECTURE PASS: expected=${expected} kernel=${kernel_machine} rust_host=${rust_host}"
