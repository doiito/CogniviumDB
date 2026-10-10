#!/usr/bin/env bash
# Build first, then select only the artifact reported by that successful Cargo
# invocation. Never infer its location from target/profile directory names.

cognivium_cargo_artifact() (
  set -euo pipefail
  if (( $# < 4 )); then
    echo 'cargo artifact usage: PROFILE PACKAGE TARGET KIND [CARGO_OPTIONS...]' >&2
    exit 2
  fi
  local profile="$1" package="$2" target="$3" kind="$4"
  shift 4
  local artifact helper_root tool
  for tool in cargo python3 sha256sum dirname pwd; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
      echo "cargo artifact prerequisite missing: ${tool}" >&2
      exit 127
    fi
  done
  local -a operation
  helper_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)" || exit 1
  case "${kind}" in
    binary) operation=(build --bin "${target}") ;;
    bin-test) operation=(test --no-run --bin "${target}") ;;
    lib-test) operation=(test --no-run --lib) ;;
    integration-test) operation=(test --no-run --test "${target}") ;;
    ffi-libraries) operation=(build --lib) ;;
    *) echo 'cargo artifact: unsupported target kind' >&2; exit 2 ;;
  esac
  # Pipefail is local even when the caller captures this function in a shell
  # conditional. An artifact emitted before a compiler failure is not usable.
  if ! artifact="$(cargo "${operation[@]}" --locked --offline -p "${package}" \
      --profile "${profile}" --message-format=json-render-diagnostics "$@" \
      | python3 "${helper_root}/cargo_artifact.py" "${target}" "${kind}")"; then
    echo 'cargo artifact: build or artifact selection failed; no fallback' >&2
    exit 1
  fi
  if [[ "${kind}" == ffi-libraries ]]; then
    if [[ ! -f "${artifact}/lib${target}.so" || ! -f "${artifact}/lib${target}.a" ]]; then
      echo 'cargo artifact: declared FFI libraries are missing' >&2
      exit 1
    fi
    sha256sum "${artifact}/lib${target}.so" "${artifact}/lib${target}.a" >&2 || exit 1
  else
    if [[ ! -f "${artifact}" || ! -x "${artifact}" ]]; then
      echo 'cargo artifact: declared executable is missing or not executable' >&2
      exit 1
    fi
    sha256sum "${artifact}" >&2 || exit 1
  fi
  printf '%s\n' "${artifact}"
)
