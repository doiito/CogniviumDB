#!/usr/bin/env bash
# Resolve an explicitly authenticated production executable or build it once.
source "$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/cargo-artifacts.sh"

cognivium_product_pair_mode() (
  set -euo pipefail
  local count=0 variable
  for variable in COGNIVIUMD_BIN COGNIVIUMD_BIN_SHA256 COGNIVIUM_MCP_BIN COGNIVIUM_MCP_BIN_SHA256; do
    if [[ -n "${!variable:-}" ]]; then
      count=$((count + 1))
    fi
  done
  case "${count}" in
    0) printf '%s\n' build ;;
    4) printf '%s\n' sealed ;;
    *)
      echo 'daemon/MCP product artifacts must be either entirely built or entirely sealed' >&2
      exit 2
      ;;
  esac
)

cognivium_product_executable() (
  set -euo pipefail
  if (( $# < 5 )); then
    echo 'product artifact usage: PATH_ENV SHA256_ENV PROFILE PACKAGE TARGET [CARGO_OPTIONS...]' >&2
    exit 2
  fi
  local path_environment="$1" digest_environment="$2"
  local profile="$3" package="$4" target="$5"
  shift 5
  local declared_path="${!path_environment:-}"
  local declared_digest="${!digest_environment:-}"

  if [[ -z "${declared_path}" && -z "${declared_digest}" ]]; then
    cognivium_cargo_artifact "${profile}" "${package}" "${target}" binary "$@"
    exit
  fi
  if [[ -z "${declared_path}" || -z "${declared_digest}" ]]; then
    echo "sealed product artifact requires both ${path_environment} and ${digest_environment}" >&2
    exit 2
  fi
  if [[ "${declared_path}" != /* \
      || "${declared_path}" == *$'\n'* \
      || "${declared_path}" == *$'\r'* \
      || "${declared_path}" == *$'\t'* ]]; then
    echo "sealed product artifact path must be absolute and single-line: ${path_environment}" >&2
    exit 2
  fi
  if [[ ! "${declared_digest}" =~ ^[0-9a-f]{64}$ ]]; then
    echo "sealed product artifact digest must be lowercase SHA-256: ${digest_environment}" >&2
    exit 2
  fi
  for tool in python3 realpath sha256sum; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
      echo "sealed product artifact prerequisite missing: ${tool}" >&2
      exit 127
    fi
  done
  if [[ -L "${declared_path}" || ! -f "${declared_path}" || ! -x "${declared_path}" ]]; then
    echo "sealed product artifact must be a non-link executable file: ${declared_path}" >&2
    exit 1
  fi
  local canonical_path actual_digest repeated_digest allocator_identity allocator_helper
  canonical_path="$(realpath -e -- "${declared_path}")" || exit 1
  if [[ "${canonical_path}" != "${declared_path}" ]]; then
    echo "sealed product artifact path must already be canonical: ${declared_path}" >&2
    exit 1
  fi
  actual_digest="$(sha256sum -- "${declared_path}")" || exit 1
  actual_digest="${actual_digest%% *}"
  if [[ "${actual_digest}" != "${declared_digest}" ]]; then
    echo "sealed product artifact digest mismatch: ${target}" >&2
    exit 1
  fi
  allocator_helper="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)/allocator_identity.py"
  allocator_identity="$(python3 "${allocator_helper}" inspect --artifact "${declared_path}")" || exit 1
  repeated_digest="$(sha256sum -- "${declared_path}")" || exit 1
  repeated_digest="${repeated_digest%% *}"
  if [[ "${repeated_digest}" != "${actual_digest}" ]]; then
    echo "sealed product artifact changed during allocator identity verification: ${target}" >&2
    exit 1
  fi
  printf 'SEALED ARTIFACT CONSUMED: name=%s sha256=%s allocator=%s path=%s\n' \
    "${target}" "${actual_digest}" "${allocator_identity}" "${declared_path}" >&2
  printf '%s\n' "${declared_path}"
)
