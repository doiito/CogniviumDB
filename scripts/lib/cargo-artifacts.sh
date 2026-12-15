#!/usr/bin/env bash
# Build first, then select only the artifact reported by that successful Cargo
# invocation. Never infer its location from target/profile directory names.

cognivium_cargo_artifact() { _cognivium_cargo_artifact "" "$@"; }

_cognivium_cargo_artifact() (
  set -euo pipefail
  local json_report="$1"
  shift
  if (( $# < 4 )); then
    echo 'cargo artifact usage: PROFILE PACKAGE TARGET KIND [CARGO_OPTIONS...]' >&2
    exit 2
  fi
  local profile="$1" package="$2" target="$3" kind="$4"
  shift 4
  local artifact helper_root tool cargo_owner
  for tool in cargo python3 sha256sum dirname pwd; do
    if ! command -v "${tool}" >/dev/null 2>&1; then
      echo "cargo artifact prerequisite missing: ${tool}" >&2
      exit 127
    fi
  done
  if [[ -n "$json_report" ]] && ! command -v tee >/dev/null 2>&1; then
    echo 'cargo artifact prerequisite missing: tee' >&2
    exit 127
  fi
  local -a operation
  helper_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)" || exit 1
  source "${helper_root}/gates.sh"
  configure_native_gcc_14_2 || exit $?
  case "${kind}" in
    binary) operation=(build --bin "${target}") ;;
    example) operation=(build --example "${target}") ;;
    bin-test) operation=(test --no-run --bin "${target}") ;;
    lib-test) operation=(test --no-run --lib) ;;
    integration-test) operation=(test --no-run --test "${target}") ;;
    ffi-libraries) operation=(build --lib) ;;
    *) echo 'cargo artifact: unsupported target kind' >&2; exit 2 ;;
  esac
  if ! cargo_owner="$(python3 "${helper_root}/cargo_target_owner.py" prepare "$json_report" -- "$@")"; then
    echo 'cargo artifact: source ownership rejected; no fallback' >&2
    exit 1
  fi
  # Pipefail is local even when the caller captures this function in a shell
  # conditional. An artifact emitted before a compiler failure is not usable.
  _cognivium_emit_cargo_json() {
    if [[ -n "$json_report" ]]; then
      cargo "$@" | tee -- "$json_report"
    else
      cargo "$@"
    fi
  }
  if ! artifact="$(_cognivium_emit_cargo_json "${operation[@]}" --locked --offline -p "${package}" \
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
  if ! python3 "${helper_root}/cargo_target_owner.py" verify "$cargo_owner" "$json_report"; then
    echo 'cargo artifact: source ownership changed; no fallback' >&2
    exit 1
  fi
  printf '%s\n' "${artifact}"
)

# Capture a primary executable and explicit same-package binary roles after
# one successful Cargo invocation. The destination must be new, even on retry.
cognivium_cargo_artifact_bundle() (
  set -euo pipefail
  if (( $# < 6 )); then
    echo 'cargo bundle usage: PROFILE PACKAGE TARGET KIND NEW_DIRECTORY [BIN...] -- [CARGO_OPTIONS...]' >&2
    exit 2
  fi
  local profile="$1" package="$2" target="$3" kind="$4" directory="$5"
  shift 5
  local -a children=()
  while (( $# > 0 )) && [[ "$1" != -- ]]; do
    children+=("$1")
    shift
  done
  if (( $# == 0 )); then
    echo 'cargo bundle requires the Cargo option separator' >&2
    exit 2
  fi
  shift
  local helper_root
  helper_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)" || exit 1
  python3 "$helper_root/cargo_artifact_bundle.py" validate "$target" "$kind" "${children[@]}" || exit 2
  umask 077
  mkdir -m 700 -- "$directory" || exit 1
  directory="$(cd -- "$directory" && pwd)" || exit 1
  if ! _cognivium_cargo_artifact "$directory/cargo.jsonl" \
      "$profile" "$package" "$target" "$kind" "$@" > "$directory/primary.path"; then
    echo 'cargo bundle: build failed; no runnable receipt' >&2
    exit 1
  fi
  python3 "$helper_root/cargo_artifact_bundle.py" bind \
    "$directory" "$target" "$kind" "${children[@]}" || exit 1
)

cognivium_run_cargo_artifact_bundle() (
  set -euo pipefail
  local helper_root
  helper_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)" || exit 1
  python3 "$helper_root/cargo_artifact_bundle_run.py" "$@"
)

cognivium_verify_cargo_artifact_bundle() (
  set -euo pipefail
  local helper_root
  helper_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)" || exit 1
  python3 "$helper_root/cargo_artifact_bundle.py" verify "$@"
)
