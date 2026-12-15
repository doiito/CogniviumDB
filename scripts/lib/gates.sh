#!/usr/bin/env bash
# Shared fail-closed prerequisites and forbidden-match checks.
require_gate_tools() {
  local gate_tool
  for gate_tool in "$@"; do
    if ! command -v "${gate_tool}" >/dev/null 2>&1; then
      echo "gate prerequisite missing: ${gate_tool}" >&2
      return 127
    fi
  done
}

native_gcc_machine_matches_host() {
  case "${1}:${2}" in
    x86_64:x86_64-*|aarch64:aarch64-*) return 0 ;;
    *) return 1 ;;
  esac
}

configure_native_gcc_14_2() {
  local native_gcc_root native_cc native_cxx native_ar native_ranlib native_tool
  local cc_version cxx_version cc_machine cxx_machine host_machine
  local cargo_linker_variable native_env_prefix flag_variable

  native_gcc_root="${COGNIVIUM_NATIVE_GCC_ROOT:-/usr/local/gcc-14.2.0}"
  if [[ "${native_gcc_root}" != /* \
      || "${native_gcc_root}" == *$'\n'* \
      || "${native_gcc_root}" == *$'\r'* ]]; then
    echo "native GCC root must be an absolute single-line path" >&2
    return 2
  fi

  native_cc="${native_gcc_root}/bin/gcc"
  native_cxx="${native_gcc_root}/bin/g++"
  native_ar="${native_gcc_root}/bin/gcc-ar"
  native_ranlib="${native_gcc_root}/bin/gcc-ranlib"
  for native_tool in "${native_cc}" "${native_cxx}" "${native_ar}" "${native_ranlib}"; do
    if [[ ! -x "${native_tool}" ]]; then
      echo "native GCC 14.2.0 tool missing or not executable: ${native_tool}" >&2
      return 2
    fi
  done

  if ! cc_version="$("${native_cc}" -dumpfullversion)" \
      || ! cxx_version="$("${native_cxx}" -dumpfullversion)"; then
    echo "native GCC version probe failed" >&2
    return 2
  fi
  if [[ "${cc_version}" != 14.2.0 || "${cxx_version}" != 14.2.0 ]]; then
    echo "native GCC and G++ must both be 14.2.0 (gcc=${cc_version}, g++=${cxx_version})" >&2
    return 2
  fi

  if ! cc_machine="$("${native_cc}" -dumpmachine)" \
      || ! cxx_machine="$("${native_cxx}" -dumpmachine)"; then
    echo "native GCC target probe failed" >&2
    return 2
  fi
  host_machine="$(uname -m)"
  if ! native_gcc_machine_matches_host "${host_machine}" "${cc_machine}"; then
    echo "native GCC target must match supported host ${host_machine} (gcc=${cc_machine})" >&2
    return 2
  fi
  if [[ "${cxx_machine}" != "${cc_machine}" ]]; then
    echo "native GCC and G++ targets must match (gcc=${cc_machine}, g++=${cxx_machine})" >&2
    return 2
  fi

  case "${host_machine}" in
    x86_64) cargo_linker_variable=CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER ;;
    aarch64) cargo_linker_variable=CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER ;;
    *)
      echo "native GCC host is unsupported: ${host_machine}" >&2
      return 2
      ;;
  esac

  for flag_variable in RUSTFLAGS CARGO_ENCODED_RUSTFLAGS CARGO_BUILD_RUSTFLAGS \
      "CARGO_TARGET_${host_machine^^}_UNKNOWN_LINUX_GNU_RUSTFLAGS"; do
    if [[ "${!flag_variable:-}" == *linker* ]]; then
      echo "native GCC linker must not be overridden through ${flag_variable}" >&2
      return 2
    fi
  done

  export CC="${native_cc}"
  export CXX="${native_cxx}"
  export HOST_CC="${native_cc}"
  export HOST_CXX="${native_cxx}"
  export AR="${native_ar}"
  export RANLIB="${native_ranlib}"
  export HOST_AR="${native_ar}"
  native_env_prefix="${host_machine}_unknown_linux_gnu"
  export "CC_${native_env_prefix}=${native_cc}" "CXX_${native_env_prefix}=${native_cxx}" \
    "AR_${native_env_prefix}=${native_ar}" "RANLIB_${native_env_prefix}=${native_ranlib}"
  printf -v "${cargo_linker_variable}" '%s' "${native_cc}"
  export "${cargo_linker_variable}"
  printf 'NATIVE GCC TOOLCHAIN: C=%s CXX=%s AR=%s RANLIB=%s RUST_LINKER=%s VERSION=%s TARGET=%s\n' \
    "${native_cc}" "${native_cxx}" "${native_ar}" "${native_ranlib}" "${native_cc}" \
    "${cc_version}" "${cc_machine}" >&2
}

gate_reject_matches() {
  local gate_label="$1"
  local gate_status
  shift
  if rg "$@"; then
    echo "${gate_label}" >&2
    return 1
  else
    gate_status=$?
  fi
  if (( gate_status != 1 )); then
    echo "gate scan failed (exit ${gate_status}): ${gate_label}" >&2
    return "${gate_status}"
  fi
}
