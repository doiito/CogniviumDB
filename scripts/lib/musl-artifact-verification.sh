#!/usr/bin/env bash
# Shared strict verifier for one native musl production executable.

# Cargo unlocks its profile before the shell can verify or seal the selected files.
# Hold one additional lock across each governed build and its verification.
cognivium_lock_musl_build() {
  local target_dir
  target_dir="$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["target_directory"])' "$1")"
  exec {cognivium_musl_lock_fd}>>"${target_dir}/.cognivium-musl-build.lock"
  flock -x "${cognivium_musl_lock_fd}"
}

cognivium_verify_musl_allocator_member() {
  if (( $# != 4 )); then
    echo 'musl allocator member verifier requires FAMILY ARCH NAME ARTIFACT' >&2
    return 2
  fi
  local member_family="$1" member_arch="$2" member_name="$3" member_artifact="$4"
  local expected_identity expected_machine
  case "${member_family}" in
    system)
      expected_identity='cognivium-process-allocator-v1 family=system wrapper=none source=rust-std tls=system target-env=musl'
      ;;
    mimalloc)
      expected_identity='cognivium-process-allocator-v1 family=mimalloc wrapper=0.1.52 source=3.3.2 tls=local-dynamic target-env=musl'
      ;;
    *) echo "unsupported musl allocator family: ${member_family}" >&2; return 2 ;;
  esac
  case "${member_arch}" in
    x86-64) expected_machine='Advanced Micro Devices X86-64' ;;
    arm64) expected_machine='AArch64' ;;
    *) echo "unsupported musl artifact architecture: ${member_arch}" >&2; return 2 ;;
  esac

  COGNIVIUM_EXPECTED_NATIVE_ARCH="${member_arch}" \
    ./scripts/check-native-architecture.sh >/dev/null
  if [[ "${member_artifact}" != /* || -L "${member_artifact}" \
      || ! -f "${member_artifact}" || ! -x "${member_artifact}" ]]; then
    echo "${member_name} must be an absolute non-link executable file" >&2
    return 1
  fi
  if [[ "$(realpath -e -- "${member_artifact}")" != "${member_artifact}" ]]; then
    echo "${member_name} path must already be canonical" >&2
    return 1
  fi

  local description elf_header program_headers dynamic_section reported_identity digest
  description="$(file --brief -- "${member_artifact}")"
  if [[ "${description}" != *'ELF 64-bit LSB pie executable'* \
      || "${description}" != *'static-pie linked'* ]]; then
    echo "${member_name} is not a static PIE ELF: ${description}" >&2
    return 1
  fi
  elf_header="$(readelf -h -- "${member_artifact}")"
  if [[ "${elf_header}" != *"Machine:                           ${expected_machine}"* ]]; then
    echo "${member_name} ELF machine does not match ${member_arch}" >&2
    return 1
  fi
  program_headers="$(readelf -l -- "${member_artifact}")"
  if [[ "${program_headers}" == *'INTERP'* \
      || "${program_headers}" == *'Requesting program interpreter'* ]]; then
    echo "${member_name} unexpectedly declares a dynamic interpreter" >&2
    return 1
  fi
  dynamic_section="$(readelf -d -- "${member_artifact}")"
  if [[ "${dynamic_section}" == *'NEEDED'* || "${dynamic_section}" == *'GLIBC_'* ]]; then
    echo "${member_name} unexpectedly declares a dynamic or glibc dependency" >&2
    return 1
  fi
  if rg --text --quiet 'GLIBC_[0-9]' "${member_artifact}"; then
    echo "${member_name} contains a GLIBC version reference" >&2
    return 1
  fi
  if ! rg --text --quiet --fixed-strings "${expected_identity}" "${member_artifact}"; then
    echo "${member_name} does not embed the governed allocator identity" >&2
    return 1
  fi

  reported_identity="$("${member_artifact}" --allocator-build-info)"
  if [[ "${reported_identity}" != "${expected_identity}" ]]; then
    echo "${member_name} reported an unexpected allocator identity: ${reported_identity}" >&2
    return 1
  fi
  if [[ "${member_family}" == mimalloc ]]; then
    python3 scripts/lib/reproducible_c_clock.py verify \
      --artifact "${member_artifact}" >/dev/null
  fi
  digest="$(sha256sum -- "${member_artifact}")"
  digest="${digest%% *}"
  echo "MUSL ALLOCATOR MEMBER PASS: family=${member_family} name=${member_name} arch=${member_arch} sha256=${digest} identity=${reported_identity}"
}
