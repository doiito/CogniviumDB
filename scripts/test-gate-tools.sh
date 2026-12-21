#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2
require_gate_tools cargo find sort wc python3

if require_gate_tools cognivium_intentionally_missing_gate_tool_0051 2>/dev/null; then
  echo 'missing prerequisite was accepted' >&2
  exit 1
fi

# Child scripts inherit only this scanner stub, not a production bypass flag.
rg() { return "${gate_test_status}"; }
export -f rg
for gate_test_status in 0 1 2 127; do
  export gate_test_status
  for gate_test_script in ./scripts/check-architecture.sh ./scripts/check-formal-docs.sh; do
    gate_test_result=0
    gate_test_output="$("${gate_test_script}" 2>&1)" || gate_test_result=$?
    if (( gate_test_status == 1 )); then
      test "${gate_test_result}" = 0
      [[ "${gate_test_output}" == *'PASS:'* ]]
    else
      test "${gate_test_result}" != 0
      [[ "${gate_test_output}" != *'PASS:'* ]]
    fi
  done
done
unset -f rg
cargo() {
  if [[ "$1" == tree ]]; then
    # The self-test checks scanner logic, not the host's populated Cargo cache.
    # The real dependency graph is checked again by test-publication-faults.sh.
    if [[ "${publication_gate_case}" == healthy ]]; then
      echo 'cogniviumdb v0.1.0 default'
      return 0
    fi
    if [[ "${publication_gate_case}" == dependency ]]; then
      echo 'cognivium-storage-local v0.1.0 fault-injection'
      return 0
    fi
    if [[ "${publication_gate_case}" == command_failure ]]; then
      return 2
    fi
  fi
  command cargo "$@"
}
export -f cargo
for publication_gate_case in healthy dependency command_failure; do
  export publication_gate_case
  publication_gate_status=0
  publication_gate_output="$(./scripts/check-publication-feature.sh 2>&1)" || publication_gate_status=$?
  if [[ "${publication_gate_case}" == healthy ]]; then
    if [[ "${publication_gate_status}" != 0 || "${publication_gate_output}" != *'PASS:'* ]]; then
      echo "publication gate self-test healthy case failed (exit ${publication_gate_status}): ${publication_gate_output}" >&2
      exit 1
    fi
  else
    if [[ "${publication_gate_status}" == 0 || "${publication_gate_output}" == *'PASS:'* ]]; then
      echo "publication gate self-test accepted ${publication_gate_case}: ${publication_gate_output}" >&2
      exit 1
    fi
  fi
done
unset -f cargo
python3 ./scripts/tests/test_cargo_artifacts.py
python3 ./scripts/tests/test_cargo_target_owner.py
python3 ./scripts/tests/test_cargo_target_owner_real.py
bash ./scripts/tests/test_gate_initial_ownership.sh
python3 ./scripts/tests/test_build_target_owner.py
python3 ./scripts/tests/test_cargo_artifacts_real.py
python3 ./scripts/tests/test_cargo_bundles.py
python3 ./scripts/tests/test_cargo_bundles_real.py
python3 ./scripts/tests/test_retention_control_gate.py
python3 ./scripts/tests/test_tls_performance_acceptance.py
python3 ./scripts/tests/test_capacity_guard.py
python3 ./scripts/tests/test_allocator_identity.py
python3 ./scripts/tests/test_reproducible_c_clock.py
python3 ./scripts/tests/test_sealed_artifacts.py
python3 ./scripts/tests/test_production_supply_chain.py
python3 ./scripts/tests/test_allocator_correctness.py
python3 ./scripts/tests/test_allocator_performance.py
python3 ./scripts/tests/test_allocator_performance_cgroup_runner.py
python3 ./scripts/tests/test_grpc_performance.py
python3 ./scripts/tests/test_grpc_performance_runner.py
python3 ./scripts/tests/test_allocator_cgroup.py
python3 ./scripts/tests/test_allocator_cgroup_exec.py
python3 ./scripts/tests/test_allocator_pressure.py
python3 ./scripts/tests/test_musl_allocator_pressure_workload.py
python3 ./scripts/tests/test_allocator_pressure_runner.py
python3 ./scripts/tests/test_sparse_pair_launch.py
python3 ./scripts/tests/test_sparse_pair_acceptance.py
./scripts/tests/test_native_gcc_root.sh
./scripts/tests/test_musl_mimalloc_gate.sh
./scripts/tests/test_java_source_encoding.sh
bash ./scripts/tests/test_java_tls_diagnostics.sh
./scripts/tests/test_pinned_source.sh
./scripts/tests/test_product_artifacts.sh
./scripts/tests/test_sealed_product_flow.sh
python3 ./scripts/check-page-codec-dependency.py --self-test
./scripts/test-native-architecture.sh
if ./scripts/run-generation-scrub-native-interchange.sh unknown >/dev/null 2>&1; then
  echo 'generation scrub interchange accepted an unknown mode' >&2
  exit 1
fi
if COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE=/tmp/forbidden \
  ./scripts/run-generation-scrub-native-interchange.sh produce >/dev/null 2>&1; then
  echo 'generation scrub interchange accepted /tmp evidence' >&2
  exit 1
fi
if COGNIVIUM_GENERATION_SCRUB_INTERCHANGE_BUNDLE=/dev/shm/forbidden \
  ./scripts/run-generation-scrub-native-interchange.sh produce >/dev/null 2>&1; then
  echo 'generation scrub interchange accepted tmpfs evidence' >&2
  exit 1
fi
echo 'GATE TOOL TEST PASS: only no-match passes; matches, missing tools, scanner failures and native architecture mismatch block'
