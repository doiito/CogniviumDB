#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools rg find grep sort wc cargo python3 rustc cut sed

max_source_lines=3000
source_files="$(find src crates sdk scripts tests \
  \( -type d \( -name node_modules -o -name dist -o -name dist-tests \) -prune \) -o \
  \( -type f \( -name '*.rs' -o -name '*.go' -o -name '*.java' -o -name '*.ts' -o -name '*.mjs' -o -name '*.c' -o -name '*.h' -o -name '*.sh' -o -name '*.py' \) -print \) \
  | sort)"
while IFS= read -r source_file; do
  source_lines="$(wc -l <"${source_file}")"
  if (( source_lines > max_source_lines )); then
    echo "architecture violation: ${source_file} has ${source_lines} lines; maximum is ${max_source_lines}" >&2
    exit 1
  fi
done <<<"${source_files}"

gate_reject_matches 'architecture violation: a foundation crate depends on a concrete or high-level crate' \
  -n 'cognivium-index-memory|cognivium-index-catalog|cognivium-storage-local|cogniviumdb' \
  crates/index-api/Cargo.toml \
  crates/index-testkit/Cargo.toml \
  crates/learned-sparse-model/Cargo.toml \
  crates/learned-sparse-cache/Cargo.toml \
  crates/learned-sparse-fastembed/Cargo.toml \
  crates/index-sparse-core/Cargo.toml \
  crates/index-sparse-paged/Cargo.toml \
  crates/ranking/Cargo.toml \
  crates/analyzer-unicode/Cargo.toml \
  crates/index-artifact-local/Cargo.toml \
  crates/index-bm25/Cargo.toml \
  crates/vector-graph/Cargo.toml \
  crates/vector-rabitq-kernel/Cargo.toml \
  crates/vector-rabitq/Cargo.toml \
  crates/vector-rabitq-graph/Cargo.toml \
  crates/index-ann/Cargo.toml \
  crates/query/Cargo.toml \
  crates/semantic/Cargo.toml \
  crates/resource-api/Cargo.toml \
  crates/client/Cargo.toml \
  crates/mcp-server/Cargo.toml \
  crates/storage-api/Cargo.toml \
  crates/storage-columnar/Cargo.toml \
  crates/storage-delta/Cargo.toml \
  crates/scalar/Cargo.toml \
  crates/types/Cargo.toml \
  crates/auth-token/Cargo.toml \
  crates/policy/Cargo.toml \
  crates/policy-floor/Cargo.toml \
  crates/authenticated-map/Cargo.toml \
  crates/credentials/Cargo.toml \
  crates/private-file/Cargo.toml \
  crates/transport-tls/Cargo.toml \
  crates/common/Cargo.toml \
  crates/page-codec/Cargo.toml \
  crates/membership/Cargo.toml \
  crates/interval/Cargo.toml \
  crates/ordered-statistics/Cargo.toml \
  crates/persistent-map/Cargo.toml \
  crates/wal/Cargo.toml \
  crates/backup-local/Cargo.toml \
  crates/recovery-pack-local/Cargo.toml

gate_reject_matches 'architecture violation: unsafe block in a safe foundation crate' \
  -n 'unsafe[[:space:]]*\{' \
  crates/common \
  crates/credentials \
  crates/private-file \
  crates/policy-floor \
  crates/authenticated-map \
  crates/authenticated-map-storage \
  crates/transport-tls \
  crates/auth-token \
  crates/integer-codec \
  crates/page-codec \
  crates/membership \
  crates/interval \
  crates/ordered-statistics \
  crates/persistent-map \
  crates/scalar \
  crates/types \
  crates/storage-api \
  crates/storage-columnar \
  crates/storage-delta \
  crates/storage-local \
  crates/index-api \
  crates/index-testkit \
  crates/learned-sparse-model \
  crates/learned-sparse-cache \
  crates/learned-sparse-fastembed \
  crates/index-sparse-core \
  crates/index-sparse-paged \
  crates/ranking \
  crates/analyzer-unicode \
  crates/index-artifact-local \
  crates/index-bm25 \
  crates/vector-graph \
  crates/vector-rabitq \
  crates/vector-rabitq-graph \
  crates/index-ann \
  crates/query \
  crates/semantic \
  crates/index-catalog \
  crates/index-scalar \
  crates/resource-api \
  crates/client \
  crates/mcp-server \
  crates/wal \
  crates/backup-local \
  crates/recovery-pack-local

gate_reject_matches 'architecture violation: signed token core depends on a network or application layer' \
  -n '^(cogniviumdb|cognivium-client|reqwest|tokio|axum|actix-web)[[:space:]]*=' \
  crates/auth-token/Cargo.toml

gate_reject_matches 'architecture violation: credential core depends on a network or application layer' \
  -n '^(cogniviumdb|cognivium-client|reqwest|tokio|axum|actix-web)[[:space:]]*=' \
  crates/credentials/Cargo.toml

gate_reject_matches 'architecture violation: private-file core depends on a network or application layer' \
  -n '^(cogniviumdb|cognivium-client|cognivium-mcp|reqwest|tokio|axum|actix-web)[[:space:]]*=' \
  crates/private-file/Cargo.toml

gate_reject_matches 'architecture violation: policy floor core depends on a network or application layer' \
  -n '^(cogniviumdb|cognivium-client|cognivium-mcp|reqwest|tokio|axum|actix-web)[[:space:]]*=' \
  crates/policy-floor/Cargo.toml

gate_reject_matches 'architecture violation: transport TLS core depends on an application or HTTP client layer' \
  -n '^(cogniviumdb|cognivium-client|cognivium-mcp|reqwest|axum|actix-web)[[:space:]]*=' \
  crates/transport-tls/Cargo.toml

gate_reject_matches 'architecture violation: sparse document reuse must remain producer-neutral' \
  -n 'cognivium-learned-sparse-fastembed|cognivium-learned-sparse-model|cognivium-storage-|^ort[[:space:]]*=|^fastembed[[:space:]]*=' \
  crates/learned-sparse-cache/Cargo.toml

gate_reject_matches 'architecture violation: retention logical API depends on a physical implementation' \
  -n 'cognivium[-_](retention[-_](paged|runtime|catalog)|index[-_]api|page[-_]codec|persistent[-_]map|external[-_]sort)' \
  crates/retention-api/Cargo.toml crates/retention-api/src
gate_reject_matches 'architecture violation: retention control contract depends on an implementation' \
  -n 'cognivium[-_](retention[-_](paged|runtime|catalog)|index[-_]api|storage|page[-_]codec|persistent[-_]map|external[-_]sort)' \
  crates/retention-control-api/Cargo.toml crates/retention-control-api/src
gate_reject_matches 'architecture violation: pure retention projection depends on a physical implementation' \
  -n 'cognivium_retention_paged|cognivium_persistent_map|cognivium_page_codec' \
  src/engine/retention_projection/source.rs src/engine/retention_projection/delta.rs \
  src/engine/retention_projection/catch_up.rs src/engine/retention_projection/catch_up \
  src/engine/retention_projection/capture.rs

gate_reject_matches 'architecture violation: retention runtime depends on a physical implementation or catalog' \
  -n 'cognivium[-_](retention[-_](paged|catalog)|page[-_]codec|persistent[-_]map|storage[-_]local)' \
  crates/retention-runtime/Cargo.toml crates/retention-runtime/src
gate_reject_matches 'architecture violation: retention Engine state/config/open must use the factory SPI' \
  -n 'cognivium_retention_paged|PagedRetention' \
  src/engine/retention_runtime/state.rs src/engine/retention_runtime/config.rs \
  src/engine/retention_runtime/open.rs src/engine/retention_runtime/candidate.rs \
  src/engine/retention_runtime/state/refresh.rs

gate_reject_matches 'architecture violation: catch-up bypasses candidate/provider lifecycle SPI' \
  -n 'cognivium_retention_paged|PagedRetention|LocalArtifactStore|std::fs::|fs::remove|\.records\(' \
  src/engine/retention_control/catch_up.rs \
  src/engine/retention_control/catch_up/consume.rs \
  src/engine/retention_control/catch_up/response.rs

gate_reject_matches 'architecture violation: terminal control bypasses provider or artifact resource SPI' \
  -n 'cognivium_retention_paged|PagedRetention|LocalArtifactStore|std::fs::|fs::remove' \
  src/engine/retention_control/terminal.rs \
  src/engine/retention_control/terminal/receipt.rs \
  src/engine/retention_control/terminal/replay.rs

gate_reject_matches 'architecture violation: retention plan bypasses provider or artifact SPI' \
  -n 'cognivium_retention_paged|PagedRetention|LocalArtifactStore|std::fs::|fs::remove|claim_reclamation|\.records\(' \
  src/engine/retention_control/plan.rs src/engine/retention_control/plan/cursor.rs \
  src/engine/retention_control/plan/receipt.rs src/engine/retention_control/plan/snapshot.rs

gate_reject_matches 'architecture violation: readonly reclamation probe obtains mutation authority' \
  -n 'require_writable\(|capture_write_operation\(|quarantine\(|GenerationProtection::acquire' \
  crates/index-artifact-local/src/reclamation_probe.rs

gate_reject_matches 'architecture violation: retention HTTP lifecycle bypasses Database controls' \
  -n 'cognivium_retention_paged|PagedRetention|LocalArtifactStore|std::fs::|claim_reclamation|\.records\(' \
  src/api/retention/plan.rs src/api/retention/terminal.rs

gate_reject_matches 'architecture violation: HTTP catch-up bypasses native capability or extends lifetimes unsafely' \
  -n 'cognivium_retention_paged|PagedRetention|LocalArtifactStore|std::fs::|claim_reclamation|\.records\(|unsafe[[:space:]]*\{|transmute' \
  src/api/retention/catch_up.rs src/api/retention/catch_up

gate_reject_matches 'architecture violation: unsafe escaped RaBitQ architecture adapters' \
  -n 'unsafe[[:space:]]*\{|unsafe[[:space:]]+fn|unsafe[[:space:]]+extern|unsafe[[:space:]]+impl|unsafe[[:space:]]+trait' \
  crates/vector-rabitq-kernel/src/lib.rs \
  crates/vector-rabitq-kernel/src/portable.rs

rabitq_kernel_unsafe_files=()
while IFS= read -r rabitq_kernel_file; do
  rabitq_kernel_status=0
  grep -Eq \
    'unsafe[[:space:]]*\{|unsafe[[:space:]]+fn|unsafe[[:space:]]+extern|unsafe[[:space:]]+impl|unsafe[[:space:]]+trait' \
    "${rabitq_kernel_file}" || rabitq_kernel_status=$?
  if (( rabitq_kernel_status == 0 )); then
    rabitq_kernel_unsafe_files+=("${rabitq_kernel_file}")
  elif (( rabitq_kernel_status != 1 )); then
    echo "architecture unsafe-boundary scan failed for ${rabitq_kernel_file} (exit ${rabitq_kernel_status})" >&2
    exit "${rabitq_kernel_status}"
  fi
done < <(find crates/vector-rabitq-kernel/src -type f -name '*.rs' -print | sort)
rabitq_kernel_unsafe_files="$(printf '%s\n' "${rabitq_kernel_unsafe_files[@]}")"
expected_rabitq_kernel_unsafe_files=$'crates/vector-rabitq-kernel/src/arm.rs\ncrates/vector-rabitq-kernel/src/x86.rs'
if [[ "${rabitq_kernel_unsafe_files}" != "${expected_rabitq_kernel_unsafe_files}" ]]; then
  echo 'architecture violation: RaBitQ unsafe must remain isolated to the audited ARM and x86 adapters' >&2
  echo "${rabitq_kernel_unsafe_files}" >&2
  exit 1
fi

gate_reject_matches 'architecture violation: C ABI unsafe escaped the audited adapter modules' \
  -n 'unsafe[[:space:]]*\{|unsafe[[:space:]]+fn|unsafe[[:space:]]+extern' \
  crates/ffi/src/lib.rs \
  crates/ffi/src/budget.rs \
  crates/ffi/src/failure.rs \
  crates/ffi/src/registry.rs \
  crates/ffi/src/security.rs \
  crates/ffi/src/types.rs
if sed '/^#\[cfg(test)\]/,$d' crates/ffi/src/dispatch.rs \
  | rg -n 'unsafe[[:space:]]*\{|unsafe[[:space:]]+fn|unsafe[[:space:]]+extern'; then
  echo 'architecture violation: production FFI dispatch contains unsafe outside the audited adapter modules' >&2
  exit 1
fi

cargo metadata --offline --no-deps --format-version 1 \
  | python3 ./scripts/check-page-codec-dependency.py

cargo metadata --offline --no-deps --format-version 1 \
  | python3 ./scripts/check-authenticated-map-dependencies.py

gate_reject_matches 'architecture violation: acceptance scripts must bind actual Cargo artifacts' \
  -n 'target/production' \
  scripts/check-client-abi.sh scripts/check-mcp-server.sh \
  scripts/test-client-sdk-e2e.sh scripts/test-mcp-server-e2e.sh \
  scripts/test-encrypted-multi-database-tls.sh \
  scripts/test-authorization-reload-e2e.sh \
  scripts/test-oidc-authorization-e2e.sh \
  scripts/test-oidc-nonfunctional.sh \
  scripts/test-oidc-failure-soak.sh \
  scripts/test-authorization-fuzz.sh \
  scripts/test-inbound-tls-fuzz.sh \
  scripts/test-inbound-tls-performance.sh \
  scripts/test-oidc-miri.sh \
  scripts/test-e2e.sh scripts/test-admission-e2e.sh scripts/test-source-pressure-e2e.sh \
  scripts/test-portable-backup.sh scripts/test-product-crash-recovery-e2e.sh \
  scripts/run-musl-allocator-correctness.sh scripts/run-musl-allocator-performance.sh \
  scripts/run-musl-allocator-performance-cgroup.sh scripts/run-musl-allocator-pressure.sh \
  scripts/build-grpc-performance-musl-mimalloc.sh \
  scripts/run-grpc-performance-production.sh \
  scripts/bench.sh scripts/bench-claim-batch-hdd.sh
python3 ./scripts/check-api-authorization.py
gate_reject_matches 'architecture violation: storage CRC must use the common checksum adapter' \
  -n 'crc32fast::|^crc32fast[[:space:]]*=' src crates/wal crates/storage-columnar crates/storage-delta crates/storage-local crates/recovery-pack-local Cargo.toml
gate_reject_matches 'architecture violation: engine query results must use QueryRowCollector' \
  -n 'let[[:space:]]+mut[[:space:]]+rows[[:space:]]*=[[:space:]]*Vec::new\(\)' \
  src/engine/query.rs src/engine/query
./scripts/check-rust-toolchain.sh
echo 'ARCHITECTURE PASS: cross-language source size, dependency direction and safe-core boundaries'
