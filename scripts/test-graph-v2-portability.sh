#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
configure_native_gcc_14_2

mode="${1:-}"
fixture_root="${2:-}"

if [[ "${fixture_root}" != /* || "${fixture_root}" == / ]]; then
  echo 'graph v2 fixture root must be an absolute non-root path' >&2
  exit 2
fi

case "${mode}" in
  produce)
    if [[ "$#" -ne 2 || -e "${fixture_root}" || ! -d "$(dirname "${fixture_root}")" ]]; then
      echo 'usage: test-graph-v2-portability.sh produce <nonexistent-absolute-directory>' >&2
      exit 2
    fi
    COGNIVIUM_GRAPH_V2_FIXTURE_ROOT="${fixture_root}" \
      cargo test --locked -p cognivium-index-graph-analytics --test portable_v2 \
      -- --ignored --exact produce_portable_graph_v2_fixture
    ;;
  consume)
    local_root="${3:-}"
    source_arch="${4:-}"
    if [[ "$#" -ne 4 || ! -d "${fixture_root}" || "${local_root}" != /* || ! -d "${local_root}" ]]; then
      echo 'usage: test-graph-v2-portability.sh consume <peer-directory> <local-directory> <source-architecture>' >&2
      exit 2
    fi
    case "${source_arch}" in
      x86-64 | arm64) ;;
      *)
        echo 'source architecture must be x86-64 or arm64' >&2
        exit 2
        ;;
    esac
    COGNIVIUM_GRAPH_V2_FIXTURE_ROOT="${fixture_root}" \
    COGNIVIUM_GRAPH_V2_LOCAL_FIXTURE_ROOT="${local_root}" \
    COGNIVIUM_GRAPH_V2_SOURCE_ARCH="${source_arch}" \
    COGNIVIUM_CRC32_KERNEL=portable \
      cargo test --locked -p cognivium-index-graph-analytics --test portable_v2 \
      -- --ignored --exact consume_portable_graph_v2_fixture
    ;;
  *)
    echo 'usage: test-graph-v2-portability.sh <produce|consume> ...' >&2
    exit 2
    ;;
esac
