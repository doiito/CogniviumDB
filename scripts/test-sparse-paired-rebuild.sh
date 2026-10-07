#!/usr/bin/env bash
# Explicit offline production-profile test harness; never a service SLA claim.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
source scripts/lib/gates.sh
require_gate_tools python3 cargo rustc git stat sha256sum
exec python3 scripts/lib/sparse_pair_launch.py "$@"
