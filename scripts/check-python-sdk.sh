#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cmp mkdir mktemp mypy python3 rm ruff sha256sum

pushd sdk/python >/dev/null
ruff check .
ruff format --check .
mypy
PYTHONPATH=src python3 -m pytest
popd >/dev/null

mkdir -p target/client-sdk
first="$(mktemp -d target/client-sdk/python-dist-a.XXXXXX)"
second="$(mktemp -d target/client-sdk/python-dist-b.XXXXXX)"
smoke="$(mktemp -d target/client-sdk/python-smoke.XXXXXX)"
cleanup() {
  rm -rf "${first}" "${second}" "${smoke}"
}
trap cleanup EXIT

SOURCE_DATE_EPOCH=1700000000 ./scripts/build-python-sdk.sh "${first}"
SOURCE_DATE_EPOCH=1700000000 ./scripts/build-python-sdk.sh "${second}"
for artifact in cogniviumdb-0.1.0-py3-none-any.whl cogniviumdb-0.1.0.tar.gz; do
  cmp "${first}/${artifact}" "${second}/${artifact}"
done
sha256sum "${first}"/*

python3 -m venv --system-site-packages "${smoke}/venv"
"${smoke}/venv/bin/python" -m pip install --no-deps --no-index \
  "${first}/cogniviumdb-0.1.0-py3-none-any.whl"
"${smoke}/venv/bin/python" -c \
  'import cogniviumdb; assert cogniviumdb.PROTOCOL_VERSION == "1"'

echo 'PYTHON SDK PASS: lint, strict typing, tests, reproducible artifacts and offline smoke'
