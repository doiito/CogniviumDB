#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cmp mkdir mktemp mypy python3 rm ruff sha256sum

python3 scripts/check-python-grpc-generated.py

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

python3 -m pip install --no-deps --no-index --target "${smoke}/site" \
  "${first}/cogniviumdb-0.1.0-py3-none-any.whl"
python3 -I -c \
  'import pathlib, sys; root = pathlib.Path(sys.argv[1]).resolve(); sys.path.insert(0, str(root)); import cogniviumdb; origin = pathlib.Path(cogniviumdb.__file__).resolve(); assert origin.is_relative_to(root), (origin, root); assert cogniviumdb.PROTOCOL_VERSION == "1"' \
  "${smoke}/site"

python3 -I -c \
  'import pathlib, sys; root = pathlib.Path(sys.argv[1]).resolve(); sys.path.insert(0, str(root)); from cognivium.query.v1 import query_pb2; from cogniviumdb.grpc_query import AsyncGrpcQueryClient, GrpcQueryClient; request = query_pb2.StreamPagesRequest(query_json=b"{}", page_rows=1, execution=query_pb2.StreamPagesRequest.MATERIALIZED); assert request.page_rows == 1; assert GrpcQueryClient.__module__ == "cogniviumdb.grpc_query"; assert AsyncGrpcQueryClient.__module__ == "cogniviumdb.grpc_query"' \
  "${smoke}/site"

python3 -I -c \
  'import importlib.abc, pathlib, sys; root = pathlib.Path(sys.argv[1]).resolve(); sys.path.insert(0, str(root)); blocker = type("BlockGrpc", (importlib.abc.MetaPathFinder,), {"find_spec": lambda self, fullname, path=None, target=None: (_ for _ in ()).throw(AssertionError(fullname)) if fullname == "grpc" or fullname.startswith("grpc.") else None})(); sys.meta_path.insert(0, blocker); import cogniviumdb; assert cogniviumdb.PROTOCOL_VERSION == "1"' \
  "${smoke}/site"

echo 'PYTHON SDK PASS: lint, strict typing, tests, reproducible artifacts and offline smoke'
