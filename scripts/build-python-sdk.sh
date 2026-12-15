#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cp gzip mkdir mktemp mv python3 rm tar

if [[ "$#" -ne 1 ]]; then
  echo "usage: $0 OUTPUT_DIRECTORY" >&2
  exit 2
fi

repo_root="$(pwd -P)"
output="$1"
mkdir -p "${output}"
output="$(cd "${output}" && pwd -P)"
wheel="${output}/cogniviumdb-0.1.0-py3-none-any.whl"
sdist="${output}/cogniviumdb-0.1.0.tar.gz"
if [[ -e "${wheel}" || -e "${sdist}" ]]; then
  echo "Python SDK output artifacts already exist in ${output}" >&2
  exit 2
fi

mkdir -p target/client-sdk
workspace="$(mktemp -d target/client-sdk/python-build.XXXXXX)"
workspace="${repo_root}/${workspace}"
cleanup() {
  rm -rf "${workspace}"
}
trap cleanup EXIT

epoch="${SOURCE_DATE_EPOCH:-1700000000}"
export SOURCE_DATE_EPOCH="${epoch}"
mkdir -p \
  "${workspace}/source/src/cogniviumdb" \
  "${workspace}/source/src/cognivium/query/v1" \
  "${workspace}/source/tests"
cp sdk/python/LICENSE sdk/python/README.md sdk/python/pyproject.toml "${workspace}/source/"
cp sdk/python/src/cogniviumdb/*.py sdk/python/src/cogniviumdb/py.typed \
  "${workspace}/source/src/cogniviumdb/"
cp sdk/python/src/cognivium/__init__.py "${workspace}/source/src/cognivium/"
cp sdk/python/src/cognivium/query/__init__.py "${workspace}/source/src/cognivium/query/"
cp sdk/python/src/cognivium/query/v1/*.py sdk/python/src/cognivium/query/v1/*.pyi \
  "${workspace}/source/src/cognivium/query/v1/"
cp sdk/python/tests/*.py "${workspace}/source/tests/"
pushd "${workspace}/source" >/dev/null
python3 -m pip wheel --no-deps --no-build-isolation --wheel-dir "${workspace}/raw" .
python3 -c 'import setuptools.build_meta as backend, sys; backend.build_sdist(sys.argv[1])' \
  "${workspace}/raw"
popd >/dev/null

mkdir -p "${workspace}/unpacked"
tar -xzf "${workspace}/raw/cogniviumdb-0.1.0.tar.gz" -C "${workspace}/unpacked"
tar --sort=name --mtime="@${epoch}" --owner=0 --group=0 --numeric-owner \
  -C "${workspace}/unpacked" -cf "${workspace}/cogniviumdb-0.1.0.tar" cogniviumdb-0.1.0
gzip -n -9 "${workspace}/cogniviumdb-0.1.0.tar"
mv "${workspace}/raw/cogniviumdb-0.1.0-py3-none-any.whl" "${wheel}"
mv "${workspace}/cogniviumdb-0.1.0.tar.gz" "${sdist}"

python3 sdk/python/tests/test_distribution_validation_support.py "${wheel}" "${sdist}"
