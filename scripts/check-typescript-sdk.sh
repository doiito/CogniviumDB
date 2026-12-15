#!/usr/bin/env bash
set -euo pipefail
source ./scripts/lib/gates.sh
require_gate_tools cmp mkdir mktemp node npm python3 rm sha256sum

repo_root="$(pwd -P)"
mkdir -p target/client-sdk/npm-cache
export npm_config_cache="${repo_root}/target/client-sdk/npm-cache"

python3 scripts/check-typescript-grpc-schema.py

if [[ ! -d sdk/typescript/node_modules ]]; then
  echo 'TypeScript SDK dependencies missing: run npm ci --prefix sdk/typescript --ignore-scripts' >&2
  exit 127
fi

node_major="$(node -p 'Number(process.versions.node.split(".")[0])')"
if (( node_major < 20 )); then
  echo "TypeScript SDK requires Node.js 20+, found $(node --version)" >&2
  exit 1
fi

pushd sdk/typescript >/dev/null
npm run lint
npm test
npm audit --omit=dev --offline
popd >/dev/null

mkdir -p target/client-sdk
first="$(mktemp -d target/client-sdk/typescript-dist-a.XXXXXX)"
second="$(mktemp -d target/client-sdk/typescript-dist-b.XXXXXX)"
smoke="$(mktemp -d target/client-sdk/typescript-smoke.XXXXXX)"
first="${repo_root}/${first}"
second="${repo_root}/${second}"
smoke="${repo_root}/${smoke}"
cleanup() {
  rm -rf "${first}" "${second}" "${smoke}"
}
trap cleanup EXIT

./scripts/build-typescript-sdk.sh "${first}"
./scripts/build-typescript-sdk.sh "${second}"
cmp "${first}/cogniviumdb-0.1.0.tgz" "${second}/cogniviumdb-0.1.0.tgz"
sha256sum "${first}/cogniviumdb-0.1.0.tgz"

npm install --prefix "${smoke}" --ignore-scripts --offline --no-audit --no-fund \
  "${first}/cogniviumdb-0.1.0.tgz" >/dev/null
node --input-type=module -e \
  "import('${smoke}/node_modules/cogniviumdb/dist/index.js').then(m => { if (m.PROTOCOL_VERSION !== '1') process.exit(1) })"

echo 'TYPESCRIPT SDK PASS: strict compile, lint, tests, reproducible package and offline smoke'
