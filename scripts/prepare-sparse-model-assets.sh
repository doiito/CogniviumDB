#!/usr/bin/env bash
# Explicit, networked test preparation only. Product startup never invokes this.
set -euo pipefail
script_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${script_root}/scripts/lib/gates.sh"
require_gate_tools curl jq sha256sum git stat tar mktemp uname
if [[ $# != 1 || "$1" != /* || ! -d "$1" ]]; then
  echo "usage: $0 EXISTING_ABSOLUTE_PERSISTENT_ASSET_PARENT" >&2
  exit 2
fi
if [[ "$(stat -f -c %T "$1")" == tmpfs ]]; then
  echo "model preparation requires a persistent filesystem" >&2
  exit 2
fi
asset_lock="${script_root}/tests/fixtures/sparse-model-assets.json"
native_arch="$(uname -m)"
runtime_name="$(jq -er --arg arch "${native_arch}" '.runtime.assets[$arch].name' "${asset_lock}")"
runtime_sha="$(jq -er --arg arch "${native_arch}" '.runtime.assets[$arch].sha256' "${asset_lock}")"
runtime_bytes="$(jq -er --arg arch "${native_arch}" '.runtime.assets[$arch].bytes' "${asset_lock}")"
model_repository="$(jq -er '.model.repository' "${asset_lock}")"
model_revision="$(jq -er '.model.revision' "${asset_lock}")"
asset_root="$(mktemp -d "$1/sparse-real-model.XXXXXXXX")"
echo "Retained test asset directory: ${asset_root}" >&2
mkdir "${asset_root}/model"
while IFS=$'\t' read -r name bytes algorithm expected; do
  destination="${asset_root}/model/${name}"
  curl --fail --location --silent --show-error --retry 2 --connect-timeout 20 --max-time 900 \
    "${model_repository}/resolve/${model_revision}/${name}" --output "${destination}"
  [[ "$(stat -c %s "${destination}")" == "${bytes}" ]]
  case "${algorithm}" in
    sha256) actual="$(sha256sum "${destination}")"; actual="${actual%% *}" ;;
    git-blob-sha1) actual="$(git -c extensions.objectFormat=sha1 hash-object --no-filters "${destination}")" ;;
    *) echo "unsupported pinned digest" >&2; exit 2 ;;
  esac
  [[ "${actual}" == "${expected}" ]] || { echo "asset digest mismatch: ${name}" >&2; exit 1; }
done < <(jq -r '.model.files[] | [.name,.bytes,.algorithm,.digest] | @tsv' "${asset_lock}")
archive="${asset_root}/${runtime_name}"
curl --fail --location --silent --show-error --retry 2 --connect-timeout 20 --max-time 300 \
  "https://github.com/microsoft/onnxruntime/releases/download/v1.30.0/${runtime_name}" --output "${archive}"
[[ "$(stat -c %s "${archive}")" == "${runtime_bytes}" ]]
actual="$(sha256sum "${archive}")"; actual="${actual%% *}"
[[ "${actual}" == "${runtime_sha}" ]] || { echo "runtime archive digest mismatch" >&2; exit 1; }
# Extract only after matching the official immutable archive identity. Keep notices.
tar --extract --gzip --file "${archive}" --directory "${asset_root}" --no-same-owner
printf '%s\n' "${asset_root}"
