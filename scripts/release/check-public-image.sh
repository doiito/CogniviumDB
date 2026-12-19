#!/usr/bin/env bash
set -euo pipefail
: "${VERSION:?}" "${GITHUB_REPOSITORY:?}"
registry="ghcr.io/${GITHUB_REPOSITORY,,}"
export DOCKER_CONFIG
DOCKER_CONFIG="$(mktemp -d)"
trap 'rm -rf -- "$DOCKER_CONFIG"' EXIT
if ! docker buildx imagetools inspect "$registry:$VERSION" --raw >"$DOCKER_CONFIG/index.json"; then
  echo "Check GHCR package visibility. A first push can create a private package." >&2
  exit 1
fi
jq -e '([.manifests[].platform | [.os,.architecture]] | sort) ==
  [["linux","amd64"],["linux","arm64"]]' "$DOCKER_CONFIG/index.json" >/dev/null
digest="$(docker buildx imagetools inspect "$registry:$VERSION" | awk '/^Digest:/ && !seen++ {print $2}')"
[[ "$digest" =~ ^sha256:[a-f0-9]{64}$ ]]
if [[ -n "${EXPECTED_DIGEST:-}" ]]; then test "$digest" = "$EXPECTED_DIGEST"; fi
docker pull --platform linux/amd64 "$registry@$digest"
docker pull --platform linux/arm64 "$registry@$digest"
echo "Anonymous dual-architecture pull passed for $registry@$digest"
