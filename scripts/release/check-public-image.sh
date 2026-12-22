#!/usr/bin/env bash
set -euo pipefail
: "${VERSION:?}" "${GITHUB_REPOSITORY:?}"
registry="ghcr.io/${GITHUB_REPOSITORY,,}"
export DOCKER_CONFIG
DOCKER_CONFIG="$(mktemp -d)"
trap 'rm -rf -- "$DOCKER_CONFIG"' EXIT
if ! digest="$(docker buildx imagetools inspect "$registry:$VERSION" | awk '/^Digest:/ && !seen++ {print $2}')"; then
  echo "Check GHCR package visibility. A first push can create a private package." >&2
  exit 1
fi
[[ "$digest" =~ ^sha256:[a-f0-9]{64}$ ]]
if [[ -n "${EXPECTED_DIGEST:-}" ]]; then
  test "$digest" = "$EXPECTED_DIGEST"
  channel=latest
  if [[ $VERSION == *-preview.* ]]; then channel=preview; fi
  test "$(docker buildx imagetools inspect "$registry:$channel" | awk '/^Digest:/ && !seen++ {print $2}')" = "$digest"
fi
docker buildx imagetools inspect "$registry@$digest" --raw >"$DOCKER_CONFIG/index.json"
jq -e '([.manifests[].platform | [.os,.architecture]] | sort) ==
  [["linux","amd64"],["linux","arm64"]] and
  ([.manifests[].digest] | unique | length) == 2' "$DOCKER_CONFIG/index.json" >/dev/null
# The classic Docker store cannot bind one index digest to two local images.
# Pin the immutable manifest for each platform and check its actual config.
for arch in amd64 arm64; do
  child="$(jq -er --arg arch "$arch" '.manifests[] | select(.platform.architecture == $arch) | .digest' "$DOCKER_CONFIG/index.json")"
  [[ "$child" =~ ^sha256:[a-f0-9]{64}$ ]]
  image="$registry@$child"
  docker pull --platform "linux/$arch" "$image"
  test "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$image")" = "linux/$arch"
  test "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.version"}}' "$image")" = "$VERSION"
  if [[ -n "${EXPECTED_DIGEST:-}" ]]; then
    test "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$image")" = "$GITHUB_SHA"
  fi
done
echo "Anonymous dual-architecture pull passed for $registry@$digest"
