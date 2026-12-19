#!/usr/bin/env bash
set -euo pipefail
: "${VERSION:?}" "${GITHUB_SHA:?}" "${GITHUB_REPOSITORY:?}" "${GH_TOKEN:?}"
bash scripts/release/version.sh "$VERSION" >/dev/null
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
test "$GITHUB_REPOSITORY" = doiito/CogniviumDB
case "$GITHUB_REF" in
  refs/heads/main|refs/tags/"$VERSION") ;;
  *) exit 1 ;;
esac
repo="repos/$GITHUB_REPOSITORY"
current="$(gh api "$repo/branches/main" --jq .commit.sha)"
test "$current" = "$GITHUB_SHA" || { echo "Only publish the current main revision" >&2; exit 1; }
tags="$(gh api "$repo/git/matching-refs/tags/$VERSION" --jq '.[] | [.ref,.object.sha] | @tsv')"
while read -r ref sha; do
  if [[ "$ref" == "refs/tags/$VERSION" ]]; then
    test "$(gh api "$repo/commits/$VERSION" --jq .sha)" = "$GITHUB_SHA"
  fi
done <<< "$tags"
existing="$(gh api "$repo/releases" --paginate --jq '.[] | .tag_name')"
if grep -Fxq "$VERSION" <<< "$existing"; then
  echo "A release for this version already exists" >&2
  exit 1
fi
registry="ghcr.io/${GITHUB_REPOSITORY,,}"
channel=latest
flags=()
if [[ $VERSION == *-preview.* ]]; then channel=preview; flags+=(--prerelease); fi
export DOCKER_CONFIG
DOCKER_CONFIG="$(mktemp -d)"
trap 'rm -rf -- "$DOCKER_CONFIG"' EXIT
echo "$GH_TOKEN" | docker login ghcr.io --username "$GITHUB_ACTOR" --password-stdin
cd dist
archives=()
refs=()
for arch in amd64 arm64; do
  platform="$arch"
  if [[ "$arch" == amd64 ]]; then platform=x64; fi
  archive="cogniviumdb-$VERSION-linux-$platform.tar.gz"
  diff -u <(sha256sum "$archive" "$arch.tar") "$arch.sha256"
  test "$(tar -xzOf "$archive" "${archive%.tar.gz}/REVISION")" = "$GITHUB_SHA"
  archives+=("$archive")
  docker load -i "$arch.tar"
  local_image="cognivium-local:$arch"
  test "$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$local_image")" = "linux/$arch"
  test "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$local_image")" = "$GITHUB_SHA"
done
sha256sum "${archives[@]}" > SHA256SUMS
sha256sum -c SHA256SUMS
for arch in amd64 arm64; do
  tag="$registry:build-$GITHUB_SHA-$arch"
  docker tag "cognivium-local:$arch" "$tag"
  docker push "$tag"
  digest="$(docker buildx imagetools inspect "$tag" | awk '/^Digest:/ && !seen++ {print $2}')"
  [[ "$digest" =~ ^sha256:[a-f0-9]{64}$ ]]
  refs+=("$registry@$digest")
done
docker buildx imagetools create -t "$registry:$VERSION" "${refs[@]}"
docker buildx imagetools inspect "$registry:$VERSION" --raw > index.json
jq -e --arg x "${refs[0]#*@}" --arg a "${refs[1]#*@}" '
  ([.manifests[] | [.platform.os, .platform.architecture, .digest]] | sort)
    == [["linux","amd64",$x],["linux","arm64",$a]]' index.json >/dev/null
digest="$(docker buildx imagetools inspect "$registry:$VERSION" | awk '/^Digest:/ && !seen++ {print $2}')"
[[ "$digest" =~ ^sha256:[a-f0-9]{64}$ ]]
docker buildx imagetools create -t "$registry:$channel" "$registry@$digest"
test "$(docker buildx imagetools inspect "$registry:$channel" | awk '/^Digest:/ && !seen++ {print $2}')" = "$digest"
echo "digest=$digest" >> "$GITHUB_OUTPUT"
printf 'Linux x64 and ARM64 binaries for commit %s. Verify the archives with SHA256SUMS.\n\nContainer image `%s:%s`\n\nImage index `%s@%s`\n' \
  "$GITHUB_SHA" "$registry" "$VERSION" "$registry" "$digest" >notes.md
gh release create "$VERSION" "${archives[@]}" SHA256SUMS --repo "$GITHUB_REPOSITORY" \
  --target "$GITHUB_SHA" --title "CogniviumDB $VERSION" --notes-file notes.md "${flags[@]}"
