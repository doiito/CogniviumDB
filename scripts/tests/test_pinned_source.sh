#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh
require_gate_tools git mkdir mktemp rm

readonly repo_root="$(pwd -P)"
mkdir -p "$repo_root/target/gate-tools"
fixture="$(mktemp -d "$repo_root/target/gate-tools/pinned-source.XXXXXXXX")"
case "$fixture" in
  "$repo_root"/target/gate-tools/pinned-source.*) ;;
  *) echo "unsafe pinned source fixture path: $fixture" >&2; exit 1 ;;
esac
cleanup() {
  rm -rf -- "$fixture"
}
trap cleanup EXIT

make_repository() {
  local path="$1"
  git init -q -b main "$path"
  git -C "$path" config user.name 'CogniviumDB gate test'
  git -C "$path" config user.email 'gate-test.invalid'
  printf 'ignored/\n' > "$path/.gitignore"
  printf 'pinned\n' > "$path/member.txt"
  git -C "$path" add .gitignore member.txt
  git -C "$path" commit -q -m pinned
}

assert_rejected() {
  local path="$1" tree="$2"
  if ./scripts/verify-pinned-source.sh "$path" "$tree" >/dev/null 2>&1; then
    echo "invalid pinned source was accepted: $path" >&2
    exit 1
  fi
}

base="$fixture/source with spaces"
make_repository "$base"
tree="$(git -C "$base" rev-parse 'HEAD^{tree}')"
./scripts/verify-pinned-source.sh "$base" "$tree"
original_head="$(git -C "$base" rev-parse HEAD)"
git -C "$base" commit -q --allow-empty -m 'snapshot envelope'
test "$(git -C "$base" rev-parse HEAD)" != "$original_head"
test "$(git -C "$base" rev-parse 'HEAD^{tree}')" = "$tree"
./scripts/verify-pinned-source.sh "$base" "$tree"

assert_rejected "$base" 0000000000000000000000000000000000000000
assert_rejected "$base" INVALID

tracked="$fixture/tracked"
git clone -q "$base" "$tracked"
printf 'changed\n' >> "$tracked/member.txt"
assert_rejected "$tracked" "$tree"

staged="$fixture/staged"
git clone -q "$base" "$staged"
printf 'changed\n' >> "$staged/member.txt"
git -C "$staged" add member.txt
assert_rejected "$staged" "$tree"

untracked="$fixture/untracked"
git clone -q "$base" "$untracked"
printf 'extra\n' > "$untracked/extra.txt"
assert_rejected "$untracked" "$tree"

ignored="$fixture/ignored"
git clone -q "$base" "$ignored"
mkdir "$ignored/ignored"
printf 'hidden build input\n' > "$ignored/ignored/input"
assert_rejected "$ignored" "$tree"

gitlink="$fixture/gitlink"
git clone -q "$base" "$gitlink"
git -C "$gitlink" config user.name 'CogniviumDB gate test'
git -C "$gitlink" config user.email 'gate-test.invalid'
git -C "$gitlink" update-index --add --cacheinfo \
  "160000,$(git -C "$base" rev-parse HEAD),vendor/dependency"
git -C "$gitlink" commit -q -m gitlink
gitlink_tree="$(git -C "$gitlink" rev-parse 'HEAD^{tree}')"
assert_rejected "$gitlink" "$gitlink_tree"

mkdir "$fixture/not-a-repository"
assert_rejected "$fixture/not-a-repository" "$tree"
printf 'not a directory\n' > "$fixture/plain-file"
assert_rejected "$fixture/plain-file" "$tree"

echo 'PINNED SOURCE TEST PASS: exact tree aliases pass; all workspace contamination fails closed'
