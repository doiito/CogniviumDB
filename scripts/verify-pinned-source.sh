#!/usr/bin/env bash
set -euo pipefail

source ./scripts/lib/gates.sh
require_gate_tools git realpath

if [[ "$#" -ne 2 ]]; then
  echo "usage: $0 SOURCE EXPECTED_TREE" >&2
  exit 2
fi

readonly source_input="$1"
readonly expected_tree="$2"
if [[ ! "$expected_tree" =~ ^[0-9a-f]{40}$ ]]; then
  echo "pinned source expected tree is not a lowercase SHA-1 object id" >&2
  exit 2
fi

source_root="$(realpath -- "$source_input")" || {
  echo "pinned source path cannot be resolved: $source_input" >&2
  exit 1
}
readonly source_root
if [[ ! -d "$source_root" ]]; then
  echo "pinned source path is not a directory: $source_root" >&2
  exit 1
fi

actual_tree="$(git -C "$source_root" rev-parse --verify 'HEAD^{tree}' 2>/dev/null)" || {
  echo "pinned source is not a readable Git worktree: $source_root" >&2
  exit 1
}
readonly actual_tree
if [[ "$actual_tree" != "$expected_tree" ]]; then
  echo "pinned source tree mismatch: expected $expected_tree, got $actual_tree" >&2
  exit 1
fi

status="$(git -C "$source_root" status --porcelain=v1 --untracked-files=all --ignored=matching)"
readonly status
if [[ -n "$status" ]]; then
  echo "pinned source worktree contains tracked, untracked or ignored changes" >&2
  exit 1
fi

while read -r mode _object _stage _path; do
  if [[ "$mode" == 160000 ]]; then
    echo "pinned source tree contains a gitlink" >&2
    exit 1
  fi
done < <(git -C "$source_root" ls-files --stage)

echo "PINNED SOURCE PASS: tree=$expected_tree"
