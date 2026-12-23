#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 1 || -z "$1" ]]; then exit 2; fi
push_log="$(mktemp)"
trap 'rm -f -- "$push_log"' EXIT
for attempt in 1 2 3; do
  if docker push "$1" >"$push_log" 2>&1; then
    cat "$push_log"
    exit 0
  else
    push_status=$?
  fi
  cat "$push_log" >&2
  push_error="$(<"$push_log")"
  if [[ "$attempt" == 3 || "${push_error,,}" != *"unknown blob"* ]]; then
    exit "$push_status"
  fi
  echo "Registry reported unknown blob; retrying the same image ($attempt/3)." >&2
  sleep "$((attempt * 2))"
done
