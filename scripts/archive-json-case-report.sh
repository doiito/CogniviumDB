#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 3 ]]; then
  echo "usage: $0 REPORT_JSON OUTPUT_DIRECTORY PREFIX" >&2
  exit 2
fi

report=$1
output=$2
prefix=$3
[[ -f "$report" ]] || { echo "report is not a file: $report" >&2; exit 2; }
[[ "$prefix" =~ ^[a-z0-9][a-z0-9-]*$ ]] || { echo "invalid prefix" >&2; exit 2; }
command -v jq >/dev/null || { echo "jq is required" >&2; exit 2; }

mkdir -p "$output"
if compgen -G "$output/$prefix-*" >/dev/null; then
  echo "archive prefix already exists: $output/$prefix" >&2
  exit 2
fi

count=$(jq -er '.cases | length | select(. > 0)' "$report")
sha=$(sha256sum "$report" | awk '{print $1}')
header="$output/$prefix-header.json"
index="$output/$prefix-index.json"
jq 'del(.cases)' "$report" > "$header"

case_files=()
for ((number = 0; number < count; number++)); do
  name=$(printf '%s-case-%02d.json' "$prefix" "$number")
  # Raw sample cases can be large even when their semantic JSON is bounded.
  # Keep one independently hashable compact case per file so the repository's
  # 3,000-line source/report gate does not depend on jq pretty-print density.
  jq -c ".cases[$number]" "$report" > "$output/$name"
  case_files+=("$name")
done

jq -n \
  --arg original_report "$(basename "$report")" \
  --arg original_sha256 "$sha" \
  --arg header_file "$(basename "$header")" \
  --argjson case_files "$(printf '%s\n' "${case_files[@]}" | jq -R . | jq -s .)" \
  '{format_version:1, original_report:$original_report, original_sha256:$original_sha256,
    header_file:$header_file, case_files:$case_files}' > "$index"

left=$(mktemp)
right=$(mktemp)
trap 'rm -f "$left" "$right"' EXIT
jq -S -c . "$report" > "$left"
jq -S -c -s '.[0] + {cases:.[1:]}' "$header" "${case_files[@]/#/$output/}" > "$right"
cmp "$left" "$right"

while IFS= read -r archived; do
  lines=$(wc -l < "$archived")
  if ((lines > 3000)); then
    echo "archive exceeds 3000 lines: $archived ($lines)" >&2
    exit 1
  fi
done < <(find "$output" -maxdepth 1 -type f -name "$prefix-*.json" -print)

echo "ARCHIVE PASS: $prefix ($count cases, sha256=$sha)"
