#!/usr/bin/env bash
# Shared assertion for E2E and peer-architecture backup consumers.
assert_filter_metrics() {
  local metrics="$1" filter cache used peak limit
  filter="$(sed -n 's/.*"storage_filter":\({[^}]*}\).*/\1/p' <<<"${metrics}")"
  cache="$(sed -n 's/.*"storage_filter_cache":\({[^}]*}\).*/\1/p' <<<"${metrics}")"
  [[ "${filter}" =~ \"partitions\":[1-9][0-9]* ]]
  [[ "${filter}" =~ \"probes\":[1-9][0-9]* ]]
  [[ "${filter}" =~ \"read_calls\":[1-9][0-9]* ]]
  [[ "${filter}" =~ \"errors\":0 ]]
  used="$(sed -n 's/.*"used_bytes":\([0-9]*\).*/\1/p' <<<"${cache}")"
  peak="$(sed -n 's/.*"peak_bytes":\([0-9]*\).*/\1/p' <<<"${cache}")"
  limit="$(sed -n 's/.*"limit_bytes":\([0-9]*\).*/\1/p' <<<"${cache}")"
  [[ -n "${used}" && -n "${peak}" && -n "${limit}" ]]
  (( used > 0 && used <= peak && peak <= limit ))
  (( limit == ${COGNIVIUM_FILTER_CACHE_BYTES:-16777216} ))
}
