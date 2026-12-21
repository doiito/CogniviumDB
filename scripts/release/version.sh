#!/usr/bin/env bash
set -euo pipefail
# Only accept the workspace version or its numbered preview.
version=${1:?supply a release version}
base="$(python3 - <<'PYTHON'
try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib
with open("Cargo.toml", "rb") as manifest:
    print(tomllib.load(manifest)["package"]["version"])
PYTHON
)"
if ! [[ "$version" =~ ^v[0-9]+\.[0-9]+\.[0-9]+(-preview\.[1-9][0-9]*)?$ && "${version%%-*}" == "v$base" ]]; then
  echo "Expected v$base or v$base-preview.N" >&2
  exit 2
fi
printf '%s\n' "$version"
