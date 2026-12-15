from __future__ import annotations

import json
import sys
import tarfile
from pathlib import Path, PurePosixPath
from typing import Any

MAX_MEMBERS = 128
MAX_UNPACKED_BYTES = 2 * 1024 * 1024


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: validate_distribution.py PACKAGE_TGZ")
    path = Path(sys.argv[1])
    with tarfile.open(path, "r:gz") as archive:
        members = archive.getmembers()
        if not 1 <= len(members) <= MAX_MEMBERS:
            raise SystemExit("npm package member count is outside its hard limit")
        if sum(member.size for member in members) > MAX_UNPACKED_BYTES:
            raise SystemExit("npm package unpacked bytes exceed the hard limit")
        names: set[str] = set()
        for member in members:
            item = PurePosixPath(member.name)
            if item.is_absolute() or ".." in item.parts or not member.name.startswith("package/"):
                raise SystemExit(f"npm package contains an unsafe member: {member.name}")
            if not (member.isdir() or member.isfile()):
                raise SystemExit(f"npm package contains a special member: {member.name}")
            allowed = member.name in {
                "package/LICENSE",
                "package/README.md",
                "package/package.json",
            } or member.name.startswith("package/dist/")
            if not allowed:
                raise SystemExit(f"npm package contains an unexpected member: {member.name}")
            names.add(member.name)
        required = {
            "package/LICENSE",
            "package/README.md",
            "package/package.json",
            "package/dist/index.js",
            "package/dist/index.d.ts",
            "package/dist/grpc-codec.js",
            "package/dist/grpc-codec.d.ts",
            "package/dist/grpc-json.js",
            "package/dist/grpc-json.d.ts",
            "package/dist/grpc-query.js",
            "package/dist/grpc-query.d.ts",
        }
        if not required <= names:
            raise SystemExit(f"npm package is missing required members: {sorted(required - names)}")
        package_file = archive.extractfile("package/package.json")
        if package_file is None:
            raise SystemExit("npm package metadata cannot be read")
        metadata: Any = json.load(package_file)
        if not isinstance(metadata, dict):
            raise SystemExit("npm package metadata is not an object")
        if metadata.get("type") != "module" or metadata.get("engines", {}).get("node") != ">=20":
            raise SystemExit("npm package runtime contract is not Node.js 20+ ESM")
        if metadata.get("dependencies") not in (None, {}):
            raise SystemExit("npm package unexpectedly has runtime dependencies")
        scripts = metadata.get("scripts", {})
        if not isinstance(scripts, dict):
            raise SystemExit("npm package scripts are malformed")
        forbidden = {
            "preinstall",
            "install",
            "postinstall",
            "prepack",
            "postpack",
            "prepare",
            "prepublish",
            "prepublishOnly",
        }
        if forbidden.intersection(scripts):
            raise SystemExit("npm package contains a lifecycle script")


if __name__ == "__main__":
    main()
