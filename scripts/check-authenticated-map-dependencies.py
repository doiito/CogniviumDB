#!/usr/bin/env python3
"""Keep the authenticated core and its Storage adapter in distinct layers."""
import copy
import json
import sys

PRODUCTION = {
    "cognivium-authenticated-map": {"cognivium-common", "blake3"},
    "cognivium-authenticated-map-storage": {
        "cognivium-authenticated-map", "cognivium-common",
        "cognivium-storage-api", "cognivium-types",
    },
}
DEVELOPMENT = {
    "cognivium-authenticated-map": set(),
    "cognivium-authenticated-map-storage": {"cognivium-storage-local", "tempfile"},
}


def validate(metadata):
    for owner, allowed in PRODUCTION.items():
        matches = [p for p in metadata.get("packages", []) if p.get("name") == owner]
        if len(matches) != 1:
            raise ValueError("authenticated map packages must exist exactly once")
        for dependency in matches[0].get("dependencies", []):
            name = dependency.get("name")
            permitted = DEVELOPMENT[owner] if dependency.get("kind") == "dev" else allowed
            if name not in permitted:
                raise ValueError("authenticated map dependency crosses its declared layer")
            if name.startswith("cognivium-") and not dependency.get("path"):
                raise ValueError("authenticated map workspace dependency must be local")


def self_test():
    healthy = {"packages": [
        {"name": owner, "dependencies": [
            {"name": name, "kind": None, "path": "/workspace/" + name}
            for name in sorted(allowed)
        ]} for owner, allowed in PRODUCTION.items()
    ]}
    healthy["packages"][1]["dependencies"].append({
        "name": "cognivium-storage-local", "kind": "dev", "path": "/workspace/local",
    })
    validate(healthy)
    invalid = [{"packages": []}]
    for package_index, dependency in [
        (0, {"name": "cognivium-storage-api", "kind": None, "path": "/workspace/api"}),
        (0, {"name": "cogniviumdb", "kind": "build", "path": "/workspace/db"}),
        (1, {"name": "cognivium-storage-local", "kind": None, "path": "/workspace/local"}),
        (1, {"name": "reqwest", "kind": None}),
        (1, {"name": "cognivium-common", "kind": None}),
    ]:
        candidate = copy.deepcopy(healthy)
        candidate["packages"][package_index]["dependencies"].append(dependency)
        invalid.append(candidate)
    duplicate = copy.deepcopy(healthy)
    duplicate["packages"].append(copy.deepcopy(duplicate["packages"][0]))
    invalid.append(duplicate)
    for candidate in invalid:
        try:
            validate(candidate)
        except ValueError:
            continue
        raise AssertionError("invalid authenticated map dependency was accepted")
    return len(invalid)


if __name__ == "__main__":
    try:
        count = self_test()
        if sys.argv[1:] != ["--self-test"]:
            if sys.argv[1:]:
                raise ValueError("usage: check-authenticated-map-dependencies.py [--self-test]")
            validate(json.load(sys.stdin))
        print(f"AUTHENTICATED MAP DEPENDENCY PASS: separated runtime layers; {count} rejection controls")
    except (OSError, ValueError, AssertionError) as error:
        print(f"architecture violation: {error}", file=sys.stderr)
        raise SystemExit(1) from error
