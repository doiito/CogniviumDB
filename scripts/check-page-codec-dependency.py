#!/usr/bin/env python3
"""Validate the frozen LZ4 dependency contract from Cargo metadata."""

import copy
import json
import sys


EXPECTED_FEATURES = {"std", "safe-encode", "safe-decode", "checked-decode"}


def validate(metadata: dict) -> None:
    owners = []
    for package in metadata.get("packages", []):
        for dependency in package.get("dependencies", []):
            if dependency.get("name") == "lz4_flex":
                owners.append((package.get("name"), dependency))

    if len(owners) != 1 or owners[0][0] != "cognivium-page-codec":
        raise ValueError("lz4 dependency must be isolated in page-codec")

    dependency = owners[0][1]
    if dependency.get("req") != "=0.14.0":
        raise ValueError("lz4 dependency must use exact version 0.14.0")
    if dependency.get("uses_default_features") is not False:
        raise ValueError("lz4 dependency must disable default features")
    if set(dependency.get("features", [])) != EXPECTED_FEATURES:
        raise ValueError("lz4 dependency must use the frozen safe and checked feature set")


def self_test() -> None:
    dependency = {
        "name": "lz4_flex",
        "req": "=0.14.0",
        "uses_default_features": False,
        "features": sorted(EXPECTED_FEATURES),
    }
    healthy = {
        "packages": [
            {"name": "cognivium-page-codec", "dependencies": [dependency]},
            {"name": "cognivium-storage-columnar", "dependencies": []},
        ]
    }
    validate(healthy)

    invalid = []
    invalid.append({"packages": []})
    extra_owner = copy.deepcopy(healthy)
    extra_owner["packages"][1]["dependencies"].append(copy.deepcopy(dependency))
    invalid.append(extra_owner)
    for field, value in (
        ("req", "^0.14.0"),
        ("uses_default_features", True),
        ("features", ["std", "safe-encode"]),
    ):
        case = copy.deepcopy(healthy)
        case["packages"][0]["dependencies"][0][field] = value
        invalid.append(case)
    for case in invalid:
        try:
            validate(case)
        except ValueError:
            continue
        raise AssertionError("invalid dependency metadata was accepted")


if __name__ == "__main__":
    if sys.argv[1:] == ["--self-test"]:
        self_test()
    elif sys.argv[1:]:
        print("usage: check-page-codec-dependency.py [--self-test]", file=sys.stderr)
        raise SystemExit(2)
    else:
        try:
            validate(json.load(sys.stdin))
        except (json.JSONDecodeError, OSError, ValueError) as error:
            print(f"architecture violation: {error}", file=sys.stderr)
            raise SystemExit(1) from error
