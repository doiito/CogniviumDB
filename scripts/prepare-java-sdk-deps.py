#!/usr/bin/env python3
from __future__ import annotations

import hashlib
import json
import os
import sys
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    output: dict[str, Any] = {}
    for key, value in pairs:
        if key in output:
            raise SystemExit(f"duplicate Java dependency lock key: {key}")
        output[key] = value
    return output


def digest(path: Path) -> tuple[int, str]:
    value = hashlib.sha256()
    size = 0
    with path.open("rb") as source:
        while True:
            chunk = source.read(128 * 1024)
            if not chunk:
                break
            size += len(chunk)
            value.update(chunk)
    return size, value.hexdigest()


def validate(path: Path, artifact: dict[str, Any]) -> bool:
    return path.is_file() and not path.is_symlink() and digest(path) == (
        artifact["size"], artifact["sha256"]
    )


def fetch(output: Path, artifact: dict[str, Any]) -> None:
    url = artifact["url"]
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https" or parsed.netloc != "repo1.maven.org":
        raise SystemExit("Java dependency origin is not canonical Maven Central")
    target = output / artifact["name"]
    if target.exists():
        if validate(target, artifact):
            return
        raise SystemExit(f"locked Java dependency is corrupt: {artifact['name']}")
    descriptor, temporary_name = tempfile.mkstemp(prefix=".java-dependency-", dir=str(output))
    temporary = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "wb") as sink:
            request = urllib.request.Request(url, headers={"User-Agent": "cognivium-dependency-lock/1"})
            with urllib.request.urlopen(request, timeout=30) as response:
                if response.geturl() != url:
                    raise SystemExit("Java dependency download redirected")
                remaining = artifact["size"] + 1
                while remaining > 0:
                    chunk = response.read(min(128 * 1024, remaining))
                    if not chunk:
                        break
                    sink.write(chunk)
                    remaining -= len(chunk)
                sink.flush()
                os.fsync(sink.fileno())
        if not validate(temporary, artifact):
            raise SystemExit(f"Java dependency integrity mismatch: {artifact['name']}")
        os.chmod(temporary, 0o444)
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: prepare-java-sdk-deps.py OUTPUT_DIRECTORY")
    root = Path(__file__).resolve().parents[1]
    output = Path(sys.argv[1]).resolve()
    allowed = (root / "target/client-sdk").resolve()
    if output == allowed or allowed not in output.parents:
        raise SystemExit("Java dependency output must be below target/client-sdk")
    output.mkdir(parents=True, exist_ok=True)
    if output.is_symlink():
        raise SystemExit("Java dependency output must not be a symlink")
    lock = json.loads(
        (root / "sdk/java/dependency-lock.json").read_text("utf-8"),
        object_pairs_hook=unique_object,
    )
    if not isinstance(lock, dict) or set(lock) != {"schema_version", "artifacts"}:
        raise SystemExit("Java dependency lock shape is invalid")
    artifacts = lock["artifacts"]
    if lock["schema_version"] != 1 or not isinstance(artifacts, list) or len(artifacts) != 2:
        raise SystemExit("Java dependency lock version or count is invalid")
    expected_names = {"httpcore5-5.4.4.jar", "httpcore5-h2-5.4.4.jar"}
    names: set[str] = set()
    for artifact in artifacts:
        if not isinstance(artifact, dict) or set(artifact) != {
            "name", "url", "size", "sha256", "license"
        }:
            raise SystemExit("Java dependency artifact shape is invalid")
        if (type(artifact["size"]) is not int or artifact["size"] <= 0
                or artifact["license"] != "Apache-2.0"
                or not isinstance(artifact["sha256"], str)
                or len(artifact["sha256"]) != 64):
            raise SystemExit("Java dependency artifact metadata is invalid")
        if artifact["name"] in names:
            raise SystemExit("Java dependency artifact name is duplicated")
        names.add(artifact["name"])
        fetch(output, artifact)
    if names != expected_names:
        raise SystemExit("Java dependency allowlist is invalid")
    actual = {path.name for path in output.iterdir() if path.is_file() and not path.name.startswith(".")}
    if actual != expected_names:
        raise SystemExit("Java dependency output contains unapproved files")
    print("JAVA DEPENDENCY PASS: Apache HttpCore 5.4.4 locked jars")


if __name__ == "__main__":
    main()
