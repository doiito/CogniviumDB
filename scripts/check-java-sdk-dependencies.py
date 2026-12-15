#!/usr/bin/env python3
from __future__ import annotations

import json
import struct
import sys
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path
from typing import Any


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    output: dict[str, Any] = {}
    for key, value in pairs:
        if key in output:
            raise SystemExit(f"duplicate Java dependency key: {key}")
        output[key] = value
    return output


def text(element: ET.Element | None, label: str) -> str:
    if element is None or element.text is None or not element.text.strip():
        raise SystemExit(f"Java POM omitted {label}")
    return element.text.strip()


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit("usage: check-java-sdk-dependencies.py DEPENDENCY_DIRECTORY")
    root = Path(__file__).resolve().parents[1]
    dependency_root = Path(sys.argv[1]).resolve()
    allowed = (root / "target/client-sdk").resolve()
    if allowed not in dependency_root.parents:
        raise SystemExit("Java dependency directory is outside the build root")
    lock = json.loads(
        (root / "sdk/java/dependency-lock.json").read_text("utf-8"),
        object_pairs_hook=unique_object,
    )
    locked = {
        artifact["name"]: artifact
        for artifact in lock["artifacts"]
    }

    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    project = ET.parse(root / "sdk/java/pom.xml").getroot()
    if text(project.find("m:groupId", namespace), "groupId") != "io.cogniviumdb":
        raise SystemExit("Java POM groupId drifted")
    if text(project.find("m:artifactId", namespace), "artifactId") != "cogniviumdb-java":
        raise SystemExit("Java POM artifactId drifted")
    version = text(project.find("m:properties/m:httpcore5.version", namespace),
                   "httpcore5.version")
    if version != "5.4.4":
        raise SystemExit("Java HttpCore version is not locked to 5.4.4")
    dependencies: list[tuple[str, str, str]] = []
    for dependency in project.findall("m:dependencies/m:dependency", namespace):
        dependencies.append((
            text(dependency.find("m:groupId", namespace), "dependency groupId"),
            text(dependency.find("m:artifactId", namespace), "dependency artifactId"),
            text(dependency.find("m:version", namespace), "dependency version"),
        ))
        if len(list(dependency)) != 3:
            raise SystemExit("Java POM dependency contains an unapproved modifier")
    expected = {
        ("org.apache.httpcomponents.core5", "httpcore5", "${httpcore5.version}"),
        ("org.apache.httpcomponents.core5", "httpcore5-h2", "${httpcore5.version}"),
    }
    if set(dependencies) != expected or len(dependencies) != 2:
        raise SystemExit("Java POM effective direct dependency allowlist drifted")

    actual = {path.name for path in dependency_root.iterdir() if path.is_file()}
    if actual != set(locked):
        raise SystemExit("Java dependency directory contains an unapproved artifact")
    for name in sorted(locked):
        path = dependency_root / name
        with zipfile.ZipFile(path) as archive:
            names = set(archive.namelist())
            if "META-INF/LICENSE" not in names or "META-INF/NOTICE" not in names:
                raise SystemExit(f"Java dependency omitted license evidence: {name}")
            manifest = archive.read("META-INF/MANIFEST.MF").decode("utf-8")
            if "Implementation-Version: 5.4.4" not in manifest:
                raise SystemExit(f"Java dependency version metadata drifted: {name}")
            classes = [entry for entry in names if entry.endswith(".class")]
            if not classes:
                raise SystemExit(f"Java dependency has no classes: {name}")
            for entry in classes:
                header = archive.read(entry)[:8]
                if len(header) != 8 or header[:4] != b"\xca\xfe\xba\xbe":
                    raise SystemExit(f"Java dependency class header is invalid: {name}")
                if struct.unpack(">H", header[6:8])[0] != 52:
                    raise SystemExit(f"Java dependency is not Java 8 bytecode: {name}")
    print("JAVA DEPENDENCY CONTRACT PASS: exact POM, lock, license and major-52 jars")


if __name__ == "__main__":
    main()
