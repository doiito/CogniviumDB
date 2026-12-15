#!/usr/bin/env python3
from __future__ import annotations

import struct
import sys
import zipfile
from pathlib import Path


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit("usage: check-java-sdk-package.py SDK_JAR SDK_POM")
    jar = Path(sys.argv[1]).resolve()
    pom = Path(sys.argv[2]).resolve()
    if not jar.is_file() or jar.is_symlink() or not pom.is_file() or pom.is_symlink():
        raise SystemExit("Java SDK package artifact is unavailable")
    with zipfile.ZipFile(jar) as archive:
        infos = archive.infolist()
        names = [info.filename for info in infos]
        if not names or names[0] != "META-INF/MANIFEST.MF":
            raise SystemExit("Java SDK manifest is not the first jar entry")
        if len(names) != len(set(names)) or names[1:] != sorted(names[1:]):
            raise SystemExit("Java SDK jar entries are duplicated or non-deterministic")
        required = {
            "META-INF/LICENSE",
            "META-INF/maven/io.cogniviumdb/cogniviumdb-java/pom.properties",
            "META-INF/maven/io.cogniviumdb/cogniviumdb-java/pom.xml",
        }
        if not required.issubset(names):
            raise SystemExit("Java SDK jar omitted package metadata")
        embedded = archive.read(
            "META-INF/maven/io.cogniviumdb/cogniviumdb-java/pom.xml"
        )
        if embedded != pom.read_bytes():
            raise SystemExit("Java SDK embedded and external POM differ")
        manifest = archive.read("META-INF/MANIFEST.MF")
        if b"Implementation-Version: 0.1.0\r\n" not in manifest:
            raise SystemExit("Java SDK manifest version drifted")
        class_names = [name for name in names if name.endswith(".class")]
        if not class_names or any(not name.startswith("io/cogniviumdb/")
                                  for name in class_names):
            raise SystemExit("Java SDK jar class allowlist drifted")
        if any(name.endswith("Test.class") or "/test/" in name.lower()
               for name in class_names):
            raise SystemExit("Java SDK jar contains a test class")
        for name in class_names:
            header = archive.read(name)[:8]
            if len(header) != 8 or header[:4] != b"\xca\xfe\xba\xbe":
                raise SystemExit("Java SDK class header is invalid")
            if struct.unpack(">H", header[6:8])[0] != 52:
                raise SystemExit("Java SDK jar contains non-Java-8 bytecode")
        modes = {info.external_attr >> 16 for info in infos}
        timestamps = {info.date_time for info in infos}
        if modes != {0o100644} or len(timestamps) != 1:
            raise SystemExit("Java SDK jar permissions or timestamps are non-deterministic")
    print("JAVA SDK PACKAGE PASS: deterministic metadata, main classes and major 52")


if __name__ == "__main__":
    main()
