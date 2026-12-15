#!/usr/bin/env python3
from __future__ import annotations

import datetime
import os
import sys
import zipfile
from pathlib import Path


def entry(name: str, body: bytes, timestamp: tuple[int, int, int, int, int, int]) -> zipfile.ZipInfo:
    info = zipfile.ZipInfo(name, timestamp)
    info.compress_type = zipfile.ZIP_DEFLATED
    info.create_system = 3
    info.external_attr = 0o100644 << 16
    info.flag_bits |= 0x800
    return info


def main() -> None:
    if len(sys.argv) != 5:
        raise SystemExit(
            "usage: package-java-sdk.py CLASS_DIRECTORY POM LICENSE OUTPUT_JAR"
        )
    classes = Path(sys.argv[1]).resolve()
    pom = Path(sys.argv[2]).resolve()
    license_file = Path(sys.argv[3]).resolve()
    output = Path(sys.argv[4]).resolve()
    if not classes.is_dir() or not pom.is_file() or not license_file.is_file():
        raise SystemExit("Java package input is unavailable")
    if output.exists() or not output.parent.is_dir():
        raise SystemExit("Java package output must be a new file in an existing directory")
    class_files = sorted(path for path in classes.rglob("*.class") if path.is_file())
    if not class_files:
        raise SystemExit("Java package has no compiled classes")
    epoch_text = os.environ.get("SOURCE_DATE_EPOCH", "1700000000")
    try:
        epoch = int(epoch_text)
        instant = datetime.datetime.fromtimestamp(epoch, datetime.timezone.utc)
    except (ValueError, OverflowError, OSError) as error:
        raise SystemExit("SOURCE_DATE_EPOCH is invalid") from error
    year = min(2107, max(1980, instant.year))
    timestamp = (year, instant.month, instant.day, instant.hour, instant.minute,
                 instant.second - instant.second % 2)
    manifest = (
        "Manifest-Version: 1.0\r\n"
        "Implementation-Title: CogniviumDB Java SDK\r\n"
        "Implementation-Version: 0.1.0\r\n"
        "Automatic-Module-Name: io.cogniviumdb\r\n"
        "Created-By: CogniviumDB reproducible build\r\n\r\n"
    ).encode("ascii")
    pom_properties = (
        "artifactId=cogniviumdb-java\n"
        "groupId=io.cogniviumdb\n"
        "version=0.1.0\n"
    ).encode("ascii")
    values: dict[str, bytes] = {
        "META-INF/LICENSE": license_file.read_bytes(),
        "META-INF/maven/io.cogniviumdb/cogniviumdb-java/pom.properties": pom_properties,
        "META-INF/maven/io.cogniviumdb/cogniviumdb-java/pom.xml": pom.read_bytes(),
    }
    for class_file in class_files:
        relative = class_file.relative_to(classes).as_posix()
        if not relative.startswith("io/cogniviumdb/") or relative in values:
            raise SystemExit("Java package contains an invalid class path")
        values[relative] = class_file.read_bytes()
    with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED,
                         compresslevel=9, strict_timestamps=True) as archive:
        archive.writestr(entry("META-INF/MANIFEST.MF", manifest, timestamp), manifest)
        for name in sorted(values):
            archive.writestr(entry(name, values[name], timestamp), values[name])


if __name__ == "__main__":
    main()
