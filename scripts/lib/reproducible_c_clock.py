#!/usr/bin/env python3
"""Verify that an ELF has the governed mimalloc C compile-date marker."""

from __future__ import annotations

import argparse
import mmap
import os
import re
import stat
import sys
from pathlib import Path

MAX_ARTIFACT_BYTES = 512 * 1024 * 1024
MAX_DATE_MATCHES = 16
CANONICAL_DATE = b"Jan  1 1970"
C_DATE = re.compile(
    rb"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) "
    rb"[ 0-9][0-9] (?:19|20)[0-9]{2}"
)


class ClockError(RuntimeError):
    """The artifact contains an ungoverned C compilation clock."""


def _snapshot(metadata: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
    )


def verify_reproducible_c_clock(raw_path: str) -> str:
    path = Path(raw_path)
    if not path.is_absolute() or any(character in raw_path for character in "\r\n\t"):
        raise ClockError("artifact path must be absolute and single-line")
    try:
        resolved = path.resolve(strict=True)
        before = path.lstat()
    except OSError as error:
        raise ClockError(f"cannot inspect artifact: {error}") from error
    if resolved != path:
        raise ClockError("artifact path must already be canonical")
    if stat.S_ISLNK(before.st_mode) or not stat.S_ISREG(before.st_mode):
        raise ClockError("artifact must be a non-link regular file")
    if before.st_mode & 0o111 == 0:
        raise ClockError("artifact must be executable")
    if before.st_size <= 0 or before.st_size > MAX_ARTIFACT_BYTES:
        raise ClockError("artifact size is outside the fixed limit")

    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        opened = os.fstat(descriptor)
        if _snapshot(opened) != _snapshot(before):
            raise ClockError("artifact changed while opening")
        matches = []
        with mmap.mmap(descriptor, 0, access=mmap.ACCESS_READ) as content:
            for match in C_DATE.finditer(content):
                matches.append(match.group(0))
                if len(matches) > MAX_DATE_MATCHES:
                    raise ClockError("artifact contains too many C date markers")
        after = os.fstat(descriptor)
        if _snapshot(after) != _snapshot(opened):
            raise ClockError("artifact changed while scanning")
    finally:
        os.close(descriptor)
    if matches != [CANONICAL_DATE]:
        rendered = [value.decode("ascii", errors="replace") for value in matches]
        raise ClockError(f"artifact C date markers are not canonical: {rendered}")
    return CANONICAL_DATE.decode("ascii")


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("verify",))
    parser.add_argument("--artifact", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        marker = verify_reproducible_c_clock(arguments.artifact)
        print(f"REPRODUCIBLE C CLOCK PASS: source_date={marker}")
        return 0
    except ClockError as error:
        print(f"reproducible C clock contract failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
