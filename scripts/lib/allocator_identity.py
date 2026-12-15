#!/usr/bin/env python3
"""Read the bounded allocator identity emitted by a production executable."""

from __future__ import annotations

import argparse
import os
import stat
import subprocess
import sys
from pathlib import Path


BUILD_INFO_ARGUMENT = "--allocator-build-info"
MAX_STDOUT_BYTES = 512
MAX_STDERR_BYTES = 4096
TIMEOUT_SECONDS = 5.0
ALLOWED_IDENTITIES = frozenset(
    {
        "cognivium-process-allocator-v1 family=system wrapper=none "
        "source=rust-std tls=system target-env=gnu",
        "cognivium-process-allocator-v1 family=system wrapper=none "
        "source=rust-std tls=system target-env=musl",
        "cognivium-process-allocator-v1 family=mimalloc wrapper=0.1.52 "
        "source=3.3.2 tls=local-dynamic target-env=musl",
    }
)


class IdentityError(RuntimeError):
    """The executable did not satisfy the allocator identity contract."""


def validate_identity(value: str) -> str:
    if value not in ALLOWED_IDENTITIES:
        raise IdentityError("allocator build identity has invalid syntax")
    return value


def _snapshot(metadata: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
    )


def _canonical_executable(raw_path: str) -> tuple[Path, tuple[int, int, int, int, int]]:
    path = Path(raw_path)
    if not path.is_absolute() or any(character in raw_path for character in "\r\n\t"):
        raise IdentityError("allocator artifact path must be absolute and single-line")
    try:
        resolved = path.resolve(strict=True)
        metadata = path.lstat()
    except OSError as error:
        raise IdentityError(f"cannot inspect allocator artifact: {error}") from error
    if resolved != path:
        raise IdentityError("allocator artifact path must already be canonical")
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISREG(metadata.st_mode):
        raise IdentityError("allocator artifact must be a non-link regular file")
    if metadata.st_mode & 0o111 == 0:
        raise IdentityError("allocator artifact must be executable")
    return path, _snapshot(metadata)


def read_allocator_identity(
    raw_path: str, *, timeout_seconds: float = TIMEOUT_SECONDS
) -> str:
    path, before = _canonical_executable(raw_path)
    environment = {
        "AWS_EC2_METADATA_DISABLED": "true",
        "LANG": "C",
        "LC_ALL": "C",
        "PATH": os.defpath,
    }
    try:
        completed = subprocess.run(
            [str(path), BUILD_INFO_ARGUMENT],
            check=False,
            capture_output=True,
            env=environment,
            timeout=timeout_seconds,
        )
    except subprocess.TimeoutExpired as error:
        raise IdentityError("allocator build identity command timed out") from error
    except OSError as error:
        raise IdentityError(f"cannot execute allocator build identity command: {error}") from error
    if completed.returncode != 0:
        raise IdentityError("allocator build identity command did not exit successfully")
    if len(completed.stdout) > MAX_STDOUT_BYTES or len(completed.stderr) > MAX_STDERR_BYTES:
        raise IdentityError("allocator build identity output exceeds its fixed limit")
    if completed.stderr:
        raise IdentityError("allocator build identity command wrote to stderr")
    try:
        after = path.lstat()
    except OSError as error:
        raise IdentityError(f"cannot recheck allocator artifact: {error}") from error
    if _snapshot(after) != before:
        raise IdentityError("allocator artifact changed while reading build identity")
    if completed.stdout.count(b"\n") != 1 or not completed.stdout.endswith(b"\n"):
        raise IdentityError("allocator build identity must be exactly one newline-terminated line")
    try:
        identity = completed.stdout[:-1].decode("utf-8", errors="strict")
    except UnicodeError as error:
        raise IdentityError("allocator build identity is not UTF-8") from error
    return validate_identity(identity)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("inspect",))
    parser.add_argument("--artifact", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        print(read_allocator_identity(arguments.artifact))
        return 0
    except IdentityError as error:
        print(f"allocator identity contract failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
