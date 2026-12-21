"""Build-time validators shared by the distribution gate and its contract tests."""

from __future__ import annotations

import stat
import sys
import tarfile
import zipfile
from pathlib import Path, PurePosixPath

MAX_MEMBERS = 128
MAX_UNPACKED_BYTES = 2 * 1024 * 1024
DIST_INFO = "cogniviumdb-0.1.0.dist-info"
WHEEL_LICENSE_MEMBERS = {
    f"{DIST_INFO}/LICENSE",
    f"{DIST_INFO}/licenses/LICENSE",
}
SOURCE_LICENSE = Path(__file__).resolve().parents[1] / "LICENSE"


def _safe_name(name: str, prefix: str) -> bool:
    path = PurePosixPath(name)
    return (
        not path.is_absolute()
        and ".." not in path.parts
        and (name == prefix or name.startswith(prefix + "/"))
        and not any(
            part.startswith((".mypy_cache", ".pytest_cache", ".ruff_cache")) for part in path.parts
        )
        and "__pycache__" not in path.parts
    )


def validate_wheel(path: Path) -> None:
    with zipfile.ZipFile(path) as archive:
        members = archive.infolist()
        if not 1 <= len(members) <= MAX_MEMBERS:
            raise SystemExit("wheel member count is outside its hard limit")
        if sum(member.file_size for member in members) > MAX_UNPACKED_BYTES:
            raise SystemExit("wheel unpacked bytes exceed the hard limit")
        for member in members:
            if not (
                _safe_name(member.filename, "cogniviumdb")
                or _safe_name(member.filename, "cognivium")
                or _safe_name(member.filename, DIST_INFO)
            ):
                raise SystemExit(f"wheel contains an unexpected member: {member.filename}")
            mode = member.external_attr >> 16
            if mode and stat.S_ISLNK(mode):
                raise SystemExit(f"wheel contains a symbolic link: {member.filename}")
        names = {member.filename for member in members}
        required = {
            "cogniviumdb/__init__.py",
            "cogniviumdb/py.typed",
            "cognivium/query/v1/query_pb2.py",
            "cognivium/query/v1/query_pb2.pyi",
            "cognivium/query/v1/query_pb2_grpc.py",
            "cognivium/query/v1/sql_pb2.py",
            "cognivium/query/v1/sql_pb2.pyi",
            "cognivium/query/v1/sql_pb2_grpc.py",
            "cognivium/query/v1/sql_pb2_grpc.pyi",
            f"{DIST_INFO}/METADATA",
            f"{DIST_INFO}/RECORD",
        }
        if not required <= names:
            raise SystemExit(f"wheel is missing required members: {sorted(required - names)}")
        license_members = names & WHEEL_LICENSE_MEMBERS
        if len(license_members) != 1:
            raise SystemExit(
                "wheel must contain exactly one supported license member: "
                f"{sorted(license_members)}"
            )
        license_member = next(iter(license_members))
        if archive.read(license_member) != SOURCE_LICENSE.read_bytes():
            raise SystemExit(f"wheel license content does not match source: {license_member}")


def validate_sdist(path: Path) -> None:
    with tarfile.open(path, "r:gz") as archive:
        members = archive.getmembers()
        if not 1 <= len(members) <= MAX_MEMBERS:
            raise SystemExit("sdist member count is outside its hard limit")
        if sum(member.size for member in members) > MAX_UNPACKED_BYTES:
            raise SystemExit("sdist unpacked bytes exceed the hard limit")
        for member in members:
            if not _safe_name(member.name, "cogniviumdb-0.1.0"):
                raise SystemExit(f"sdist contains an unexpected member: {member.name}")
            if not (member.isdir() or member.isfile()):
                raise SystemExit(f"sdist contains a special member: {member.name}")
            if member.uid != 0 or member.gid != 0 or member.mtime != 1_700_000_000:
                raise SystemExit(f"sdist metadata is not reproducible: {member.name}")
        names = {member.name for member in members}
        required = {
            "cogniviumdb-0.1.0/LICENSE",
            "cogniviumdb-0.1.0/README.md",
            "cogniviumdb-0.1.0/pyproject.toml",
            "cogniviumdb-0.1.0/src/cogniviumdb/__init__.py",
            "cogniviumdb-0.1.0/src/cogniviumdb/py.typed",
            "cogniviumdb-0.1.0/src/cognivium/query/v1/query_pb2.py",
            "cogniviumdb-0.1.0/src/cognivium/query/v1/query_pb2.pyi",
            "cogniviumdb-0.1.0/src/cognivium/query/v1/query_pb2_grpc.py",
            "cogniviumdb-0.1.0/src/cognivium/query/v1/sql_pb2.py",
            "cogniviumdb-0.1.0/src/cognivium/query/v1/sql_pb2.pyi",
            "cogniviumdb-0.1.0/src/cognivium/query/v1/sql_pb2_grpc.py",
            "cogniviumdb-0.1.0/src/cognivium/query/v1/sql_pb2_grpc.pyi",
        }
        if not required <= names:
            raise SystemExit(f"sdist is missing required members: {sorted(required - names)}")


def main() -> None:
    if len(sys.argv) != 3:
        raise SystemExit("usage: validate_distribution.py WHEEL SDIST")
    validate_wheel(Path(sys.argv[1]))
    validate_sdist(Path(sys.argv[2]))


if __name__ == "__main__":
    main()
