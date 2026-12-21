from __future__ import annotations

import zipfile
from pathlib import Path

import pytest
from test_distribution_validation_support import (
    DIST_INFO,
    SOURCE_LICENSE,
    validate_wheel,
)


def _wheel(
    path: Path,
    license_members: tuple[str, ...],
    license_content: bytes | None = None,
) -> Path:
    content = SOURCE_LICENSE.read_bytes() if license_content is None else license_content
    members = {
        "cognivium/query/v1/query_pb2.py": b"",
        "cognivium/query/v1/query_pb2.pyi": b"",
        "cognivium/query/v1/query_pb2_grpc.py": b"",
        "cognivium/query/v1/sql_pb2.py": b"",
        "cognivium/query/v1/sql_pb2.pyi": b"",
        "cognivium/query/v1/sql_pb2_grpc.py": b"",
        "cognivium/query/v1/sql_pb2_grpc.pyi": b"",
        "cogniviumdb/__init__.py": b"",
        "cogniviumdb/py.typed": b"",
        f"{DIST_INFO}/METADATA": b"Metadata-Version: 2.1\n",
        f"{DIST_INFO}/RECORD": b"",
    }
    members.update({member: content for member in license_members})
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, payload in sorted(members.items()):
            archive.writestr(name, payload)
    return path


@pytest.mark.parametrize(
    "member",
    [f"{DIST_INFO}/LICENSE", f"{DIST_INFO}/licenses/LICENSE"],
)
def test_wheel_accepts_supported_license_layouts(tmp_path: Path, member: str) -> None:
    validate_wheel(_wheel(tmp_path / "sdk.whl", (member,)))


@pytest.mark.parametrize(
    ("members", "content", "message"),
    [
        ((), None, "exactly one supported license member"),
        (
            (f"{DIST_INFO}/LICENSE", f"{DIST_INFO}/licenses/LICENSE"),
            None,
            "exactly one supported license member",
        ),
        ((f"{DIST_INFO}/licenses/LICENSE",), b"not the source license\n", "does not match"),
    ],
)
def test_wheel_rejects_invalid_license_contract(
    tmp_path: Path,
    members: tuple[str, ...],
    content: bytes | None,
    message: str,
) -> None:
    with pytest.raises(SystemExit, match=message):
        validate_wheel(_wheel(tmp_path / "sdk.whl", members, content))
