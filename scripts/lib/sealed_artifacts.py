#!/usr/bin/env python3
"""Create and verify an atomically published production-artifact bundle."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import sys
import tempfile
from pathlib import Path
from collections.abc import Callable
from typing import Any

from allocator_identity import IdentityError, read_allocator_identity, validate_identity

SCHEMA_V1 = "cognivium.sealed-production-artifacts.v1"
SCHEMA_V2 = "cognivium.sealed-production-artifacts.v2"
CONSUMPTION_SCHEMA_V1 = "cognivium.sealed-production-consumption.v1"
CONSUMPTION_SCHEMA_V2 = "cognivium.sealed-production-consumption.v2"
MANIFEST = "manifest.json"
NAME_PATTERN = re.compile(r"[a-z][a-z0-9_-]{0,63}")
DIGEST_PATTERN = re.compile(r"[0-9a-f]{64}")
TREE_PATTERN = re.compile(r"[0-9a-f]{40}")
COPY_BUFFER_BYTES = 1024 * 1024
MAX_RECEIPT_BYTES = 16 * 1024 * 1024
SEALED_EXECUTABLE_MODE = 0o555
RECEIPT_V1_PATTERN = re.compile(
    r"SEALED ARTIFACT CONSUMED: name=([a-z][a-z0-9_-]{0,63}) "
    r"sha256=([0-9a-f]{64}) path=(/[^\r\n\t]+)"
)
RECEIPT_V2_PATTERN = re.compile(
    r"SEALED ARTIFACT CONSUMED: name=([a-z][a-z0-9_-]{0,63}) "
    r"sha256=([0-9a-f]{64}) allocator=(cognivium-process-allocator-v1 "
    r"family=(?:system|mimalloc) wrapper=[A-Za-z0-9._+-]+ "
    r"source=[A-Za-z0-9._+-]+ tls=[A-Za-z0-9._+-]+ target-env=(?:gnu|musl)) "
    r"path=(/[^\r\n\t]+)"
)


class ContractError(RuntimeError):
    """The sealed-artifact contract was not satisfied."""


def _canonical_absolute(path: str, *, must_exist: bool) -> Path:
    candidate = Path(path)
    if not candidate.is_absolute() or "\n" in path or "\r" in path or "\t" in path:
        raise ContractError("artifact paths must be absolute single-line paths")
    try:
        resolved = candidate.resolve(strict=must_exist)
    except OSError as error:
        raise ContractError(f"cannot resolve path: {path}: {error}") from error
    if resolved != candidate:
        raise ContractError(f"path must already be canonical: {path}")
    return candidate


def _regular_file(path: Path, *, executable: bool) -> os.stat_result:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise ContractError(f"cannot stat artifact: {path}: {error}") from error
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISREG(metadata.st_mode):
        raise ContractError(f"artifact must be a non-link regular file: {path}")
    if executable and metadata.st_mode & 0o111 == 0:
        raise ContractError(f"artifact must be executable: {path}")
    return metadata


def _snapshot(metadata: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
    )


def _copy_one(source: Path, destination: Path) -> dict[str, Any]:
    before = _regular_file(source, executable=True)
    digest = hashlib.sha256()
    total = 0
    try:
        source_fd = os.open(source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except OSError as error:
        raise ContractError(f"cannot open artifact for reading: {source}: {error}") from error
    destination_fd = -1
    try:
        opened = os.fstat(source_fd)
        if _snapshot(opened) != _snapshot(before):
            raise ContractError(f"artifact changed while opening: {source}")
        destination_fd = os.open(
            destination,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
            SEALED_EXECUTABLE_MODE,
        )
        os.fchmod(destination_fd, SEALED_EXECUTABLE_MODE)
        while True:
            block = os.read(source_fd, COPY_BUFFER_BYTES)
            if not block:
                break
            digest.update(block)
            total += len(block)
            view = memoryview(block)
            while view:
                written = os.write(destination_fd, view)
                if written <= 0:
                    raise ContractError(f"short artifact write: {destination}")
                view = view[written:]
        os.fsync(destination_fd)
        after = os.fstat(source_fd)
        if _snapshot(after) != _snapshot(opened) or total != opened.st_size:
            raise ContractError(f"artifact changed while copying: {source}")
        return {
            "path": destination.name,
            "size": total,
            "mode": format(SEALED_EXECUTABLE_MODE, "04o"),
            "sha256": digest.hexdigest(),
        }
    finally:
        if destination_fd >= 0:
            os.close(destination_fd)
        os.close(source_fd)


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_manifest(directory: Path, manifest: dict[str, Any]) -> None:
    payload = (json.dumps(manifest, sort_keys=True, indent=2) + "\n").encode("utf-8")
    path = directory / MANIFEST
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o444)
    try:
        os.fchmod(descriptor, 0o444)
        view = memoryview(payload)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise ContractError("short manifest write")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _parse_artifact(value: str) -> tuple[str, Path]:
    if "=" not in value:
        raise ContractError("artifact must use NAME=/absolute/path syntax")
    name, raw_path = value.split("=", 1)
    if NAME_PATTERN.fullmatch(name) is None or name == MANIFEST.removesuffix(".json"):
        raise ContractError(f"invalid artifact name: {name}")
    return name, _canonical_absolute(raw_path, must_exist=True)


def seal(
    output: str,
    source_tree: str,
    artifact_values: list[str],
    *,
    require_allocator_build_identity: bool = False,
    check_staged: Callable[[dict[str, Any]], None] | None = None,
) -> dict[str, Any]:
    if TREE_PATTERN.fullmatch(source_tree) is None:
        raise ContractError("source tree must be a 40-character lowercase Git tree id")
    output_path = _canonical_absolute(output, must_exist=False)
    parent = output_path.parent
    _canonical_absolute(str(parent), must_exist=True)
    if not parent.is_dir() or output_path.exists() or output_path.is_symlink():
        raise ContractError("sealed output must be a new child of an existing directory")
    if len(artifact_values) == 0:
        raise ContractError("at least one artifact is required")

    parsed = [_parse_artifact(value) for value in artifact_values]
    names = [name for name, _ in parsed]
    if len(names) != len(set(names)):
        raise ContractError("artifact names must be unique")
    identities: set[tuple[int, int]] = set()
    for _, source in parsed:
        metadata = _regular_file(source, executable=True)
        identity = (metadata.st_dev, metadata.st_ino)
        if identity in identities:
            raise ContractError("artifact inputs must not alias the same file")
        identities.add(identity)

    staging = Path(tempfile.mkdtemp(prefix=f".{output_path.name}.staging.", dir=parent))
    os.chmod(staging, 0o700)
    published = False
    try:
        records = []
        for name, source in sorted(parsed):
            destination = staging / name
            record = _copy_one(source, destination)
            record["name"] = name
            if require_allocator_build_identity:
                try:
                    record["allocator_build_identity"] = read_allocator_identity(
                        str(destination)
                    )
                except IdentityError as error:
                    raise ContractError(str(error)) from error
            if check_staged is not None:
                check_staged(record)
            records.append(record)
        if require_allocator_build_identity:
            identities = {record["allocator_build_identity"] for record in records}
            if len(identities) != 1:
                raise ContractError("sealed production artifacts use different allocators")
        schema = SCHEMA_V2 if require_allocator_build_identity else SCHEMA_V1
        manifest = {"schema": schema, "source_tree": source_tree, "artifacts": records}
        _write_manifest(staging, manifest)
        _fsync_directory(staging)
        os.chmod(staging, 0o555)
        os.rename(staging, output_path)
        published = True
        _fsync_directory(parent)
        return verify(str(output_path), source_tree)
    finally:
        if not published and staging.exists():
            os.chmod(staging, 0o755)
            shutil.rmtree(staging)


def _load_manifest(root: Path) -> dict[str, Any]:
    manifest_path = root / MANIFEST
    metadata = _regular_file(manifest_path, executable=False)
    if stat.S_IMODE(metadata.st_mode) != 0o444:
        raise ContractError("sealed manifest mode must be 0444")
    try:
        raw = manifest_path.read_bytes()
        manifest = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise ContractError(f"invalid sealed manifest: {error}") from error
    if not isinstance(manifest, dict) or set(manifest) != {"schema", "source_tree", "artifacts"}:
        raise ContractError("sealed manifest has unknown or missing top-level fields")
    if manifest["schema"] not in {SCHEMA_V1, SCHEMA_V2} or TREE_PATTERN.fullmatch(
        str(manifest["source_tree"])
    ) is None:
        raise ContractError("sealed manifest schema or source tree is invalid")
    if not isinstance(manifest["artifacts"], list) or not manifest["artifacts"]:
        raise ContractError("sealed manifest artifacts must be a non-empty list")
    return manifest


def _hash_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    total = 0
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        while True:
            block = os.read(descriptor, COPY_BUFFER_BYTES)
            if not block:
                break
            digest.update(block)
            total += len(block)
    finally:
        os.close(descriptor)
    return total, digest.hexdigest()


def verify(root: str, expected_source_tree: str | None = None) -> dict[str, Any]:
    root_path = _canonical_absolute(root, must_exist=True)
    try:
        root_metadata = root_path.lstat()
    except OSError as error:
        raise ContractError(f"cannot stat sealed root: {error}") from error
    if stat.S_ISLNK(root_metadata.st_mode) or not stat.S_ISDIR(root_metadata.st_mode):
        raise ContractError("sealed root must be a non-link directory")
    if stat.S_IMODE(root_metadata.st_mode) != 0o555:
        raise ContractError("sealed root mode must be 0555")
    manifest = _load_manifest(root_path)
    if expected_source_tree is not None and manifest["source_tree"] != expected_source_tree:
        raise ContractError("sealed manifest source tree does not match the expected tree")

    expected_members = {MANIFEST}
    names: set[str] = set()
    identities: set[str] = set()
    normalized: list[dict[str, Any]] = []
    for raw in manifest["artifacts"]:
        required = {"name", "path", "size", "mode", "sha256"}
        if manifest["schema"] == SCHEMA_V2:
            required.add("allocator_build_identity")
        if not isinstance(raw, dict) or set(raw) != required:
            raise ContractError("sealed artifact record has unknown or missing fields")
        name = raw["name"]
        relative = raw["path"]
        if not isinstance(name, str) or NAME_PATTERN.fullmatch(name) is None or name in names:
            raise ContractError("sealed artifact names must be valid and unique")
        if relative != name or not isinstance(relative, str):
            raise ContractError("sealed artifact path must equal its canonical logical name")
        if not isinstance(raw["size"], int) or raw["size"] < 0:
            raise ContractError("sealed artifact size is invalid")
        if raw["mode"] != format(SEALED_EXECUTABLE_MODE, "04o"):
            raise ContractError("sealed artifact mode must be 0555")
        if not isinstance(raw["sha256"], str) or DIGEST_PATTERN.fullmatch(raw["sha256"]) is None:
            raise ContractError("sealed artifact digest is invalid")
        if manifest["schema"] == SCHEMA_V2:
            identity = raw["allocator_build_identity"]
            if not isinstance(identity, str):
                raise ContractError("sealed allocator build identity is invalid")
            try:
                validate_identity(identity)
            except IdentityError as error:
                raise ContractError(str(error)) from error
            identities.add(identity)
        names.add(name)
        expected_members.add(relative)
        artifact_path = root_path / relative
        metadata = _regular_file(artifact_path, executable=True)
        actual_mode = stat.S_IMODE(metadata.st_mode)
        if actual_mode != SEALED_EXECUTABLE_MODE:
            raise ContractError(f"sealed artifact mode must be 0555: {name}")
        size, digest = _hash_file(artifact_path)
        if size != raw["size"] or digest != raw["sha256"]:
            raise ContractError(f"sealed artifact does not match manifest: {name}")
        if manifest["schema"] == SCHEMA_V2:
            try:
                actual_identity = read_allocator_identity(str(artifact_path))
            except IdentityError as error:
                raise ContractError(str(error)) from error
            if actual_identity != raw["allocator_build_identity"]:
                raise ContractError(f"sealed allocator identity does not match manifest: {name}")
            repeated_size, repeated_digest = _hash_file(artifact_path)
            if repeated_size != raw["size"] or repeated_digest != raw["sha256"]:
                raise ContractError(f"sealed artifact changed during identity verification: {name}")
        normalized.append(dict(raw))

    actual_members = {entry.name for entry in root_path.iterdir()}
    if actual_members != expected_members:
        raise ContractError("sealed artifact directory has missing or extra members")
    normalized.sort(key=lambda record: record["name"])
    if normalized != manifest["artifacts"]:
        raise ContractError("sealed artifact records must be sorted by logical name")
    if manifest["schema"] == SCHEMA_V2 and len(identities) != 1:
        raise ContractError("sealed production artifacts use different allocators")
    return {
        "schema": manifest["schema"],
        "source_tree": manifest["source_tree"],
        "artifacts": normalized,
    }


def _parse_receipt_spec(value: str) -> tuple[str, str, Path]:
    if "=" not in value or ":" not in value.split("=", 1)[0]:
        raise ContractError("receipt must use STAGE:ARTIFACT=/absolute/file syntax")
    identity, raw_path = value.split("=", 1)
    stage, name = identity.split(":", 1)
    if NAME_PATTERN.fullmatch(stage) is None or NAME_PATTERN.fullmatch(name) is None:
        raise ContractError("receipt stage and artifact names are invalid")
    path = _canonical_absolute(raw_path, must_exist=True)
    _regular_file(path, executable=False)
    return stage, name, path


def verify_consumption(
    root: str, expected_source_tree: str, receipt_values: list[str]
) -> dict[str, Any]:
    bundle = verify(root, expected_source_tree)
    artifacts = {record["name"]: record for record in bundle["artifacts"]}
    root_path = Path(root)
    if not receipt_values:
        raise ContractError("at least one sealed-artifact consumption receipt is required")
    parsed = [_parse_receipt_spec(value) for value in receipt_values]
    identities = [(stage, name) for stage, name, _ in parsed]
    if len(identities) != len(set(identities)):
        raise ContractError("consumption receipt stage/artifact identities must be unique")
    for _, name, _ in parsed:
        if name not in artifacts:
            raise ContractError(f"receipt names an artifact outside the sealed bundle: {name}")

    by_file: dict[Path, list[tuple[str, str]]] = {}
    for stage, name, path in parsed:
        by_file.setdefault(path, []).append((stage, name))
    accepted: list[dict[str, str]] = []
    for path, expected in by_file.items():
        metadata = path.stat()
        if metadata.st_size > MAX_RECEIPT_BYTES:
            raise ContractError(f"consumption receipt exceeds size limit: {path}")
        try:
            lines = path.read_text(encoding="utf-8", errors="strict").splitlines()
        except (OSError, UnicodeError) as error:
            raise ContractError(f"cannot read consumption receipt: {path}: {error}") from error
        found: list[tuple[str, str, str | None, str]] = []
        for line in lines:
            if not line.startswith("SEALED ARTIFACT CONSUMED:"):
                continue
            v2_match = RECEIPT_V2_PATTERN.fullmatch(line)
            if v2_match is not None:
                name, digest, identity, artifact_path = v2_match.groups()
                try:
                    validate_identity(identity)
                except IdentityError as error:
                    raise ContractError(str(error)) from error
                found.append((name, digest, identity, artifact_path))
                continue
            v1_match = RECEIPT_V1_PATTERN.fullmatch(line)
            if v1_match is None:
                raise ContractError(f"malformed sealed-artifact receipt line: {path}")
            name, digest, artifact_path = v1_match.groups()
            found.append((name, digest, None, artifact_path))
        expected_names = {name for _, name in expected}
        if len(found) != len(expected) or {name for name, _, _, _ in found} != expected_names:
            raise ContractError(f"consumption receipt is missing, duplicate, or has extra artifacts: {path}")
        for stage, name in expected:
            matches = [entry for entry in found if entry[0] == name]
            if len(matches) != 1:
                raise ContractError(f"consumption receipt artifact is not unique: {stage}:{name}")
            _, digest, identity, artifact_path = matches[0]
            expected_path = str(root_path / artifacts[name]["path"])
            if digest != artifacts[name]["sha256"] or artifact_path != expected_path:
                raise ContractError(f"consumption receipt does not bind the sealed artifact: {stage}:{name}")
            receipt = {"stage": stage, "name": name, "sha256": digest, "path": artifact_path}
            if bundle["schema"] == SCHEMA_V2:
                if identity != artifacts[name]["allocator_build_identity"]:
                    raise ContractError(
                        f"consumption receipt does not bind the allocator identity: {stage}:{name}"
                    )
                receipt["allocator_build_identity"] = identity
            accepted.append(receipt)
    accepted.sort(key=lambda receipt: (receipt["stage"], receipt["name"]))
    return {
        "schema": (
            CONSUMPTION_SCHEMA_V2 if bundle["schema"] == SCHEMA_V2 else CONSUMPTION_SCHEMA_V1
        ),
        "source_tree": bundle["source_tree"],
        "receipts": accepted,
    }


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="operation", required=True)
    seal_parser = subparsers.add_parser("seal")
    seal_parser.add_argument("--output", required=True)
    seal_parser.add_argument("--source-tree", required=True)
    seal_parser.add_argument("--artifact", action="append", default=[])
    seal_parser.add_argument("--require-allocator-build-identity", action="store_true")
    verify_parser = subparsers.add_parser("verify")
    verify_parser.add_argument("--root", required=True)
    verify_parser.add_argument("--expected-source-tree")
    resolve_parser = subparsers.add_parser("resolve")
    resolve_parser.add_argument("--root", required=True)
    resolve_parser.add_argument("--expected-source-tree", required=True)
    resolve_parser.add_argument("--name", required=True)
    resolve_parser.add_argument(
        "--field", choices=("path", "sha256", "allocator-build-identity"), required=True
    )
    consumption_parser = subparsers.add_parser("verify-consumption")
    consumption_parser.add_argument("--root", required=True)
    consumption_parser.add_argument("--expected-source-tree", required=True)
    consumption_parser.add_argument("--receipt", action="append", default=[])
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        if arguments.operation == "seal":
            result = seal(
                arguments.output,
                arguments.source_tree,
                arguments.artifact,
                require_allocator_build_identity=arguments.require_allocator_build_identity,
            )
            print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        elif arguments.operation == "verify":
            result = verify(arguments.root, arguments.expected_source_tree)
            print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        elif arguments.operation == "resolve":
            result = verify(arguments.root, arguments.expected_source_tree)
            matches = [record for record in result["artifacts"] if record["name"] == arguments.name]
            if len(matches) != 1:
                raise ContractError(f"sealed artifact not found: {arguments.name}")
            if arguments.field == "path":
                print(str(Path(arguments.root) / matches[0]["path"]))
            elif arguments.field == "sha256":
                print(matches[0]["sha256"])
            else:
                identity = matches[0].get("allocator_build_identity")
                if identity is None:
                    raise ContractError("sealed artifact has no allocator build identity")
                print(identity)
        else:
            result = verify_consumption(
                arguments.root, arguments.expected_source_tree, arguments.receipt
            )
            print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except ContractError as error:
        print(f"sealed artifact contract failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
