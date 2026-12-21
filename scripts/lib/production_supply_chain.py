#!/usr/bin/env python3
"""Create and verify sealed, deterministic production supply-chain bundles."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path, PurePath
from typing import Any
from urllib.parse import quote

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

from allocator_identity import IdentityError, validate_identity
from cargo_artifact import select as select_cargo_artifact
from sealed_artifacts import ContractError as SealedContractError
from sealed_artifacts import SCHEMA_V2 as SEALED_SCHEMA_V2
from sealed_artifacts import verify as verify_sealed

BUNDLE_SCHEMA = "cognivium.production-supply-chain.v1"
LICENSE_SCHEMA = "cognivium.production-license-inventory.v1"
POLICY_SCHEMA = "cognivium.supply-chain-license-policy.v1"
CYCLONEDX_SCHEMA = "http://cyclonedx.org/schema/bom-1.5.schema.json"
REGISTRY_SOURCE = "registry+https://github.com/rust-lang/crates.io-index"
TARGETS = {
    "x86-64": "x86_64-unknown-linux-musl",
    "arm64": "aarch64-unknown-linux-musl",
}
ROOT_ARTIFACTS = {"cogniviumd": "cogniviumdb", "cognivium-mcp": "cognivium-mcp"}
MIMALLOC_PACKAGES = {"mimalloc": "0.1.52", "libmimalloc-sys": "0.1.49"}
LICENSE_NAME = re.compile(r"^(?:LICENSE|LICENCE|COPYING|NOTICE)(?:$|[._-])", re.I)
DIGEST = re.compile(r"[0-9a-f]{64}")
TREE = re.compile(r"[0-9a-f]{40}")
TOKEN = re.compile(r"AND|OR|WITH|\(|\)|[A-Za-z0-9][A-Za-z0-9.+-]*")
FILE_MODE = 0o444
DIR_MODE = 0o555
MAX_JSON_BYTES = 256 * 1024 * 1024
MAX_JSON_LINE_BYTES = 1024 * 1024
MAX_LICENSE_BYTES = 1024 * 1024
MAX_LICENSE_FILES = 8
MAX_TOTAL_LICENSE_BYTES = 64 * 1024 * 1024


class SupplyChainError(RuntimeError):
    """The production supply-chain contract was not satisfied."""


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise SupplyChainError(f"duplicate JSON field: {key}")
        result[key] = value
    return result


def _json_bytes(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, indent=2) + "\n").encode("utf-8")


def _load_json_bytes(raw: bytes, description: str) -> Any:
    if len(raw) > MAX_JSON_BYTES:
        raise SupplyChainError(f"{description} exceeds size limit")
    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise SupplyChainError(f"invalid {description}: {error}") from error


def _canonical(path: str, *, exists: bool) -> Path:
    candidate = Path(path)
    if not candidate.is_absolute() or any(char in path for char in "\r\n\t"):
        raise SupplyChainError("paths must be absolute single-line paths")
    try:
        resolved = candidate.resolve(strict=exists)
    except OSError as error:
        raise SupplyChainError(f"cannot resolve path: {path}: {error}") from error
    if resolved != candidate:
        raise SupplyChainError(f"path must already be canonical: {path}")
    return candidate


def _snapshot(metadata: os.stat_result) -> tuple[int, int, int, int, int]:
    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
    )


def _read_regular(path: Path, limit: int) -> bytes:
    try:
        before = path.lstat()
    except OSError as error:
        raise SupplyChainError(f"cannot stat file: {path}: {error}") from error
    if stat.S_ISLNK(before.st_mode) or not stat.S_ISREG(before.st_mode):
        raise SupplyChainError(f"input must be a non-link regular file: {path}")
    if before.st_size > limit:
        raise SupplyChainError(f"input exceeds size limit: {path}")
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        opened = os.fstat(descriptor)
        if _snapshot(opened) != _snapshot(before):
            raise SupplyChainError(f"input changed while opening: {path}")
        chunks = []
        remaining = limit + 1
        while remaining:
            block = os.read(descriptor, min(1024 * 1024, remaining))
            if not block:
                break
            chunks.append(block)
            remaining -= len(block)
        raw = b"".join(chunks)
        after = os.fstat(descriptor)
        if len(raw) > limit or _snapshot(after) != _snapshot(opened):
            raise SupplyChainError(f"input changed or exceeded size limit: {path}")
        return raw
    finally:
        os.close(descriptor)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _hash_file(path: Path, limit: int = MAX_JSON_BYTES) -> tuple[int, str]:
    raw = _read_regular(path, limit)
    return len(raw), _sha(raw)


def _write_file(path: Path, raw: bytes) -> None:
    descriptor = os.open(
        path,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        FILE_MODE,
    )
    try:
        os.fchmod(descriptor, FILE_MODE)
        view = memoryview(raw)
        while view:
            written = os.write(descriptor, view)
            if written <= 0:
                raise SupplyChainError(f"short write: {path}")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _fsync_dir(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _tokens(expression: str) -> list[str]:
    tokens = []
    position = 0
    for match in TOKEN.finditer(expression):
        if expression[position : match.start()].strip():
            raise SupplyChainError(f"invalid SPDX expression: {expression}")
        tokens.append(match.group(0))
        position = match.end()
    if expression[position:].strip() or not tokens:
        raise SupplyChainError(f"invalid SPDX expression: {expression}")
    return tokens


class _SpdxParser:
    def __init__(self, tokens: list[str], licenses: set[str], exceptions: set[str]):
        self.tokens = tokens
        self.licenses = licenses
        self.exceptions = exceptions
        self.position = 0

    def parse(self) -> None:
        self._or_expression()
        if self.position != len(self.tokens):
            raise SupplyChainError("trailing SPDX expression tokens")

    def _peek(self) -> str | None:
        return self.tokens[self.position] if self.position < len(self.tokens) else None

    def _take(self, expected: str | None = None) -> str:
        token = self._peek()
        if token is None or (expected is not None and token != expected):
            raise SupplyChainError("invalid SPDX expression grammar")
        self.position += 1
        return token

    def _or_expression(self) -> None:
        self._and_expression()
        while self._peek() == "OR":
            self._take("OR")
            self._and_expression()

    def _and_expression(self) -> None:
        self._with_expression()
        while self._peek() == "AND":
            self._take("AND")
            self._with_expression()

    def _with_expression(self) -> None:
        simple = self._primary()
        if self._peek() == "WITH":
            if not simple:
                raise SupplyChainError("SPDX WITH cannot apply to a compound expression")
            self._take("WITH")
            exception = self._take()
            if exception not in self.exceptions:
                raise SupplyChainError(f"unapproved SPDX exception: {exception}")

    def _primary(self) -> bool:
        token = self._take()
        if token == "(":
            self._or_expression()
            self._take(")")
            return False
        elif token not in self.licenses:
            raise SupplyChainError(f"unapproved SPDX license id: {token}")
        return True


def _string_list(value: Any, field: str) -> list[str]:
    if (
        not isinstance(value, list)
        or not value
        or any(not isinstance(item, str) or not item for item in value)
        or len(value) != len(set(value))
    ):
        raise SupplyChainError(f"invalid policy field: {field}")
    return sorted(value)


def load_policy(raw: bytes) -> dict[str, Any]:
    policy = _load_json_bytes(raw, "license policy")
    required = {
        "schema",
        "allowed_license_ids",
        "allowed_license_exceptions",
        "expression_normalizations",
        "missing_text_exceptions",
    }
    if not isinstance(policy, dict) or set(policy) != required or policy["schema"] != POLICY_SCHEMA:
        raise SupplyChainError("license policy schema or fields are invalid")
    licenses = _string_list(policy["allowed_license_ids"], "allowed_license_ids")
    exceptions = _string_list(
        policy["allowed_license_exceptions"], "allowed_license_exceptions"
    )
    normalizations = policy["expression_normalizations"]
    if not isinstance(normalizations, dict) or any(
        not isinstance(key, str)
        or not key
        or not isinstance(value, str)
        or not value
        for key, value in normalizations.items()
    ):
        raise SupplyChainError("invalid expression normalizations")
    missing = policy["missing_text_exceptions"]
    if not isinstance(missing, list):
        raise SupplyChainError("invalid missing-text exceptions")
    seen = set()
    normalized_missing = []
    for item in missing:
        fields = {"name", "version", "license", "checksum", "reason"}
        if not isinstance(item, dict) or set(item) != fields:
            raise SupplyChainError("invalid missing-text exception fields")
        if any(not isinstance(item[field], str) or not item[field] for field in fields):
            raise SupplyChainError("invalid missing-text exception value")
        if DIGEST.fullmatch(item["checksum"]) is None:
            raise SupplyChainError("invalid missing-text exception checksum")
        key = (item["name"], item["version"], item["license"], item["checksum"])
        if key in seen:
            raise SupplyChainError("duplicate missing-text exception")
        seen.add(key)
        normalized_missing.append(dict(item))
    normalized_missing.sort(key=lambda item: (item["name"], item["version"]))
    result = {
        "schema": POLICY_SCHEMA,
        "allowed_license_ids": licenses,
        "allowed_license_exceptions": exceptions,
        "expression_normalizations": dict(sorted(normalizations.items())),
        "missing_text_exceptions": normalized_missing,
    }
    for expression in normalizations.values():
        validate_spdx(expression, result)
    return result


def validate_spdx(expression: str, policy: dict[str, Any]) -> str:
    if not isinstance(expression, str) or not expression or len(expression) > 1024:
        raise SupplyChainError("missing or oversized SPDX expression")
    normalized = policy["expression_normalizations"].get(expression, expression)
    parser = _SpdxParser(
        _tokens(normalized),
        set(policy["allowed_license_ids"]),
        set(policy["allowed_license_exceptions"]),
    )
    parser.parse()
    return normalized


def _cargo_messages(path: Path) -> set[str]:
    raw = _read_regular(path, MAX_JSON_BYTES)
    selected = set()
    finished = False
    for line in raw.splitlines():
        if len(line) > MAX_JSON_LINE_BYTES:
            raise SupplyChainError("Cargo message exceeds size limit")
        message = _load_json_bytes(line, "Cargo message")
        if not isinstance(message, dict) or finished:
            raise SupplyChainError("invalid Cargo message order")
        reason = message.get("reason")
        if reason == "build-finished":
            if message.get("success") is not True:
                raise SupplyChainError("Cargo build did not succeed")
            finished = True
        elif reason == "compiler-artifact":
            package_id = message.get("package_id")
            if not isinstance(package_id, str) or not package_id:
                raise SupplyChainError("Cargo artifact package id is absent")
            selected.add(package_id)
    if not finished or not selected:
        raise SupplyChainError("complete Cargo build evidence is absent")
    return selected


def _root_details(cargo_json: Path) -> dict[str, dict[str, Any]]:
    result = {}
    for artifact in ROOT_ARTIFACTS:
        try:
            with cargo_json.open("r", encoding="utf-8", errors="strict") as stream:
                result[artifact] = select_cargo_artifact(
                    stream, artifact, "binary", detailed=True
                )
        except (OSError, UnicodeError, ValueError, TypeError) as error:
            raise SupplyChainError(f"invalid root Cargo artifact: {artifact}") from error
    return result


def _run_metadata(project: Path, family: str, target: str) -> dict[str, Any]:
    command = [
        "cargo",
        "metadata",
        "--locked",
        "--offline",
        "--format-version",
        "1",
        "--filter-platform",
        target,
        "--no-default-features",
    ]
    if family == "mimalloc":
        command.extend(["--features", "musl-mimalloc"])
    try:
        completed = subprocess.run(
            command,
            cwd=project,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
            timeout=60,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise SupplyChainError("cargo metadata failed") from error
    if completed.returncode != 0 or len(completed.stdout) > MAX_JSON_BYTES:
        detail = completed.stderr[:4096].decode("utf-8", errors="replace")
        raise SupplyChainError(f"cargo metadata failed: {detail}")
    metadata = _load_json_bytes(completed.stdout, "Cargo metadata")
    if not isinstance(metadata, dict):
        raise SupplyChainError("Cargo metadata root is invalid")
    return metadata


def _current_tree(project: Path) -> str:
    try:
        completed = subprocess.run(
            ["git", "rev-parse", "HEAD^{tree}"],
            cwd=project,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise SupplyChainError("cannot resolve current Git tree") from error
    tree = completed.stdout.decode("ascii", errors="strict").strip()
    if completed.returncode != 0 or TREE.fullmatch(tree) is None:
        raise SupplyChainError("cannot resolve current Git tree")
    return tree


def _lock_packages(raw: bytes) -> dict[tuple[str, str, str | None], dict[str, Any]]:
    try:
        document = tomllib.loads(raw.decode("utf-8"))
    except (UnicodeError, tomllib.TOMLDecodeError) as error:
        raise SupplyChainError(f"invalid Cargo.lock: {error}") from error
    packages = document.get("package")
    if not isinstance(packages, list):
        raise SupplyChainError("Cargo.lock packages are absent")
    result = {}
    for package in packages:
        if not isinstance(package, dict):
            raise SupplyChainError("Cargo.lock package is invalid")
        key = (package.get("name"), package.get("version"), package.get("source"))
        if not all(isinstance(value, str) and value for value in key[:2]) or key in result:
            raise SupplyChainError("Cargo.lock package identity is invalid or duplicate")
        result[key] = package
    return result


def _package_maps(metadata: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    packages = metadata.get("packages")
    resolve = metadata.get("resolve")
    if not isinstance(packages, list) or not isinstance(resolve, dict):
        raise SupplyChainError("Cargo metadata packages or resolve graph are absent")
    by_id = {}
    for package in packages:
        if not isinstance(package, dict) or not isinstance(package.get("id"), str):
            raise SupplyChainError("Cargo metadata package is invalid")
        if package["id"] in by_id:
            raise SupplyChainError("Cargo metadata package id is duplicate")
        by_id[package["id"]] = package
    return by_id, resolve


def _relative_manifest(package: dict[str, Any], project: Path) -> str:
    manifest = Path(package.get("manifest_path", ""))
    if not manifest.is_absolute():
        raise SupplyChainError("package manifest path is not absolute")
    try:
        relative = manifest.resolve(strict=True).relative_to(project)
    except (OSError, ValueError) as error:
        raise SupplyChainError("workspace package is outside the project") from error
    if manifest.is_symlink() or relative.name != "Cargo.toml":
        raise SupplyChainError("workspace manifest is invalid")
    return relative.as_posix()


def _license_sources(package: dict[str, Any], project: Path) -> list[Path]:
    if package.get("source") is None:
        return [project / "LICENSE"]
    manifest = Path(package.get("manifest_path", ""))
    root = manifest.parent
    try:
        root = root.resolve(strict=True)
    except OSError as error:
        raise SupplyChainError("cannot resolve registry package root") from error
    license_file = package.get("license_file")
    if license_file is not None:
        if not isinstance(license_file, str) or not license_file:
            raise SupplyChainError("package license_file is invalid")
        candidate = Path(license_file)
        if not candidate.is_absolute():
            candidate = root / candidate
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
        except (OSError, ValueError) as error:
            raise SupplyChainError("package license_file escapes its package") from error
        return [candidate]
    try:
        candidates = [entry for entry in root.iterdir() if LICENSE_NAME.match(entry.name)]
    except OSError as error:
        raise SupplyChainError("cannot enumerate package license files") from error
    candidates.sort(key=lambda path: path.name)
    if len(candidates) > MAX_LICENSE_FILES:
        raise SupplyChainError("package has too many candidate license files")
    return candidates


def _purl(name: str, version: str) -> str:
    return f"pkg:cargo/{quote(name, safe='')}@{quote(version, safe='')}"


def _properties(values: dict[str, str]) -> list[dict[str, str]]:
    return [{"name": key, "value": values[key]} for key in sorted(values)]


def _build_documents(
    *,
    selected: set[str],
    metadata: dict[str, Any],
    lock_raw: bytes,
    project: Path,
    policy: dict[str, Any],
    source_tree: str,
    target: str,
    family: str,
    allocator_identity: str,
    sealed_manifest_sha: str,
) -> tuple[dict[str, Any], dict[str, Any], dict[str, bytes]]:
    by_id, resolve = _package_maps(metadata)
    unknown = selected - set(by_id)
    if unknown:
        raise SupplyChainError("Cargo stream package is absent from metadata")
    lock = _lock_packages(lock_raw)
    components = []
    licenses = []
    license_texts: dict[str, bytes] = {}
    package_refs: dict[str, str] = {}
    purl_owners: dict[str, str] = {}
    policy_exceptions = {
        (item["name"], item["version"], item["license"], item["checksum"]): item
        for item in policy["missing_text_exceptions"]
    }
    consumed_exceptions = set()
    total_license_bytes = 0
    selected_packages = [by_id[package_id] for package_id in selected]
    selected_packages.sort(key=lambda item: (item.get("name", ""), item.get("version", "")))
    for package in selected_packages:
        name = package.get("name")
        version = package.get("version")
        declared = package.get("license")
        source = package.get("source")
        if not all(isinstance(value, str) and value for value in (name, version, declared)):
            raise SupplyChainError("package identity or license is absent")
        if source not in {None, REGISTRY_SOURCE}:
            raise SupplyChainError("unsupported package source")
        normalized = validate_spdx(declared, policy)
        lock_package = lock.get((name, version, source))
        if lock_package is None:
            raise SupplyChainError("selected package is absent from Cargo.lock")
        checksum = lock_package.get("checksum")
        if source == REGISTRY_SOURCE:
            if not isinstance(checksum, str) or DIGEST.fullmatch(checksum) is None:
                raise SupplyChainError("registry package checksum is absent")
            source_kind = "crates.io"
            manifest_property = ""
        else:
            checksum = None
            source_kind = "workspace"
            manifest_property = _relative_manifest(package, project)
        bom_ref = _purl(name, version)
        if bom_ref in purl_owners:
            raise SupplyChainError("selected packages have a colliding package URL")
        purl_owners[bom_ref] = package["id"]
        package_refs[package["id"]] = bom_ref
        properties = {"cognivium:source-kind": source_kind}
        if manifest_property:
            properties["cognivium:manifest-path"] = manifest_property
            properties["cognivium:source-tree"] = source_tree
        component: dict[str, Any] = {
            "type": "application" if name in ROOT_ARTIFACTS.values() else "library",
            "bom-ref": bom_ref,
            "name": name,
            "version": version,
            "purl": bom_ref,
            "licenses": [{"expression": normalized}],
            "properties": _properties(properties),
        }
        if checksum is not None:
            component["hashes"] = [{"alg": "SHA-256", "content": checksum}]
        components.append(component)

        text_records = []
        for license_path in _license_sources(package, project):
            raw = _read_regular(license_path, MAX_LICENSE_BYTES)
            total_license_bytes += len(raw)
            if total_license_bytes > MAX_TOTAL_LICENSE_BYTES:
                raise SupplyChainError("license texts exceed total size limit")
            digest = _sha(raw)
            license_texts.setdefault(digest, raw)
            text_records.append(
                {
                    "path": f"licenses/{digest}.txt",
                    "sha256": digest,
                    "size": len(raw),
                    "source_name": license_path.name,
                }
            )
        text_records.sort(key=lambda item: (item["path"], item["source_name"]))
        status = "bundled"
        exception_reason = None
        if not text_records:
            key = (name, version, declared, checksum)
            exception = policy_exceptions.get(key)
            if exception is None:
                raise SupplyChainError(f"package has no approved license text: {name} {version}")
            consumed_exceptions.add(key)
            status = "declared-only"
            exception_reason = exception["reason"]
        license_record: dict[str, Any] = {
            "bom_ref": bom_ref,
            "name": name,
            "version": version,
            "declared": declared,
            "normalized": normalized,
            "text_status": status,
            "texts": text_records,
        }
        if checksum is not None:
            license_record["cargo_checksum"] = checksum
        if exception_reason is not None:
            license_record["exception_reason"] = exception_reason
        licenses.append(license_record)
    if consumed_exceptions != set(policy_exceptions):
        raise SupplyChainError("license policy contains an unused missing-text exception")

    names = {component["name"]: component["version"] for component in components}
    present_mimalloc = {name: names[name] for name in MIMALLOC_PACKAGES if name in names}
    if family == "system" and present_mimalloc:
        raise SupplyChainError("system allocator build contains mimalloc packages")
    if family == "mimalloc" and present_mimalloc != MIMALLOC_PACKAGES:
        raise SupplyChainError("mimalloc allocator build has an incomplete or wrong dependency pair")

    nodes = resolve.get("nodes")
    if not isinstance(nodes, list):
        raise SupplyChainError("Cargo resolve nodes are absent")
    node_map = {}
    for node in nodes:
        if not isinstance(node, dict) or not isinstance(node.get("id"), str):
            raise SupplyChainError("Cargo resolve node is invalid")
        node_map[node["id"]] = node
    dependencies = []
    for package_id in sorted(selected, key=lambda value: package_refs[value]):
        node = node_map.get(package_id)
        if node is None or not isinstance(node.get("deps"), list):
            raise SupplyChainError("selected package is absent from the resolve graph")
        direct = set()
        for dependency in node["deps"]:
            if not isinstance(dependency, dict) or not isinstance(dependency.get("pkg"), str):
                raise SupplyChainError("Cargo dependency edge is invalid")
            if dependency["pkg"] in selected:
                direct.add(package_refs[dependency["pkg"]])
        dependencies.append(
            {"ref": package_refs[package_id], "dependsOn": sorted(direct)}
        )
    root_refs = []
    for expected_name in ROOT_ARTIFACTS.values():
        matches = [
            component["bom-ref"] for component in components if component["name"] == expected_name
        ]
        if len(matches) != 1:
            raise SupplyChainError(f"production root package is absent: {expected_name}")
        root_refs.extend(matches)
    aggregate_ref = f"urn:cognivium:production-pair:{source_tree}:{target}:{family}"
    dependencies.append({"ref": aggregate_ref, "dependsOn": sorted(root_refs)})
    dependencies.sort(key=lambda item: item["ref"])
    components.sort(key=lambda item: item["bom-ref"])
    licenses.sort(key=lambda item: item["bom_ref"])
    lock_sha = _sha(lock_raw)
    aggregate = {
        "type": "application",
        "bom-ref": aggregate_ref,
        "name": "cognivium-production-pair",
        "version": "0.1.0",
        "properties": _properties(
            {
                "cognivium:allocator-family": family,
                "cognivium:allocator-identity": allocator_identity,
                "cognivium:cargo-lock-sha256": lock_sha,
                "cognivium:sealed-manifest-sha256": sealed_manifest_sha,
                "cognivium:source-tree": source_tree,
                "cognivium:target": target,
            }
        ),
    }
    bom = {
        "$schema": CYCLONEDX_SCHEMA,
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "version": 1,
        "metadata": {"component": aggregate},
        "components": components,
        "dependencies": dependencies,
    }
    inventory = {
        "schema": LICENSE_SCHEMA,
        "source_tree": source_tree,
        "components": licenses,
    }
    return bom, inventory, license_texts


def _validate_root_profiles(
    details: dict[str, dict[str, Any]], family: str, project: Path
) -> None:
    expected_manifests = {
        "cogniviumd": project / "Cargo.toml",
        "cognivium-mcp": project / "crates/mcp-server/Cargo.toml",
    }
    for name, artifact in details.items():
        profile = (
            artifact.get("opt_level"),
            artifact.get("debug_assertions"),
            artifact.get("overflow_checks"),
            artifact.get("test"),
        )
        if profile != ("3", False, True, False):
            raise SupplyChainError(f"root artifact is not production profile: {name}")
        if artifact.get("manifest_path") != str(expected_manifests[name]):
            raise SupplyChainError(f"root artifact manifest is unexpected: {name}")
        features = artifact.get("features")
        has_mimalloc = isinstance(features, list) and "musl-mimalloc" in features
        if has_mimalloc is not (family == "mimalloc"):
            raise SupplyChainError(f"root artifact feature does not match allocator family: {name}")


def _document_record(path: str, raw: bytes) -> dict[str, Any]:
    return {"path": path, "size": len(raw), "sha256": _sha(raw)}


def create_bundle(
    *,
    family: str,
    arch: str,
    cargo_json: str,
    sealed_root: str,
    output: str,
    project_root: str,
    policy_path: str,
    metadata: dict[str, Any] | None = None,
    current_tree: str | None = None,
) -> dict[str, Any]:
    if family not in {"system", "mimalloc"} or arch not in TARGETS:
        raise SupplyChainError("unsupported allocator family or architecture")
    target = TARGETS[arch]
    project = _canonical(project_root, exists=True)
    if not project.is_dir():
        raise SupplyChainError("project root is not a directory")
    cargo_path = _canonical(cargo_json, exists=True)
    policy_source = _canonical(policy_path, exists=True)
    sealed_path = _canonical(sealed_root, exists=True)
    output_path = _canonical(output, exists=False)
    parent = _canonical(str(output_path.parent), exists=True)
    if output_path.exists() or output_path.is_symlink() or not parent.is_dir():
        raise SupplyChainError("output must be a new child of an existing directory")
    policy = load_policy(_read_regular(policy_source, MAX_JSON_BYTES))
    policy_raw = _json_bytes(policy)
    try:
        sealed = verify_sealed(str(sealed_path))
    except SealedContractError as error:
        raise SupplyChainError(f"sealed artifact verification failed: {error}") from error
    if sealed["schema"] != SEALED_SCHEMA_V2:
        raise SupplyChainError("supply-chain bundle requires sealed artifact schema v2")
    source_tree = sealed["source_tree"]
    actual_tree = current_tree if current_tree is not None else _current_tree(project)
    if actual_tree != source_tree:
        raise SupplyChainError("current Git tree does not match the sealed source tree")
    identities = {record["allocator_build_identity"] for record in sealed["artifacts"]}
    if len(identities) != 1:
        raise SupplyChainError("sealed allocator identity is not unique")
    allocator_identity = identities.pop()
    validate_identity(allocator_identity)
    expected_family = f"family={family} "
    if expected_family not in allocator_identity or "target-env=musl" not in allocator_identity:
        raise SupplyChainError("sealed allocator identity does not match the requested family")

    selected = _cargo_messages(cargo_path)
    details = _root_details(cargo_path)
    _validate_root_profiles(details, family, project)
    sealed_records = {record["name"]: record for record in sealed["artifacts"]}
    if set(sealed_records) != set(ROOT_ARTIFACTS):
        raise SupplyChainError("sealed production pair has unexpected members")
    for name, artifact in details.items():
        artifact_path = _canonical(artifact["executable"], exists=True)
        size, digest = _hash_file(artifact_path)
        record = sealed_records[name]
        if size != record["size"] or digest != record["sha256"]:
            raise SupplyChainError(f"Cargo artifact does not match sealed member: {name}")
        if artifact["package_id"] not in selected:
            raise SupplyChainError(f"root artifact package was not selected: {name}")

    lock_path = project / "Cargo.lock"
    lock_raw = _read_regular(lock_path, MAX_JSON_BYTES)
    effective_metadata = metadata or _run_metadata(project, family, target)
    _, sealed_manifest_sha = _hash_file(sealed_path / "manifest.json")
    bom, inventory, license_texts = _build_documents(
        selected=selected,
        metadata=effective_metadata,
        lock_raw=lock_raw,
        project=project,
        policy=policy,
        source_tree=source_tree,
        target=target,
        family=family,
        allocator_identity=allocator_identity,
        sealed_manifest_sha=sealed_manifest_sha,
    )
    files = {
        "Cargo.lock": lock_raw,
        "bom.cdx.json": _json_bytes(bom),
        "licenses.json": _json_bytes(inventory),
        "policy.json": policy_raw,
    }
    for digest, raw in sorted(license_texts.items()):
        files[f"licenses/{digest}.txt"] = raw
    documents = [_document_record(path, raw) for path, raw in sorted(files.items())]
    artifacts = [
        {
            "name": record["name"],
            "size": record["size"],
            "sha256": record["sha256"],
            "allocator_build_identity": record["allocator_build_identity"],
        }
        for record in sealed["artifacts"]
    ]
    manifest = {
        "schema": BUNDLE_SCHEMA,
        "source_tree": source_tree,
        "target": target,
        "allocator_family": family,
        "allocator_build_identity": allocator_identity,
        "cargo_lock_sha256": _sha(lock_raw),
        "policy_sha256": _sha(policy_raw),
        "sealed_manifest_sha256": sealed_manifest_sha,
        "sealed_artifacts": artifacts,
        "documents": documents,
    }
    files["manifest.json"] = _json_bytes(manifest)

    staging = Path(tempfile.mkdtemp(prefix=f".{output_path.name}.staging.", dir=parent))
    published = False
    try:
        os.chmod(staging, 0o700)
        license_dir = staging / "licenses"
        license_dir.mkdir(mode=0o700)
        for relative, raw in sorted(files.items()):
            destination = staging.joinpath(*PurePath(relative).parts)
            _write_file(destination, raw)
        _fsync_dir(license_dir)
        os.chmod(license_dir, DIR_MODE)
        _fsync_dir(staging)
        os.chmod(staging, DIR_MODE)
        os.rename(staging, output_path)
        published = True
        _fsync_dir(parent)
        return verify_bundle(str(output_path))
    finally:
        if not published and staging.exists():
            os.chmod(staging, 0o700)
            license_dir = staging / "licenses"
            if license_dir.exists():
                os.chmod(license_dir, 0o700)
            shutil.rmtree(staging)


def _strict_file(root: Path, relative: str, expected: dict[str, Any]) -> bytes:
    relative_path = PurePath(relative)
    path = root.joinpath(*relative_path.parts)
    if (
        relative_path.is_absolute()
        or ".." in relative_path.parts
        or relative_path.as_posix() != relative
    ):
        raise SupplyChainError("bundle document path is invalid")
    metadata = path.lstat()
    if not stat.S_ISREG(metadata.st_mode) or stat.S_ISLNK(metadata.st_mode):
        raise SupplyChainError("bundle document is not a regular file")
    if stat.S_IMODE(metadata.st_mode) != FILE_MODE:
        raise SupplyChainError("bundle document mode is not 0444")
    raw = _read_regular(path, MAX_JSON_BYTES)
    if len(raw) != expected["size"] or _sha(raw) != expected["sha256"]:
        raise SupplyChainError("bundle document digest does not match manifest")
    return raw


def verify_bundle(root: str) -> dict[str, Any]:
    root_path = _canonical(root, exists=True)
    root_stat = root_path.lstat()
    if not stat.S_ISDIR(root_stat.st_mode) or stat.S_ISLNK(root_stat.st_mode):
        raise SupplyChainError("supply-chain root is not a non-link directory")
    if stat.S_IMODE(root_stat.st_mode) != DIR_MODE:
        raise SupplyChainError("supply-chain root mode is not 0555")
    license_dir = root_path / "licenses"
    license_stat = license_dir.lstat()
    if not stat.S_ISDIR(license_stat.st_mode) or stat.S_ISLNK(license_stat.st_mode):
        raise SupplyChainError("license text directory is invalid")
    if stat.S_IMODE(license_stat.st_mode) != DIR_MODE:
        raise SupplyChainError("license text directory mode is not 0555")
    manifest_path = root_path / "manifest.json"
    if stat.S_IMODE(manifest_path.lstat().st_mode) != FILE_MODE:
        raise SupplyChainError("supply-chain manifest mode is not 0444")
    manifest = _load_json_bytes(_read_regular(manifest_path, MAX_JSON_BYTES), "bundle manifest")
    fields = {
        "schema",
        "source_tree",
        "target",
        "allocator_family",
        "allocator_build_identity",
        "cargo_lock_sha256",
        "policy_sha256",
        "sealed_manifest_sha256",
        "sealed_artifacts",
        "documents",
    }
    if not isinstance(manifest, dict) or set(manifest) != fields:
        raise SupplyChainError("bundle manifest fields are invalid")
    if manifest["schema"] != BUNDLE_SCHEMA or TREE.fullmatch(str(manifest["source_tree"])) is None:
        raise SupplyChainError("bundle manifest schema or source tree is invalid")
    if manifest["target"] not in TARGETS.values() or manifest["allocator_family"] not in {
        "system",
        "mimalloc",
    }:
        raise SupplyChainError("bundle target or allocator family is invalid")
    for field in ("cargo_lock_sha256", "policy_sha256", "sealed_manifest_sha256"):
        if not isinstance(manifest[field], str) or DIGEST.fullmatch(manifest[field]) is None:
            raise SupplyChainError(f"bundle digest is invalid: {field}")
    identity = manifest["allocator_build_identity"]
    if not isinstance(identity, str):
        raise SupplyChainError("bundle allocator identity is invalid")
    validate_identity(identity)
    if f"family={manifest['allocator_family']} " not in identity or "target-env=musl" not in identity:
        raise SupplyChainError("bundle allocator identity does not match family")
    artifacts = manifest["sealed_artifacts"]
    if not isinstance(artifacts, list) or [item.get("name") for item in artifacts] != sorted(
        ROOT_ARTIFACTS
    ):
        raise SupplyChainError("bundle sealed artifact records are invalid")
    for artifact in artifacts:
        if not isinstance(artifact, dict) or set(artifact) != {
            "name",
            "size",
            "sha256",
            "allocator_build_identity",
        }:
            raise SupplyChainError("bundle sealed artifact fields are invalid")
        if (
            not isinstance(artifact["size"], int)
            or artifact["size"] < 0
            or DIGEST.fullmatch(str(artifact["sha256"])) is None
            or artifact["allocator_build_identity"] != identity
        ):
            raise SupplyChainError("bundle sealed artifact value is invalid")
    documents = manifest["documents"]
    if not isinstance(documents, list) or not documents:
        raise SupplyChainError("bundle documents are absent")
    by_path = {}
    raw_by_path = {}
    for document in documents:
        if not isinstance(document, dict) or set(document) != {"path", "size", "sha256"}:
            raise SupplyChainError("bundle document fields are invalid")
        path = document["path"]
        if (
            not isinstance(path, str)
            or not path
            or path == "manifest.json"
            or path in by_path
            or not isinstance(document["size"], int)
            or document["size"] < 0
            or DIGEST.fullmatch(str(document["sha256"])) is None
        ):
            raise SupplyChainError("bundle document value is invalid")
        by_path[path] = document
        raw_by_path[path] = _strict_file(root_path, path, document)
    if list(by_path) != sorted(by_path):
        raise SupplyChainError("bundle documents are not sorted")
    required = {"Cargo.lock", "bom.cdx.json", "licenses.json", "policy.json"}
    if not required.issubset(by_path):
        raise SupplyChainError("required bundle document is absent")
    descendants = list(root_path.rglob("*"))
    actual_files = {
        path.relative_to(root_path).as_posix()
        for path in descendants
        if path.is_file() or path.is_symlink()
    }
    actual_dirs = {
        path.relative_to(root_path).as_posix()
        for path in descendants
        if path.is_dir() and not path.is_symlink()
    }
    if actual_files != set(by_path) | {"manifest.json"}:
        raise SupplyChainError("bundle has missing or extra files")
    if actual_dirs != {"licenses"}:
        raise SupplyChainError("bundle has missing or extra directories")
    policy = load_policy(raw_by_path["policy.json"])
    if _sha(raw_by_path["policy.json"]) != manifest["policy_sha256"]:
        raise SupplyChainError("bundle policy digest is inconsistent")
    if _sha(raw_by_path["Cargo.lock"]) != manifest["cargo_lock_sha256"]:
        raise SupplyChainError("bundle Cargo.lock digest is inconsistent")
    lock = _lock_packages(raw_by_path["Cargo.lock"])
    bom = _load_json_bytes(raw_by_path["bom.cdx.json"], "CycloneDX document")
    if not isinstance(bom, dict) or set(bom) != {
        "$schema",
        "bomFormat",
        "specVersion",
        "version",
        "metadata",
        "components",
        "dependencies",
    }:
        raise SupplyChainError("CycloneDX top-level fields are invalid")
    if (
        bom["$schema"] != CYCLONEDX_SCHEMA
        or bom["bomFormat"] != "CycloneDX"
        or bom["specVersion"] != "1.5"
        or bom["version"] != 1
    ):
        raise SupplyChainError("CycloneDX identity is invalid")
    components = bom["components"]
    if not isinstance(components, list) or not components:
        raise SupplyChainError("CycloneDX components are absent")
    component_map = {}
    for component in components:
        if not isinstance(component, dict):
            raise SupplyChainError("CycloneDX component is invalid")
        bom_ref = component.get("bom-ref")
        choices = component.get("licenses")
        if (
            not isinstance(bom_ref, str)
            or bom_ref in component_map
            or not isinstance(choices, list)
            or len(choices) != 1
            or not isinstance(choices[0], dict)
            or set(choices[0]) != {"expression"}
        ):
            raise SupplyChainError("CycloneDX component identity or license is invalid")
        validate_spdx(choices[0]["expression"], policy)
        properties = component.get("properties")
        if not isinstance(properties, list):
            raise SupplyChainError("CycloneDX component properties are invalid")
        property_map = {}
        for item in properties:
            if (
                not isinstance(item, dict)
                or set(item) != {"name", "value"}
                or not isinstance(item["name"], str)
                or not isinstance(item["value"], str)
                or item["name"] in property_map
            ):
                raise SupplyChainError("CycloneDX component property is invalid")
            property_map[item["name"]] = item["value"]
        if [item["name"] for item in properties] != sorted(property_map):
            raise SupplyChainError("CycloneDX component properties are not sorted")
        source_kind = property_map.get("cognivium:source-kind")
        name = component.get("name")
        version = component.get("version")
        if not isinstance(name, str) or not isinstance(version, str):
            raise SupplyChainError("CycloneDX component name or version is invalid")
        if source_kind == "crates.io":
            lock_package = lock.get((name, version, REGISTRY_SOURCE))
            checksum = None if lock_package is None else lock_package.get("checksum")
            if component.get("hashes") != [{"alg": "SHA-256", "content": checksum}]:
                raise SupplyChainError("CycloneDX registry checksum does not match Cargo.lock")
        elif source_kind == "workspace":
            if (name, version, None) not in lock or "hashes" in component:
                raise SupplyChainError("CycloneDX workspace component does not match Cargo.lock")
            if property_map.get("cognivium:source-tree") != manifest["source_tree"]:
                raise SupplyChainError("CycloneDX workspace component source tree is invalid")
            relative_manifest = property_map.get("cognivium:manifest-path")
            if (
                not isinstance(relative_manifest, str)
                or PurePath(relative_manifest).is_absolute()
                or ".." in PurePath(relative_manifest).parts
            ):
                raise SupplyChainError("CycloneDX workspace manifest path is invalid")
        else:
            raise SupplyChainError("CycloneDX component source kind is invalid")
        component_map[bom_ref] = component
    if [item["bom-ref"] for item in components] != sorted(component_map):
        raise SupplyChainError("CycloneDX components are not sorted")
    metadata = bom["metadata"]
    if not isinstance(metadata, dict) or set(metadata) != {"component"}:
        raise SupplyChainError("CycloneDX metadata is invalid")
    aggregate = metadata["component"]
    if not isinstance(aggregate, dict) or aggregate.get("name") != "cognivium-production-pair":
        raise SupplyChainError("CycloneDX aggregate component is invalid")
    aggregate_ref = aggregate.get("bom-ref")
    aggregate_properties = aggregate.get("properties")
    if not isinstance(aggregate_ref, str) or not isinstance(aggregate_properties, list):
        raise SupplyChainError("CycloneDX aggregate identity is invalid")
    aggregate_property_map = {}
    for item in aggregate_properties:
        if (
            not isinstance(item, dict)
            or set(item) != {"name", "value"}
            or item["name"] in aggregate_property_map
        ):
            raise SupplyChainError("CycloneDX aggregate property is invalid")
        aggregate_property_map[item["name"]] = item["value"]
    expected_aggregate_properties = {
        "cognivium:allocator-family": manifest["allocator_family"],
        "cognivium:allocator-identity": manifest["allocator_build_identity"],
        "cognivium:cargo-lock-sha256": manifest["cargo_lock_sha256"],
        "cognivium:sealed-manifest-sha256": manifest["sealed_manifest_sha256"],
        "cognivium:source-tree": manifest["source_tree"],
        "cognivium:target": manifest["target"],
    }
    if aggregate_property_map != expected_aggregate_properties:
        raise SupplyChainError("CycloneDX aggregate properties do not match bundle manifest")
    dependencies = bom["dependencies"]
    if not isinstance(dependencies, list):
        raise SupplyChainError("CycloneDX dependency graph is invalid")
    dependency_refs = []
    allowed_refs = set(component_map) | {aggregate_ref}
    for dependency in dependencies:
        if (
            not isinstance(dependency, dict)
            or set(dependency) != {"ref", "dependsOn"}
            or dependency.get("ref") not in allowed_refs
            or not isinstance(dependency.get("dependsOn"), list)
            or dependency["dependsOn"] != sorted(set(dependency["dependsOn"]))
            or not set(dependency["dependsOn"]).issubset(component_map)
        ):
            raise SupplyChainError("CycloneDX dependency edge is invalid")
        dependency_refs.append(dependency["ref"])
    if dependency_refs != sorted(allowed_refs):
        raise SupplyChainError("CycloneDX dependency graph closure is invalid")
    package_names = {item.get("name"): item.get("version") for item in components}
    present_mimalloc = {
        name: package_names[name] for name in MIMALLOC_PACKAGES if name in package_names
    }
    if manifest["allocator_family"] == "system" and present_mimalloc:
        raise SupplyChainError("system bundle contains mimalloc components")
    if manifest["allocator_family"] == "mimalloc" and present_mimalloc != MIMALLOC_PACKAGES:
        raise SupplyChainError("mimalloc bundle component identity is invalid")
    inventory = _load_json_bytes(raw_by_path["licenses.json"], "license inventory")
    if not isinstance(inventory, dict) or set(inventory) != {"schema", "source_tree", "components"}:
        raise SupplyChainError("license inventory fields are invalid")
    if inventory["schema"] != LICENSE_SCHEMA or inventory["source_tree"] != manifest["source_tree"]:
        raise SupplyChainError("license inventory identity is invalid")
    license_components = inventory["components"]
    if not isinstance(license_components, list):
        raise SupplyChainError("license inventory components are invalid")
    license_refs = []
    policy_exceptions = {
        (item["name"], item["version"], item["license"], item["checksum"]): item
        for item in policy["missing_text_exceptions"]
    }
    consumed_exceptions = set()
    referenced_texts = set()
    for record in license_components:
        if not isinstance(record, dict) or record.get("bom_ref") not in component_map:
            raise SupplyChainError("license inventory component is unknown")
        license_refs.append(record["bom_ref"])
        component = component_map[record["bom_ref"]]
        if (
            record.get("name") != component.get("name")
            or record.get("version") != component.get("version")
            or record.get("normalized") != component["licenses"][0]["expression"]
            or validate_spdx(record.get("declared"), policy) != record.get("normalized")
        ):
            raise SupplyChainError("license inventory does not match CycloneDX")
        texts = record.get("texts")
        if not isinstance(texts, list):
            raise SupplyChainError("license inventory texts are invalid")
        if record.get("text_status") == "bundled" and not texts:
            raise SupplyChainError("bundled license record has no text")
        if record.get("text_status") == "declared-only" and texts:
            raise SupplyChainError("declared-only license record has text")
        if record.get("text_status") not in {"bundled", "declared-only"}:
            raise SupplyChainError("license text status is invalid")
        base_fields = {
            "bom_ref",
            "name",
            "version",
            "declared",
            "normalized",
            "text_status",
            "texts",
        }
        if component_map[record["bom_ref"]].get("hashes") is not None:
            base_fields.add("cargo_checksum")
            if record.get("cargo_checksum") != component_map[record["bom_ref"]]["hashes"][0][
                "content"
            ]:
                raise SupplyChainError("license inventory checksum does not match CycloneDX")
        if record.get("text_status") == "declared-only":
            base_fields.add("exception_reason")
        if set(record) != base_fields:
            raise SupplyChainError("license inventory component fields are invalid")
        if record.get("text_status") == "declared-only":
            key = (
                record["name"],
                record["version"],
                record["declared"],
                record.get("cargo_checksum"),
            )
            exception = policy_exceptions.get(key)
            if exception is None or record.get("exception_reason") != exception["reason"]:
                raise SupplyChainError("declared-only license exception is not approved")
            consumed_exceptions.add(key)
        for text in texts:
            if not isinstance(text, dict) or set(text) != {"path", "sha256", "size", "source_name"}:
                raise SupplyChainError("license text record fields are invalid")
            if (
                text["path"] not in by_path
                or not text["path"].startswith("licenses/")
                or text["sha256"] != by_path[text["path"]]["sha256"]
                or text["size"] != by_path[text["path"]]["size"]
                or not isinstance(text["source_name"], str)
                or not text["source_name"]
                or PurePath(text["source_name"]).name != text["source_name"]
                or any(ord(character) < 32 for character in text["source_name"])
            ):
                raise SupplyChainError("license text record does not match a bundled document")
            referenced_texts.add(text["path"])
    if license_refs != sorted(component_map) or len(license_refs) != len(set(license_refs)):
        raise SupplyChainError("license inventory component closure is invalid")
    if consumed_exceptions != set(policy_exceptions):
        raise SupplyChainError("license policy contains an unused missing-text exception")
    bundled_texts = {path for path in by_path if path.startswith("licenses/")}
    if referenced_texts != bundled_texts:
        raise SupplyChainError("license text document closure is invalid")
    return manifest


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("create")
    create.add_argument("--family", required=True, choices=("system", "mimalloc"))
    create.add_argument("--arch", required=True, choices=tuple(TARGETS))
    create.add_argument("--cargo-json", required=True)
    create.add_argument("--sealed-root", required=True)
    create.add_argument("--output", required=True)
    create.add_argument("--project-root", required=True)
    create.add_argument("--policy", required=True)
    verify = commands.add_parser("verify")
    verify.add_argument("--root", required=True)
    return parser


def main(argv: list[str] | None = None) -> int:
    arguments = _parser().parse_args(argv)
    try:
        if arguments.command == "create":
            result = create_bundle(
                family=arguments.family,
                arch=arguments.arch,
                cargo_json=arguments.cargo_json,
                sealed_root=arguments.sealed_root,
                output=arguments.output,
                project_root=arguments.project_root,
                policy_path=arguments.policy,
            )
        else:
            result = verify_bundle(arguments.root)
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except (SupplyChainError, IdentityError, OSError, ValueError, TypeError) as error:
        print(f"production supply-chain contract failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
