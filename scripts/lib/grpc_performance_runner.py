#!/usr/bin/env python3
"""Run governed local smoke or fixed cgroup gRPC performance certification."""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import re
import secrets
import shutil
import ssl
import stat
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Protocol

import allocator_cgroup
import allocator_correctness
import allocator_pressure
import allocator_pressure_runner as cgroup_common
import grpc_performance
import sealed_artifacts

FIXTURE_SCHEMA = "cognivium.grpc-performance-fixture.v1"
CLIENT_SECRETS_SCHEMA = "cognivium.grpc-performance-client-secrets.v1"
CONSUMER_SCHEMA = "cognivium.grpc-performance-consumer.v1"
MAXIMUM_MANIFEST_BYTES = 16 * 1024 * 1024
MAXIMUM_PRIVATE_BYTES = 16 * 1024
MAXIMUM_FILE_BYTES = 1024 * 1024 * 1024
MAXIMUM_FILES = 16_384
MAXIMUM_OUTPUT_BYTES = grpc_performance.MAXIMUM_SAMPLE_BYTES
MAXIMUM_LOG_BYTES = 64 * 1024 * 1024
MAXIMUM_READINESS_BYTES = 4096
READ_BUFFER_BYTES = 1024 * 1024
STARTUP_TIMEOUT_SECONDS = 90.0
READINESS_PROBE_TIMEOUT_SECONDS = 0.5
CONSUMER_TIMEOUT_SECONDS = 30.0 * 60.0
SHUTDOWN_TIMEOUT_SECONDS = 60.0
FIXTURE_TIMEOUT_SECONDS = 30.0 * 60.0
MINIMUM_SCRATCH_BYTES = 4 * 1024**3
PRODUCTION_PAIRS = grpc_performance.MINIMUM_CERTIFICATION_PAIRS
WARMUP_FIXTURE_SEED = 1_000_000
PSI_LIMIT = 5.0
CGROUP_LAUNCHER = Path(__file__).resolve().with_name("allocator_cgroup_exec.py")
TOKEN = re.compile(r"grpc-performance-[0-9a-f]{64}")
FIXTURE_PURPOSE = "research"
FIXTURE_WORKSPACE = "space-a"

SHAPE = {
    "resources": 4096,
    "small_rows": 3,
    "small_bytes": 32,
    "medium_rows": 1024,
    "medium_bytes": 256,
    "wide_rows": 4096,
    "wide_bytes": 4096,
}

MANIFEST_FIELDS = {
    "schema",
    "ordinal",
    "fixture_digest",
    "shape",
    "base_head_seq",
    "arm_head_seq",
    "arms",
    "shared",
    "directories",
    "files",
}


class RunnerError(RuntimeError):
    """The governed gRPC performance runner contract was not satisfied."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RunnerError(message)


def exact_fields(value: Any, fields: set[str], label: str) -> dict[str, Any]:
    require(isinstance(value, dict), f"{label} must be an object")
    require(set(value) == fields, f"{label} fields differ")
    return value


def uint(value: Any, label: str, *, positive: bool = False) -> int:
    require(
        isinstance(value, int) and not isinstance(value, bool),
        f"{label} must be an unsigned integer",
    )
    require(value > 0 if positive else value >= 0, f"{label} is out of range")
    require(value <= grpc_performance.MASK64, f"{label} exceeds u64")
    return value


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for name, value in pairs:
        require(name not in result, f"duplicate JSON field: {name}")
        result[name] = value
    return result


def strict_json(raw: bytes, label: str) -> dict[str, Any]:
    try:
        value = json.loads(
            raw.decode("utf-8", errors="strict"), object_pairs_hook=_strict_object
        )
    except (UnicodeError, json.JSONDecodeError) as error:
        raise RunnerError(f"{label} JSON is invalid: {error}") from error
    require(isinstance(value, dict), f"{label} root differs")
    return value


def canonical_directory(value: str, label: str) -> Path:
    require(
        isinstance(value, str)
        and value.startswith("/")
        and not any(character in value for character in "\x00\n\r\t"),
        f"{label} path differs",
    )
    candidate = Path(value)
    try:
        resolved = candidate.resolve(strict=True)
        metadata = candidate.lstat()
    except OSError as error:
        raise RunnerError(f"cannot resolve {label}: {error}") from error
    require(resolved == candidate, f"{label} must already be canonical")
    require(
        stat.S_ISDIR(metadata.st_mode) and not stat.S_ISLNK(metadata.st_mode),
        f"{label} must be a non-link directory",
    )
    return candidate


def canonical_new_file(value: str, label: str) -> Path:
    require(
        isinstance(value, str)
        and value.startswith("/")
        and not any(character in value for character in "\x00\n\r\t"),
        f"{label} path differs",
    )
    candidate = Path(value)
    require(candidate.name not in {"", ".", ".."}, f"{label} name differs")
    parent = canonical_directory(str(candidate.parent), f"{label} parent")
    require(candidate.parent == parent, f"{label} parent differs")
    require(not os.path.lexists(candidate), f"{label} already exists")
    return candidate


def _snapshot(metadata: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        metadata.st_dev,
        metadata.st_ino,
        metadata.st_size,
        metadata.st_mtime_ns,
        metadata.st_ctime_ns,
        metadata.st_nlink,
    )


def read_regular(
    path: Path, maximum: int, label: str, *, mode: int | None = None
) -> bytes:
    require(0 < maximum <= MAXIMUM_LOG_BYTES, f"{label} read bound differs")
    try:
        before = path.lstat()
    except OSError as error:
        raise RunnerError(f"cannot stat {label}: {error}") from error
    require(
        stat.S_ISREG(before.st_mode)
        and not stat.S_ISLNK(before.st_mode)
        and before.st_nlink == 1,
        f"{label} must be a single-link regular file",
    )
    require(0 <= before.st_size <= maximum, f"{label} exceeds its size bound")
    if mode is not None:
        require(stat.S_IMODE(before.st_mode) == mode, f"{label} mode differs")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as error:
        raise RunnerError(f"cannot open {label}: {error}") from error
    try:
        opened = os.fstat(descriptor)
        require(
            _snapshot(opened) == _snapshot(before), f"{label} changed while opening"
        )
        chunks: list[bytes] = []
        total = 0
        while True:
            block = os.read(descriptor, min(READ_BUFFER_BYTES, maximum + 1 - total))
            if not block:
                break
            chunks.append(block)
            total += len(block)
            require(total <= maximum, f"{label} exceeds its size bound")
        after = os.fstat(descriptor)
        require(_snapshot(after) == _snapshot(opened), f"{label} changed while reading")
        require(total == opened.st_size, f"{label} length changed while reading")
        return b"".join(chunks)
    finally:
        os.close(descriptor)


def _digest_file(path: Path, expected_size: int, label: str) -> str:
    require(0 <= expected_size <= MAXIMUM_FILE_BYTES, f"{label} size differs")
    try:
        before = path.lstat()
    except OSError as error:
        raise RunnerError(f"cannot stat {label}: {error}") from error
    require(
        stat.S_ISREG(before.st_mode)
        and not stat.S_ISLNK(before.st_mode)
        and before.st_nlink == 1
        and before.st_size == expected_size,
        f"{label} metadata differs",
    )
    digest = hashlib.sha256()
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        opened = os.fstat(descriptor)
        require(
            _snapshot(opened) == _snapshot(before), f"{label} changed while opening"
        )
        total = 0
        while True:
            block = os.read(descriptor, READ_BUFFER_BYTES)
            if not block:
                break
            total += len(block)
            require(total <= expected_size, f"{label} length differs")
            digest.update(block)
        after = os.fstat(descriptor)
        require(
            total == expected_size and _snapshot(after) == _snapshot(opened),
            f"{label} changed while hashing",
        )
    finally:
        os.close(descriptor)
    return digest.hexdigest()


def relative_path(value: Any, label: str) -> str:
    require(
        isinstance(value, str)
        and 0 < len(value.encode()) <= 4096
        and "\\" not in value
        and not any(character in value for character in "\x00\n\r\t"),
        f"{label} path differs",
    )
    path = PurePosixPath(value)
    require(
        not path.is_absolute()
        and value == path.as_posix()
        and all(part not in {"", ".", ".."} for part in path.parts),
        f"{label} path is not canonical",
    )
    return value


def _walk_fixture(root: Path) -> tuple[dict[str, int], dict[str, os.stat_result]]:
    directories: dict[str, int] = {}
    files: dict[str, os.stat_result] = {}

    def visit(directory: Path) -> None:
        try:
            entries = sorted(os.scandir(directory), key=lambda entry: entry.name)
        except OSError as error:
            raise RunnerError(f"cannot enumerate fixture: {error}") from error
        for entry in entries:
            path = Path(entry.path)
            if path == root / "fixture-manifest.json":
                continue
            relative = relative_path(
                path.relative_to(root).as_posix(), "fixture member"
            )
            try:
                metadata = entry.stat(follow_symlinks=False)
            except OSError as error:
                raise RunnerError(f"cannot stat fixture member: {error}") from error
            require(not entry.is_symlink(), "fixture contains a symbolic link")
            if stat.S_ISDIR(metadata.st_mode):
                directories[relative] = stat.S_IMODE(metadata.st_mode)
                visit(path)
            elif stat.S_ISREG(metadata.st_mode):
                require(metadata.st_nlink == 1, "fixture contains a hard-linked file")
                require(
                    metadata.st_size <= MAXIMUM_FILE_BYTES,
                    "fixture file exceeds the size bound",
                )
                files[relative] = metadata
            else:
                raise RunnerError("fixture contains an unsupported member type")
            require(
                len(directories) + len(files) <= MAXIMUM_FILES,
                "fixture member count exceeds the bound",
            )

    visit(root)
    return directories, files


@dataclass(frozen=True, repr=False)
class VerifiedFixture:
    root: Path
    ordinal: int
    fixture_digest: str
    manifest_sha256: str
    bearer_token: str
    expires_at_ms: int
    server_ca_file: Path
    client_certificate_file: Path
    client_private_key_file: Path
    server_name: str
    secret_values: tuple[bytes, ...]

    def __repr__(self) -> str:
        return (
            "VerifiedFixture("
            f"root={self.root!r}, ordinal={self.ordinal}, "
            f"fixture_digest={self.fixture_digest!r}, secrets=<redacted>)"
        )

    def database(self, arm: str) -> Path:
        require(arm in grpc_performance.ARMS, "fixture arm differs")
        return self.root / arm / "database"

    def security_control(self, arm: str) -> Path:
        require(arm in grpc_performance.ARMS, "fixture arm differs")
        return self.root / arm / "security-control.json"


def _manifest_directories(value: Any) -> list[dict[str, Any]]:
    require(isinstance(value, list), "fixture directory inventory differs")
    records: list[dict[str, Any]] = []
    paths: set[str] = set()
    for raw in value:
        record = exact_fields(raw, {"path", "mode"}, "fixture directory record")
        path = relative_path(record["path"], "fixture directory")
        require(path not in paths, "fixture directory inventory is duplicated")
        mode = uint(record["mode"], "fixture directory mode")
        require(0 <= mode <= 0o777, "fixture directory mode differs")
        paths.add(path)
        records.append({"path": path, "mode": mode})
    require(
        [record["path"] for record in records] == sorted(paths),
        "fixture directory inventory is not sorted",
    )
    return records


def _manifest_files(value: Any) -> list[dict[str, Any]]:
    require(isinstance(value, list), "fixture file inventory differs")
    records: list[dict[str, Any]] = []
    paths: set[str] = set()
    for raw in value:
        record = exact_fields(
            raw, {"path", "bytes", "mode", "sha256"}, "fixture file record"
        )
        path = relative_path(record["path"], "fixture file")
        require(path not in paths, "fixture file inventory is duplicated")
        size = uint(record["bytes"], "fixture file bytes")
        mode = uint(record["mode"], "fixture file mode")
        require(
            size <= MAXIMUM_FILE_BYTES and mode <= 0o777,
            "fixture file metadata differs",
        )
        digest = record["sha256"]
        require(
            isinstance(digest, str) and grpc_performance.DIGEST.fullmatch(digest),
            "fixture file digest differs",
        )
        paths.add(path)
        records.append({"path": path, "bytes": size, "mode": mode, "sha256": digest})
    require(
        [record["path"] for record in records] == sorted(paths),
        "fixture file inventory is not sorted",
    )
    return records


def _verify_control(root: Path, arm: str) -> None:
    path = root / arm / "security-control.json"
    control = strict_json(
        read_regular(
            path, MAXIMUM_PRIVATE_BYTES, f"{arm} security control", mode=0o600
        ),
        f"{arm} security control",
    )
    exact_fields(
        control,
        {
            "format",
            "source",
            "authority",
            "mode",
            "refresh_interval_ms",
            "work_timeout_ms",
            "work_candidates",
            "work_io_bytes",
            "tenants",
        },
        f"{arm} security control",
    )
    require(
        control["format"] == "cognivium.security-anchor-control.v1"
        and control["source"] == str(root / arm / "security-source")
        and control["authority"] == "grpc-performance-fixture"
        and control["mode"] == "publish"
        and control["refresh_interval_ms"] == 1000
        and control["work_timeout_ms"] == 30000
        and control["work_candidates"] == 65536
        and control["work_io_bytes"] == 268435456
        and control["tenants"]
        == [{"tenant": "tenant-a", "subject": "admin", "identity_generation": 7}],
        f"{arm} security control values differ",
    )


def _verify_tls(root: Path) -> None:
    tls_path = root / "shared" / "transport-tls.json"
    tls = strict_json(
        read_regular(tls_path, MAXIMUM_PRIVATE_BYTES, "transport TLS", mode=0o600),
        "transport TLS",
    )
    exact_fields(
        tls,
        {
            "format",
            "generation",
            "mode",
            "certificateChainFile",
            "privateKeyFile",
            "clientCaFile",
            "trustDomains",
            "bindings",
            "connections",
            "handshake",
        },
        "transport TLS",
    )
    require(
        tls["format"] == "cognivium.transport-tls.v1"
        and tls["generation"] == 1
        and tls["mode"] == "mutual-spiffe"
        and tls["certificateChainFile"] == str(root / "shared" / "server.pem")
        and tls["privateKeyFile"] == str(root / "shared" / "server.key")
        and tls["clientCaFile"] == str(root / "shared" / "client-ca.pem")
        and tls["trustDomains"] == ["example.org"],
        "transport TLS identity differs",
    )
    require(
        tls["bindings"]
        == [
            {
                "identity": "spiffe://example.org/agents/performance-reader",
                "tenants": ["tenant-a"],
                "subjects": ["reader"],
                "actions": [
                    "audit.read",
                    "metrics.read",
                    "query.execute",
                    "resource.read",
                ],
            }
        ]
        and tls["connections"] == {"maximumConcurrent": 64, "maximumPerIp": 64}
        and tls["handshake"]
        == {"timeoutMillis": 3000, "maximumConcurrent": 16, "acceptedQueue": 16},
        "transport TLS policy differs",
    )


def verify_fixture(
    root: str, *, expected_ordinal: int | None = None
) -> VerifiedFixture:
    fixture_root = canonical_directory(root, "fixture root")
    metadata = fixture_root.lstat()
    require(
        stat.S_IMODE(metadata.st_mode) == 0o700 and metadata.st_uid == os.geteuid(),
        "fixture root ownership or mode differs",
    )
    manifest_path = fixture_root / "fixture-manifest.json"
    manifest_raw = read_regular(
        manifest_path,
        MAXIMUM_MANIFEST_BYTES,
        "fixture manifest",
        mode=0o400,
    )
    manifest = exact_fields(
        strict_json(manifest_raw, "fixture manifest"),
        MANIFEST_FIELDS,
        "fixture manifest",
    )
    require(manifest["schema"] == FIXTURE_SCHEMA, "fixture manifest schema differs")
    ordinal = uint(manifest["ordinal"], "fixture ordinal")
    require(ordinal <= 1_000_000, "fixture ordinal exceeds its bound")
    if expected_ordinal is not None:
        require(ordinal == expected_ordinal, "fixture ordinal differs")
    digest = manifest["fixture_digest"]
    require(
        isinstance(digest, str) and grpc_performance.DIGEST.fullmatch(digest),
        "fixture digest differs",
    )
    require(manifest["shape"] == SHAPE, "fixture production shape differs")
    base_head = uint(manifest["base_head_seq"], "fixture base head", positive=True)
    arm_head = uint(manifest["arm_head_seq"], "fixture arm head", positive=True)
    require(arm_head > base_head, "fixture arm head does not follow its base")
    arms = exact_fields(manifest["arms"], set(grpc_performance.ARMS), "fixture arms")
    for arm in grpc_performance.ARMS:
        expected = {
            "database": f"{arm}/database",
            "security_source": f"{arm}/security-source",
            "security_control_file": f"{arm}/security-control.json",
        }
        require(
            exact_fields(
                arms[arm],
                {"database", "security_source", "security_control_file"},
                f"{arm} fixture arm",
            )
            == expected,
            f"{arm} fixture paths differ",
        )
    shared = exact_fields(
        manifest["shared"],
        {"api_keys_file", "client_secrets_file", "transport_tls_file"},
        "fixture shared paths",
    )
    require(
        shared
        == {
            "api_keys_file": "shared/api-keys.txt",
            "client_secrets_file": "shared/client-secrets.json",
            "transport_tls_file": "shared/transport-tls.json",
        },
        "fixture shared paths differ",
    )

    manifest_directories = _manifest_directories(manifest["directories"])
    manifest_files = _manifest_files(manifest["files"])
    require(
        len(manifest_directories) + len(manifest_files) <= MAXIMUM_FILES,
        "fixture inventory exceeds its count bound",
    )
    directory_paths = {record["path"] for record in manifest_directories}
    file_paths = {record["path"] for record in manifest_files}
    require(directory_paths.isdisjoint(file_paths), "fixture inventory paths overlap")
    required_directories = {
        "shared",
        "http",
        "http/database",
        "http/security-source",
        "grpc",
        "grpc/database",
        "grpc/security-source",
    }
    required_files = {
        "shared/api-keys.txt",
        "shared/client-secrets.json",
        "shared/transport-tls.json",
        "shared/server-ca.pem",
        "shared/client-ca.pem",
        "shared/server.pem",
        "shared/server.key",
        "shared/client.pem",
        "shared/client.key",
        "http/security-control.json",
        "grpc/security-control.json",
    }
    require(
        required_directories <= directory_paths,
        "fixture required directories are absent",
    )
    require(required_files <= file_paths, "fixture required files are absent")

    actual_directories, actual_files = _walk_fixture(fixture_root)
    expected_directory_modes = {
        record["path"]: record["mode"] for record in manifest_directories
    }
    require(
        actual_directories == expected_directory_modes,
        "fixture directory closure differs",
    )
    expected_files = {record["path"]: record for record in manifest_files}
    require(set(actual_files) == set(expected_files), "fixture file closure differs")
    for relative, record in expected_files.items():
        actual = actual_files[relative]
        require(
            stat.S_IMODE(actual.st_mode) == record["mode"]
            and actual.st_size == record["bytes"],
            f"fixture file metadata differs: {relative}",
        )
        require(
            _digest_file(
                fixture_root / relative,
                record["bytes"],
                f"fixture file {relative}",
            )
            == record["sha256"],
            f"fixture file digest differs: {relative}",
        )
    for relative in required_files:
        require(
            expected_files[relative]["mode"] == 0o600,
            f"private fixture mode differs: {relative}",
        )

    secrets_raw = read_regular(
        fixture_root / "shared" / "client-secrets.json",
        MAXIMUM_PRIVATE_BYTES,
        "client secrets",
        mode=0o600,
    )
    secrets = exact_fields(
        strict_json(secrets_raw, "client secrets"),
        {
            "schema",
            "bearer_token",
            "server_ca_file",
            "client_certificate_file",
            "client_private_key_file",
            "server_name",
            "expires_at_ms",
        },
        "client secrets",
    )
    token = secrets["bearer_token"]
    require(
        secrets["schema"] == CLIENT_SECRETS_SCHEMA
        and isinstance(token, str)
        and TOKEN.fullmatch(token) is not None,
        "client secret identity differs",
    )
    expected_secret_paths = {
        "server_ca_file": fixture_root / "shared" / "server-ca.pem",
        "client_certificate_file": fixture_root / "shared" / "client.pem",
        "client_private_key_file": fixture_root / "shared" / "client.key",
    }
    for name, path in expected_secret_paths.items():
        require(secrets[name] == str(path), f"client secret path differs: {name}")
    require(secrets["server_name"] == "localhost", "client server name differs")
    expires_at_ms = uint(secrets["expires_at_ms"], "client expiry", positive=True)
    now_ms = time.time_ns() // 1_000_000
    require(
        now_ms + 60 * 60 * 1000 < expires_at_ms <= now_ms + 49 * 60 * 60 * 1000,
        "client credential lifetime differs",
    )
    api_keys_raw = read_regular(
        fixture_root / "shared" / "api-keys.txt",
        MAXIMUM_PRIVATE_BYTES,
        "API keys",
        mode=0o600,
    )
    expected_api_key = (
        f"{token}=tenant-a|subject=reader|"
        "allow=resource.read+query.execute+metrics.read+audit.read|"
        f"workspaces={FIXTURE_WORKSPACE}|purposes={FIXTURE_PURPOSE}|"
        "resources=resource+query+metrics|"
        f"policy_generation=7|expires_at_ms={expires_at_ms}"
    ).encode()
    require(api_keys_raw == expected_api_key, "API key fixture differs")
    _verify_tls(fixture_root)
    for arm in grpc_performance.ARMS:
        _verify_control(fixture_root, arm)

    secret_values = [token.encode(), api_keys_raw]
    for relative in ("shared/server.key", "shared/client.key"):
        secret_values.append(
            read_regular(
                fixture_root / relative,
                MAXIMUM_PRIVATE_BYTES,
                f"private key {relative}",
                mode=0o600,
            )
        )
    return VerifiedFixture(
        root=fixture_root,
        ordinal=ordinal,
        fixture_digest=digest,
        manifest_sha256=hashlib.sha256(manifest_raw).hexdigest(),
        bearer_token=token,
        expires_at_ms=expires_at_ms,
        server_ca_file=expected_secret_paths["server_ca_file"],
        client_certificate_file=expected_secret_paths["client_certificate_file"],
        client_private_key_file=expected_secret_paths["client_private_key_file"],
        server_name="localhost",
        secret_values=tuple(secret_values),
    )


@dataclass(frozen=True)
class BundleSet:
    daemon_snapshot: dict[str, Any]
    tool_snapshot: dict[str, Any]
    daemon: Path
    fixture: Path
    live: Path

    @property
    def daemon_claim(self) -> dict[str, str]:
        return {
            "manifest_sha256": self.daemon_snapshot["manifest_sha256"],
            "cogniviumd_sha256": self.daemon_snapshot["artifacts"]["cogniviumd"][
                "sha256"
            ],
        }

    @property
    def consumer_claim(self) -> dict[str, str]:
        return {
            "manifest_sha256": self.tool_snapshot["manifest_sha256"],
            "binary_sha256": self.tool_snapshot["artifacts"]["grpc_performance_live"][
                "sha256"
            ],
        }


def verify_bundles(daemon_root: str, tool_root: str, source_tree: str) -> BundleSet:
    require(
        isinstance(source_tree, str) and grpc_performance.TREE.fullmatch(source_tree),
        "runner source tree differs",
    )
    daemon_path = canonical_directory(daemon_root, "daemon bundle")
    tool_path = canonical_directory(tool_root, "tool bundle")
    try:
        daemon_bundle = sealed_artifacts.verify(str(daemon_path), source_tree)
        tool_bundle = sealed_artifacts.verify(str(tool_path), source_tree)
    except sealed_artifacts.ContractError as error:
        raise RunnerError(f"sealed bundle verification failed: {error}") from error
    require(
        daemon_bundle["schema"] == sealed_artifacts.SCHEMA_V2
        and tool_bundle["schema"] == sealed_artifacts.SCHEMA_V2,
        "runner bundles lack allocator identities",
    )
    daemon_records = {record["name"]: record for record in daemon_bundle["artifacts"]}
    tool_records = {record["name"]: record for record in tool_bundle["artifacts"]}
    require(set(daemon_records) == {"cogniviumd"}, "daemon bundle members differ")
    require(
        set(tool_records) == {"grpc_performance_fixture", "grpc_performance_live"},
        "tool bundle members differ",
    )
    identities = {
        record["allocator_build_identity"]
        for record in [*daemon_records.values(), *tool_records.values()]
    }
    require(len(identities) == 1, "runner bundle allocator identities differ")
    daemon_snapshot = grpc_performance.bundle_snapshot(
        str(daemon_path), source_tree, "cogniviumd"
    )
    tool_snapshot = grpc_performance.bundle_snapshot(
        str(tool_path), source_tree, "grpc_performance_live"
    )
    return BundleSet(
        daemon_snapshot=daemon_snapshot,
        tool_snapshot=tool_snapshot,
        daemon=daemon_path / "cogniviumd",
        fixture=tool_path / "grpc_performance_fixture",
        live=tool_path / "grpc_performance_live",
    )


class ProductExecution(Protocol):
    def command(self, role: str, binary: Path, arguments: list[str]) -> list[str]: ...

    def started(self, role: str, process: subprocess.Popen[Any]) -> None: ...


class DirectExecution:
    """Local-only execution that cannot make a cgroup certification claim."""

    def __init__(self) -> None:
        self.roles: list[str] = []

    def command(self, role: str, binary: Path, arguments: list[str]) -> list[str]:
        require(role in {"server", "load"}, "local product role differs")
        require(role not in self.roles, "local product role is duplicated")
        require(
            binary.is_absolute() and binary.is_file() and not binary.is_symlink(),
            "local product binary differs",
        )
        require(
            all(
                isinstance(argument, str) and "\x00" not in argument
                for argument in arguments
            ),
            "local product arguments differ",
        )
        self.roles.append(role)
        return [str(binary), *arguments]

    def started(self, role: str, process: subprocess.Popen[Any]) -> None:
        require(
            role in self.roles and process.poll() is None, "local product did not start"
        )


def _cgroup_config(role: str, cpus: str, mems: str) -> allocator_cgroup.CgroupConfig:
    limits = {
        "server": (
            grpc_performance.SERVER_MEMORY_MAX_BYTES,
            grpc_performance.SERVER_MEMORY_HIGH_BYTES,
            grpc_performance.SERVER_PIDS_MAX,
        ),
        "load": (
            grpc_performance.LOAD_MEMORY_MAX_BYTES,
            grpc_performance.LOAD_MEMORY_HIGH_BYTES,
            grpc_performance.LOAD_PIDS_MAX,
        ),
    }
    require(role in limits, "production cgroup role differs")
    maximum, high, pids = limits[role]
    try:
        return allocator_cgroup.CgroupConfig(
            cpus=cpus,
            mems=mems,
            memory_max_bytes=maximum,
            memory_high_bytes=high,
            pids_max=pids,
        ).validated()
    except allocator_cgroup.CgroupError as error:
        raise RunnerError(f"invalid {role} cgroup configuration: {error}") from error


def production_cgroup_configs(
    parent: allocator_cgroup.DelegatedParent,
    server_cpus: str,
    load_cpus: str,
    mems: str,
) -> dict[str, allocator_cgroup.CgroupConfig]:
    values = {
        "server": _cgroup_config("server", server_cpus, mems),
        "load": _cgroup_config("load", load_cpus, mems),
    }
    try:
        server = set(allocator_cgroup.cpu_list(server_cpus))
        load = set(allocator_cgroup.cpu_list(load_cpus))
        parent_cpus = set(parent.cpus_effective)
        selected_mems = set(allocator_cgroup.cpu_list(mems))
        parent_mems = set(parent.mems_effective)
    except allocator_cgroup.CgroupError as error:
        raise RunnerError(f"invalid production cpuset: {error}") from error
    require(server.isdisjoint(load), "server and load CPU sets overlap")
    require(server | load == parent_cpus, "dual-leaf CPUs do not cover parent")
    require(selected_mems == parent_mems, "dual-leaf memory nodes differ from parent")
    return values


def production_execution_plan(base_port: int) -> list[dict[str, Any]]:
    require(
        isinstance(base_port, int)
        and not isinstance(base_port, bool)
        and 1024 <= base_port,
        "production base port differs",
    )
    plan = []
    for slot, ordinal in enumerate([-1, *range(PRODUCTION_PAIRS)]):
        ports = {
            arm: base_port + slot * len(grpc_performance.ARMS) + offset
            for offset, arm in enumerate(grpc_performance.ARMS)
        }
        plan.append(
            {
                "ordinal": ordinal,
                "fixture_seed": WARMUP_FIXTURE_SEED if ordinal == -1 else ordinal,
                "order": grpc_performance.arm_order(ordinal),
                "ports": ports,
            }
        )
    require(
        max(port for item in plan for port in item["ports"].values()) <= 65535,
        "production port range exceeds 65535",
    )
    require(
        len({port for item in plan for port in item["ports"].values()})
        == len(plan) * len(grpc_performance.ARMS),
        "production ports are not unique",
    )
    return plan


def _production_allocator(bundles: BundleSet) -> None:
    identities = {
        record["allocator_build_identity"]
        for snapshot in (bundles.daemon_snapshot, bundles.tool_snapshot)
        for record in snapshot["artifacts"].values()
    }
    require(
        identities == {allocator_correctness.MIMALLOC_IDENTITY},
        "production certification requires the locked musl mimalloc identity",
    )


def _config_evidence(config: allocator_cgroup.CgroupConfig) -> dict[str, Any]:
    return {
        "cpus": config.cpus,
        "mems": config.mems,
        "memory_max_bytes": config.memory_max_bytes,
        "memory_high_bytes": config.memory_high_bytes,
        "pids_max": config.pids_max,
        "swap_max_bytes": 0,
        "oom_group": 1,
    }


def _occupancy(leaf: allocator_cgroup.CgroupLeaf, phase: str) -> dict[str, list[int]]:
    require(phase in {"before", "after"}, "cgroup occupancy phase differs")
    return {
        f"{phase}_procs": list(
            allocator_cgroup.pid_list(
                allocator_cgroup.read_text(leaf.path / "cgroup.procs")
            )
        ),
        f"{phase}_threads": list(
            allocator_cgroup.pid_list(
                allocator_cgroup.read_text(leaf.path / "cgroup.threads")
            )
        ),
    }


class CgroupProductExecution:
    """Place the server and load product in separate fixed cgroup leaves."""

    def __init__(
        self,
        server: allocator_cgroup.CgroupLeaf,
        load: allocator_cgroup.CgroupLeaf,
    ) -> None:
        self.leaves = {"server": server, "load": load}
        self.roles: list[str] = []
        self.memberships: dict[str, str] = {}

    def command(self, role: str, binary: Path, arguments: list[str]) -> list[str]:
        require(
            role in self.leaves
            and role not in self.roles
            and self.roles == ([] if role == "server" else ["server"]),
            "production product launch order differs",
        )
        require(
            binary.is_absolute()
            and binary.is_file()
            and not binary.is_symlink()
            and all(
                isinstance(argument, str) and "\x00" not in argument
                for argument in arguments
            ),
            "production product command differs",
        )
        self.roles.append(role)
        leaf = self.leaves[role]
        return [
            sys.executable,
            str(CGROUP_LAUNCHER),
            "--mount-root",
            str(leaf.parent.mount_root),
            "--leaf",
            str(leaf.path),
            "--binary",
            str(binary),
            "--",
            *arguments,
        ]

    def started(self, role: str, process: subprocess.Popen[Any]) -> None:
        require(
            role in self.roles and role not in self.memberships,
            "production product role differs",
        )
        deadline = time.monotonic() + 10.0
        last_error: BaseException | None = None
        while time.monotonic() < deadline:
            require(
                process.poll() is None,
                f"production product exited before cgroup verification: {role}",
            )
            try:
                self.leaves[role].verify_pid(process.pid)
                self.memberships[role] = self.leaves[role].membership_path()
                return
            except allocator_cgroup.CgroupError as error:
                last_error = error
                time.sleep(0.005)
        raise RunnerError(
            f"production product did not enter {role} cgroup leaf: {last_error}"
        )

    def evidence(self, role: str) -> tuple[list[str], str]:
        require(
            self.roles == ["server", "load"]
            and set(self.memberships) == {"server", "load"}
            and role in self.leaves,
            "production product membership evidence is incomplete",
        )
        return [role], self.memberships[role]


def daemon_arguments(fixture: VerifiedFixture, arm: str, port: int) -> list[str]:
    require(arm in grpc_performance.ARMS, "daemon arm differs")
    require(
        isinstance(port, int) and not isinstance(port, bool) and 1024 <= port <= 65535,
        "daemon port differs",
    )
    return [
        "serve",
        "--data-dir",
        str(fixture.database(arm)),
        "--listen",
        f"127.0.0.1:{port}",
        "--tls-config-file",
        str(fixture.root / "shared" / "transport-tls.json"),
        "--api-keys-file",
        str(fixture.root / "shared" / "api-keys.txt"),
        "--security-anchor-control-file",
        str(fixture.security_control(arm)),
        "--index-maintenance-interval-ms",
        "0",
    ]


def _write_new(path: Path, payload: bytes, mode: int = 0o600) -> None:
    descriptor = os.open(
        path,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        mode,
    )
    try:
        os.fchmod(descriptor, mode)
        view = memoryview(payload)
        while view:
            written = os.write(descriptor, view)
            require(written > 0, "runner output write was short")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _open_log(path: Path) -> Any:
    descriptor = os.open(
        path,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        0o600,
    )
    os.fchmod(descriptor, 0o600)
    return os.fdopen(descriptor, "wb", buffering=0)


def _check_log_sizes(paths: tuple[Path, ...]) -> None:
    for path in paths:
        try:
            size = path.stat().st_size
        except OSError as error:
            raise RunnerError(f"cannot stat runner log: {error}") from error
        require(size <= MAXIMUM_LOG_BYTES, "runner log exceeds its size bound")


def _readiness_tls_context(fixture: VerifiedFixture) -> ssl.SSLContext:
    try:
        context = ssl.create_default_context(cafile=str(fixture.server_ca_file))
        context.load_cert_chain(
            certfile=str(fixture.client_certificate_file),
            keyfile=str(fixture.client_private_key_file),
        )
        return context
    except (OSError, ssl.SSLError, ValueError) as error:
        raise RunnerError(
            f"daemon security readiness TLS setup failed: {type(error).__name__}"
        ) from error


def _security_ready(
    fixture: VerifiedFixture,
    port: int,
    context: ssl.SSLContext,
) -> bool:
    connection = http.client.HTTPSConnection(
        fixture.server_name,
        port,
        timeout=READINESS_PROBE_TIMEOUT_SECONDS,
        context=context,
    )
    try:
        connection.request(
            "GET",
            "/health/security",
            headers={
                "Accept": "application/json",
                "Authorization": f"Bearer {fixture.bearer_token}",
                "Connection": "close",
                "X-Cognivium-Purpose": FIXTURE_PURPOSE,
                "X-Cognivium-Workspace": FIXTURE_WORKSPACE,
            },
        )
        response = connection.getresponse()
        raw = response.read(MAXIMUM_READINESS_BYTES + 1)
        require(
            len(raw) <= MAXIMUM_READINESS_BYTES,
            "daemon security readiness response exceeds its bound",
        )
        require(
            response.status in {200, 503},
            f"daemon security readiness HTTP status differs: {response.status}",
        )
        health = exact_fields(
            strict_json(raw, "daemon security readiness"),
            {"status"},
            "daemon security readiness",
        )
        expected = {"status": "ready" if response.status == 200 else "not_ready"}
        require(health == expected, "daemon security readiness response differs")
        return response.status == 200
    except (OSError, ssl.SSLError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def _wait_ready(
    process: subprocess.Popen[Any],
    port: int,
    log: Path,
    fixture: VerifiedFixture,
) -> None:
    context = _readiness_tls_context(fixture)
    deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        require(process.poll() is None, "daemon exited before readiness")
        _check_log_sizes((log,))
        if _security_ready(fixture, port, context):
            return
        time.sleep(0.02)
    raise RunnerError("daemon security readiness timed out")


def _wait_consumer(
    consumer: subprocess.Popen[Any],
    daemon: subprocess.Popen[Any],
    logs: tuple[Path, ...],
) -> int:
    deadline = time.monotonic() + CONSUMER_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        result = consumer.poll()
        if result is not None:
            return result
        require(daemon.poll() is None, "daemon exited while the consumer was active")
        _check_log_sizes(logs)
        time.sleep(0.02)
    raise RunnerError("performance consumer timed out")


def _stop_daemon(process: subprocess.Popen[Any]) -> bool:
    if process.poll() is not None:
        return False
    process.terminate()
    deadline = time.monotonic() + SHUTDOWN_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            return process.returncode == 0
        time.sleep(0.02)
    process.kill()
    process.wait(timeout=10)
    return False


def _assert_no_secrets(payloads: tuple[bytes, ...], secrets: tuple[bytes, ...]) -> None:
    for payload in payloads:
        for secret in secrets:
            require(
                not secret or secret not in payload,
                "runner output disclosed a fixture secret",
            )


def sample_from_consumer(
    raw: bytes,
    *,
    fixture: VerifiedFixture,
    arm: str,
    source_tree: str,
    daemon_claim: dict[str, str],
    consumer_claim: dict[str, str],
) -> dict[str, Any]:
    require(len(raw) <= MAXIMUM_OUTPUT_BYTES, "consumer output exceeds its size bound")
    output = exact_fields(
        strict_json(raw, "consumer output"),
        {"schema", "arm", "fixture_digest", "workloads"},
        "consumer output",
    )
    require(
        output["schema"] == CONSUMER_SCHEMA
        and output["arm"] == arm
        and output["fixture_digest"] == fixture.fixture_digest,
        "consumer output identity differs",
    )
    sample = {
        "schema": grpc_performance.SAMPLE_SCHEMA,
        "arm": arm,
        "ordinal": fixture.ordinal,
        "warmup": fixture.ordinal == -1,
        "source_tree": source_tree,
        "daemon_bundle": daemon_claim,
        "consumer_bundle": consumer_claim,
        "workloads": output["workloads"],
        "cgroups": None,
    }
    try:
        grpc_performance.sample_metrics(sample)
    except grpc_performance.GrpcPerformanceError as error:
        raise RunnerError(f"consumer sample verification failed: {error}") from error
    return sample


def run_arm(
    *,
    fixture: VerifiedFixture,
    arm: str,
    port: int,
    bundles: BundleSet,
    source_tree: str,
    scratch: Path,
    execution: ProductExecution,
) -> dict[str, Any]:
    require(arm in grpc_performance.ARMS, "runner arm differs")
    require(
        scratch.is_absolute() and scratch.is_dir() and not scratch.is_symlink(),
        "runner scratch differs",
    )
    require(not any(scratch.iterdir()), "runner scratch must be empty")
    scenario_path = scratch / "scenario.json"
    daemon_log = scratch / "daemon.log"
    consumer_stdout = scratch / "consumer.stdout"
    consumer_stderr = scratch / "consumer.stderr"
    scenario = {
        "arm": arm,
        "base_url": f"https://{fixture.server_name}:{port}",
        "bearer_token": fixture.bearer_token,
        "client_certificate_file": str(fixture.client_certificate_file),
        "client_private_key_file": str(fixture.client_private_key_file),
        "daemon_pid": 0,
        "fixture_digest": fixture.fixture_digest,
        "server_ca_file": str(fixture.server_ca_file),
        "server_name": fixture.server_name,
    }
    environment = dict(os.environ)
    environment.pop("COGNIVIUM_API_KEYS", None)
    environment.pop("COGNIVIUM_API_KEYS_FILE", None)
    daemon: subprocess.Popen[Any] | None = None
    consumer: subprocess.Popen[Any] | None = None
    graceful = False
    try:
        with _open_log(daemon_log) as daemon_stream:
            daemon = subprocess.Popen(
                execution.command(
                    "server", bundles.daemon, daemon_arguments(fixture, arm, port)
                ),
                stdin=subprocess.DEVNULL,
                stdout=daemon_stream,
                stderr=subprocess.STDOUT,
                env=environment,
                close_fds=True,
            )
        execution.started("server", daemon)
        scenario["daemon_pid"] = daemon.pid
        _write_new(scenario_path, grpc_performance.canonical_json(scenario))
        _wait_ready(daemon, port, daemon_log, fixture)
        with _open_log(consumer_stdout) as stdout, _open_log(consumer_stderr) as stderr:
            consumer = subprocess.Popen(
                execution.command("load", bundles.live, [str(scenario_path)]),
                stdin=subprocess.DEVNULL,
                stdout=stdout,
                stderr=stderr,
                env=environment,
                close_fds=True,
            )
        execution.started("load", consumer)
        returncode = _wait_consumer(
            consumer,
            daemon,
            (daemon_log, consumer_stdout, consumer_stderr),
        )
        require(returncode == 0, "performance consumer exited unsuccessfully")
        graceful = _stop_daemon(daemon)
        stdout_raw = read_regular(
            consumer_stdout, MAXIMUM_OUTPUT_BYTES, "consumer stdout", mode=0o600
        )
        stderr_raw = read_regular(
            consumer_stderr, MAXIMUM_LOG_BYTES, "consumer stderr", mode=0o600
        )
        daemon_raw = read_regular(
            daemon_log, MAXIMUM_LOG_BYTES, "daemon log", mode=0o600
        )
        require(not stderr_raw, "performance consumer wrote stderr")
        require(graceful, "daemon did not stop gracefully")
        _assert_no_secrets((stdout_raw, stderr_raw, daemon_raw), fixture.secret_values)
        return sample_from_consumer(
            stdout_raw,
            fixture=fixture,
            arm=arm,
            source_tree=source_tree,
            daemon_claim=bundles.daemon_claim,
            consumer_claim=bundles.consumer_claim,
        )
    finally:
        if consumer is not None and consumer.poll() is None:
            consumer.kill()
            consumer.wait(timeout=10)
        if daemon is not None and daemon.poll() is None:
            _stop_daemon(daemon)


def _leaf_evidence(
    *,
    leaf: allocator_cgroup.CgroupLeaf,
    role: str,
    before: allocator_cgroup.CgroupSnapshot,
    after: allocator_cgroup.CgroupSnapshot,
    before_occupancy: dict[str, list[int]],
    after_occupancy: dict[str, list[int]],
    driver_before: str,
    driver_after: str,
    execution: CgroupProductExecution,
) -> dict[str, Any]:
    launch_roles, membership = execution.evidence(role)
    return {
        "config": _config_evidence(leaf.config),
        "before": before.evidence(),
        "after": after.evidence(),
        "delta": allocator_cgroup.snapshot_delta(before, after).evidence(),
        "occupancy": {**before_occupancy, **after_occupancy},
        "memberships": {
            "driver_before": driver_before,
            "driver_after": driver_after,
            "leaf": leaf.membership_path(),
            role: membership,
        },
        "launch_roles": launch_roles,
    }


def run_cgroup_arm(
    *,
    fixture: VerifiedFixture,
    arm: str,
    port: int,
    bundles: BundleSet,
    source_tree: str,
    scratch: Path,
    server_leaf: allocator_cgroup.CgroupLeaf,
    load_leaf: allocator_cgroup.CgroupLeaf,
    sample_ordinal: int,
) -> dict[str, Any]:
    require(sample_ordinal >= -1, "production sample ordinal differs")
    driver_before = allocator_cgroup.process_membership(os.getpid())
    leaves = {"server": server_leaf, "load": load_leaf}
    before = {role: leaf.snapshot() for role, leaf in leaves.items()}
    before_occupancy = {
        role: _occupancy(leaf, "before") for role, leaf in leaves.items()
    }
    execution = CgroupProductExecution(server_leaf, load_leaf)
    sample = run_arm(
        fixture=fixture,
        arm=arm,
        port=port,
        bundles=bundles,
        source_tree=source_tree,
        scratch=scratch,
        execution=execution,
    )
    sample["ordinal"] = sample_ordinal
    sample["warmup"] = sample_ordinal == -1
    driver_after = allocator_cgroup.process_membership(os.getpid())
    after_occupancy = {role: _occupancy(leaf, "after") for role, leaf in leaves.items()}
    after = {role: leaf.snapshot() for role, leaf in leaves.items()}
    sample["cgroups"] = {
        role: _leaf_evidence(
            leaf=leaf,
            role=role,
            before=before[role],
            after=after[role],
            before_occupancy=before_occupancy[role],
            after_occupancy=after_occupancy[role],
            driver_before=driver_before,
            driver_after=driver_after,
            execution=execution,
        )
        for role, leaf in leaves.items()
    }
    try:
        grpc_performance.sample_metrics(sample)
        grpc_performance.validate_cgroups(sample["cgroups"])
    except grpc_performance.GrpcPerformanceError as error:
        raise RunnerError(f"production cgroup sample rejected: {error}") from error
    return sample


def _wait_fixture(process: subprocess.Popen[Any], logs: tuple[Path, ...]) -> int:
    deadline = time.monotonic() + FIXTURE_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        result = process.poll()
        if result is not None:
            return result
        _check_log_sizes(logs)
        time.sleep(0.05)
    process.kill()
    process.wait(timeout=10)
    raise RunnerError("performance fixture generation timed out")


def _verify_fixture_receipt(raw: bytes, fixture: VerifiedFixture) -> dict[str, Any]:
    receipt = exact_fields(
        strict_json(raw, "fixture receipt"),
        {"schema", "ordinal", "fixture_digest", "manifest_sha256", "resources"},
        "fixture receipt",
    )
    require(
        receipt
        == {
            "schema": "cognivium.grpc-performance-fixture-receipt.v1",
            "ordinal": fixture.ordinal,
            "fixture_digest": fixture.fixture_digest,
            "manifest_sha256": fixture.manifest_sha256,
            "resources": SHAPE["resources"],
        },
        "fixture receipt differs from verified fixture",
    )
    return receipt


def generate_fixture(
    *,
    root: Path,
    seed: int,
    bundles: BundleSet,
    daemon_root: str,
    tool_root: str,
    source_tree: str,
) -> VerifiedFixture:
    require(
        root.is_absolute()
        and root.is_dir()
        and not root.is_symlink()
        and stat.S_IMODE(root.stat().st_mode) == 0o700
        and not any(root.iterdir()),
        "production fixture root differs",
    )
    require(0 <= seed <= WARMUP_FIXTURE_SEED, "production fixture seed differs")
    stdout_path = root.parent / "fixture.stdout"
    stderr_path = root.parent / "fixture.stderr"
    environment = dict(os.environ)
    environment.pop("COGNIVIUM_API_KEYS", None)
    environment.pop("COGNIVIUM_API_KEYS_FILE", None)
    with _open_log(stdout_path) as stdout, _open_log(stderr_path) as stderr:
        process = subprocess.Popen(
            [str(bundles.fixture), str(root), str(seed)],
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=stderr,
            env=environment,
            close_fds=True,
        )
    returncode = _wait_fixture(process, (stdout_path, stderr_path))
    require(returncode == 0, "performance fixture exited unsuccessfully")
    stdout_raw = read_regular(
        stdout_path, MAXIMUM_PRIVATE_BYTES, "fixture stdout", mode=0o600
    )
    stderr_raw = read_regular(
        stderr_path, MAXIMUM_LOG_BYTES, "fixture stderr", mode=0o600
    )
    require(not stderr_raw, "performance fixture wrote stderr")
    fixture = verify_fixture(str(root), expected_ordinal=seed)
    _verify_fixture_receipt(stdout_raw, fixture)
    _assert_no_secrets((stdout_raw, stderr_raw), fixture.secret_values)
    verify_bundles(daemon_root, tool_root, source_tree)
    return fixture


def _pressure_capture() -> dict[str, str]:
    result = {
        resource: cgroup_common.read_bounded(Path(f"/proc/pressure/{resource}"))
        for resource in ("cpu", "io", "memory")
    }
    try:
        for value in result.values():
            allocator_cgroup.pressure(value)
    except allocator_cgroup.CgroupError as error:
        raise RunnerError(f"host pressure capture differs: {error}") from error
    return result


def pressure_admissible(value: dict[str, str]) -> bool:
    require(set(value) == {"cpu", "io", "memory"}, "pressure capture fields differ")
    selected = (("cpu", "some"), ("io", "full"), ("memory", "full"))
    try:
        return all(
            float(allocator_cgroup.pressure(value[resource])[kind][window]) <= PSI_LIMIT
            for resource, kind in selected
            for window in ("avg10", "avg60")
        )
    except (allocator_cgroup.CgroupError, KeyError, TypeError, ValueError) as error:
        raise RunnerError(f"pressure capture is invalid: {error}") from error


def _pair_component(ordinal: int, role: str) -> str:
    require(role in {"server", "load"}, "cgroup leaf role differs")
    prefix = "warmup" if ordinal == -1 else f"p{ordinal:02}"
    return f"{prefix}-{role}"


def _write_production_sample(
    staging: Path, ordinal: int, arm: str, sample: dict[str, Any]
) -> None:
    relative = (
        Path("warmup") / f"{arm}.json"
        if ordinal == -1
        else Path("samples") / f"{ordinal:02}" / f"{arm}.json"
    )
    grpc_performance.write_sample(staging / relative, sample)


def production_certification(
    *,
    daemon_root: str,
    tool_root: str,
    source_tree: str,
    output: str,
    scratch_parent: str,
    cgroup_mount: str,
    delegated_parent: str,
    server_cpus: str,
    load_cpus: str,
    mems: str,
    base_port: int,
) -> dict[str, Any]:
    output_path = canonical_new_file(output, "production evidence output")
    scratch_parent_path = canonical_directory(
        scratch_parent, "production scratch parent"
    )
    mount_root = cgroup_common.canonical_directory(cgroup_mount, "cgroup mount")
    cgroup_common.canonical_directory(delegated_parent, "delegated cgroup parent")
    require(
        not cgroup_common.is_within(output_path, mount_root)
        and not cgroup_common.is_within(scratch_parent_path, mount_root),
        "production persistent paths cannot be inside cgroupfs",
    )
    plan = production_execution_plan(base_port)
    mountinfo_path = Path("/proc/self/mountinfo")
    for path in (output_path.parent, scratch_parent_path):
        filesystem = cgroup_common.filesystem_type(path, mountinfo_path)
        require(
            filesystem not in cgroup_common.NON_PERSISTENT_FILESYSTEMS,
            "production evidence and scratch require persistent storage",
        )
    try:
        allocator_correctness.clean_tree(source_tree)
    except allocator_correctness.CorrectnessError as error:
        raise RunnerError(f"production source tree is not frozen: {error}") from error
    bundles = verify_bundles(daemon_root, tool_root, source_tree)
    _production_allocator(bundles)
    for candidate_root in (
        Path(bundles.daemon_snapshot["root"]),
        Path(bundles.tool_snapshot["root"]),
    ):
        require(
            not cgroup_common.is_within(output_path, candidate_root)
            and not cgroup_common.is_within(scratch_parent_path, candidate_root),
            "production persistent paths cannot be inside sealed bundles",
        )
    try:
        parent = allocator_cgroup.DelegatedParent.open(
            str(mount_root), delegated_parent
        )
    except allocator_cgroup.CgroupError as error:
        raise RunnerError(f"production cgroup authority is invalid: {error}") from error
    configs = production_cgroup_configs(parent, server_cpus, load_cpus, mems)
    combined_cpus = allocator_cgroup.format_cpu_list(
        tuple(sorted(set(parent.cpus_effective)))
    )
    try:
        authority = cgroup_common.capture_environment(parent, combined_cpus)
        eligible = allocator_pressure.environment_preconditions(authority)
        cgroup_common.verify_parent(parent, [])
    except (
        cgroup_common.RunnerError,
        allocator_cgroup.CgroupError,
        allocator_pressure.PressureError,
    ) as error:
        raise RunnerError(
            f"production environment preflight failed: {error}"
        ) from error
    require(
        eligible and authority["architecture"] == "x86_64",
        "production environment is not eligible native x86-64",
    )
    pressure_start = _pressure_capture()
    require(pressure_admissible(pressure_start), "production pressure preflight failed")
    environment: dict[str, Any] = {
        "cgroup_authority": authority,
        "load_average_start": list(os.getloadavg()),
        "pressure_start": pressure_start,
        "pair_admission": [],
    }
    staging: Path | None = None
    scratch: Path | None = None
    nonce: str | None = None
    passed = False
    try:
        staging = grpc_performance.new_staging(output_path)
        scratch = Path(
            tempfile.mkdtemp(
                prefix=".grpc-performance-production.", dir=scratch_parent_path
            )
        ).resolve(strict=True)
        os.chmod(scratch, 0o700)
        nonce = secrets.token_hex(8)
        require(
            allocator_cgroup.NONCE.fullmatch(nonce) is not None,
            "production cgroup nonce differs",
        )
        for item in plan:
            ordinal = item["ordinal"]
            cgroup_common.verify_parent(parent, [])
            cgroup_common.stable_environment(parent, combined_cpus, authority)
            verify_bundles(daemon_root, tool_root, source_tree)
            require(
                shutil.disk_usage(scratch).free >= MINIMUM_SCRATCH_BYTES,
                "production scratch capacity guard rejected pair",
            )
            before_pressure = _pressure_capture() if ordinal >= 0 else None
            pair_name = "warmup" if ordinal == -1 else f"pair-{ordinal:02}"
            pair_root = scratch / pair_name
            pair_root.mkdir(mode=0o700)
            fixture_root = pair_root / "fixture"
            fixture_root.mkdir(mode=0o700)
            fixture = generate_fixture(
                root=fixture_root,
                seed=item["fixture_seed"],
                bundles=bundles,
                daemon_root=daemon_root,
                tool_root=tool_root,
                source_tree=source_tree,
            )
            for arm in item["order"]:
                cgroup_common.stable_environment(parent, combined_cpus, authority)
                verify_bundles(daemon_root, tool_root, source_tree)
                server_leaf = parent.create_leaf(
                    nonce, arm, _pair_component(ordinal, "server"), configs["server"]
                )
                load_leaf = parent.create_leaf(
                    nonce, arm, _pair_component(ordinal, "load"), configs["load"]
                )
                cgroup_common.verify_parent(parent, [server_leaf, load_leaf])
                arm_scratch = pair_root / f"{arm}-run"
                arm_scratch.mkdir(mode=0o700)
                sample = run_cgroup_arm(
                    fixture=fixture,
                    arm=arm,
                    port=item["ports"][arm],
                    bundles=bundles,
                    source_tree=source_tree,
                    scratch=arm_scratch,
                    server_leaf=server_leaf,
                    load_leaf=load_leaf,
                    sample_ordinal=ordinal,
                )
                _write_production_sample(staging, ordinal, arm, sample)
                verify_bundles(daemon_root, tool_root, source_tree)
                cgroup_common.stable_environment(parent, combined_cpus, authority)
                cgroup_common.verify_parent(parent, [server_leaf, load_leaf])
                server_leaf.remove_empty()
                load_leaf.remove_empty()
                cgroup_common.verify_parent(parent, [])
            if ordinal >= 0:
                after_pressure = _pressure_capture()
                require(before_pressure is not None, "pair pressure start is absent")
                environment["pair_admission"].append(
                    {
                        "ordinal": ordinal,
                        "before": before_pressure,
                        "after": after_pressure,
                        "admissible": pressure_admissible(before_pressure)
                        and pressure_admissible(after_pressure),
                    }
                )
            cgroup_common.remove_owned_tree(
                pair_root, scratch, pair_name, exact_name=True
            )
        cgroup_common.verify_parent(parent, [])
        cgroup_common.stable_environment(parent, combined_cpus, authority)
        verify_bundles(daemon_root, tool_root, source_tree)
        environment["load_average_end"] = list(os.getloadavg())
        environment["pressure_end"] = _pressure_capture()
        manifest = grpc_performance.finalize(
            daemon_root=daemon_root,
            consumer_root=tool_root,
            source_tree=source_tree,
            mode="production-certification",
            staging=str(staging),
            output=str(output_path),
            pairs=PRODUCTION_PAIRS,
            environment=environment,
        )
        verified = grpc_performance.verify(str(output_path), live_bundles=True)
        require(
            verified["source_tree"] == source_tree
            and verified["pairs"] == PRODUCTION_PAIRS,
            "published production evidence verification differs",
        )
        require(
            verified["certification_eligible"] is True
            and verified["certification_pass"] is True,
            "published production evidence did not pass certification",
        )
        cgroup_common.remove_owned_tree(
            scratch, scratch_parent_path, ".grpc-performance-production."
        )
        passed = True
        return manifest
    except BaseException:
        if staging is not None and staging.exists():
            print(f"gRPC performance staging preserved: {staging}", file=sys.stderr)
        elif output_path.exists():
            print(
                f"gRPC performance published evidence preserved: {output_path}",
                file=sys.stderr,
            )
        if scratch is not None and scratch.exists():
            print(f"gRPC performance scratch preserved: {scratch}", file=sys.stderr)
        if nonce is not None:
            leaves = sorted(
                str(Path(entry.path))
                for entry in os.scandir(parent.path)
                if entry.is_dir(follow_symlinks=False)
                and entry.name.startswith(f"cognivium-{nonce}-")
            )
            if leaves:
                print(
                    "gRPC performance leaves preserved: " + ",".join(leaves),
                    file=sys.stderr,
                )
        raise
    finally:
        if passed:
            require(
                staging is not None and not staging.exists(),
                "published production staging unexpectedly remains",
            )


def local_smoke(
    *,
    fixture_root: str,
    daemon_root: str,
    tool_root: str,
    source_tree: str,
    scratch_parent: str,
    output: str,
    arm: str,
    port: int,
    expected_ordinal: int,
) -> dict[str, Any]:
    require(arm in grpc_performance.ARMS, "local smoke arm differs")
    output_path = canonical_new_file(output, "local smoke output")
    scratch_parent_path = canonical_directory(
        scratch_parent, "local smoke scratch parent"
    )
    fixture = verify_fixture(fixture_root, expected_ordinal=expected_ordinal)
    bundles = verify_bundles(daemon_root, tool_root, source_tree)
    scratch = Path(
        tempfile.mkdtemp(prefix=".grpc-performance-smoke.", dir=scratch_parent_path)
    ).resolve(strict=True)
    os.chmod(scratch, 0o700)
    try:
        sample = run_arm(
            fixture=fixture,
            arm=arm,
            port=port,
            bundles=bundles,
            source_tree=source_tree,
            scratch=scratch,
            execution=DirectExecution(),
        )
        verify_bundles(daemon_root, tool_root, source_tree)
        grpc_performance.write_sample(output_path, sample)
        verified = grpc_performance.read_sample(output_path)
        require(verified == sample, "local smoke output verification differs")
        shutil.rmtree(scratch)
        return {
            "schema": "cognivium.grpc-performance-smoke-receipt.v1",
            "arm": arm,
            "ordinal": expected_ordinal,
            "fixture_digest": fixture.fixture_digest,
            "fixture_manifest_sha256": fixture.manifest_sha256,
            "sample_sha256": grpc_performance.sha256(output_path),
        }
    except BaseException:
        print(f"gRPC performance smoke scratch preserved: {scratch}", file=sys.stderr)
        raise


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    commands = root.add_subparsers(dest="command", required=True)
    fixture = commands.add_parser("verify-fixture")
    fixture.add_argument("--root", required=True)
    fixture.add_argument("--expected-ordinal", type=int)
    smoke = commands.add_parser("local-smoke")
    smoke.add_argument("--fixture-root", required=True)
    smoke.add_argument("--daemon-root", required=True)
    smoke.add_argument("--tool-root", required=True)
    smoke.add_argument("--source-tree", required=True)
    smoke.add_argument("--scratch-parent", required=True)
    smoke.add_argument("--output", required=True)
    smoke.add_argument("--arm", choices=grpc_performance.ARMS, required=True)
    smoke.add_argument("--port", type=int, required=True)
    smoke.add_argument("--expected-ordinal", type=int, required=True)
    production = commands.add_parser("production-certification")
    production.add_argument("--daemon-root", required=True)
    production.add_argument("--tool-root", required=True)
    production.add_argument("--source-tree", required=True)
    production.add_argument("--output", required=True)
    production.add_argument("--scratch-parent", required=True)
    production.add_argument("--cgroup-mount", required=True)
    production.add_argument("--delegated-parent", required=True)
    production.add_argument("--server-cpus", required=True)
    production.add_argument("--load-cpus", required=True)
    production.add_argument("--mems", required=True)
    production.add_argument("--base-port", type=int, default=19400)
    return root


def main() -> None:
    arguments = parser().parse_args()
    try:
        if arguments.command == "verify-fixture":
            fixture = verify_fixture(
                arguments.root, expected_ordinal=arguments.expected_ordinal
            )
            result = {
                "schema": "cognivium.grpc-performance-fixture-verification.v1",
                "ordinal": fixture.ordinal,
                "fixture_digest": fixture.fixture_digest,
                "manifest_sha256": fixture.manifest_sha256,
            }
        elif arguments.command == "local-smoke":
            result = local_smoke(
                fixture_root=arguments.fixture_root,
                daemon_root=arguments.daemon_root,
                tool_root=arguments.tool_root,
                source_tree=arguments.source_tree,
                scratch_parent=arguments.scratch_parent,
                output=arguments.output,
                arm=arguments.arm,
                port=arguments.port,
                expected_ordinal=arguments.expected_ordinal,
            )
        else:
            result = production_certification(
                daemon_root=arguments.daemon_root,
                tool_root=arguments.tool_root,
                source_tree=arguments.source_tree,
                output=arguments.output,
                scratch_parent=arguments.scratch_parent,
                cgroup_mount=arguments.cgroup_mount,
                delegated_parent=arguments.delegated_parent,
                server_cpus=arguments.server_cpus,
                load_cpus=arguments.load_cpus,
                mems=arguments.mems,
                base_port=arguments.base_port,
            )
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    except (
        RunnerError,
        allocator_cgroup.CgroupError,
        allocator_correctness.CorrectnessError,
        allocator_pressure.PressureError,
        cgroup_common.RunnerError,
        grpc_performance.GrpcPerformanceError,
        OSError,
        subprocess.SubprocessError,
    ) as error:
        print(f"gRPC performance runner rejected input: {error}", file=sys.stderr)
        raise SystemExit(2) from error


if __name__ == "__main__":
    main()
