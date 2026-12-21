#!/usr/bin/env python3
"""Run and verify paired sealed musl allocator correctness evidence."""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import selectors
import signal
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import sealed_artifacts as sealed

EVIDENCE_SCHEMA = "cognivium.musl-allocator-correctness-evidence.v1"
STATUS_SCHEMA = "cognivium.musl-allocator-correctness-stage.v1"
ORACLE_SCHEMA = "cognivium.allocator-crash-recovery-oracle.v1"
SYSTEM_IDENTITY = (
    "cognivium-process-allocator-v1 family=system wrapper=none "
    "source=rust-std tls=system target-env=musl"
)
MIMALLOC_IDENTITY = (
    "cognivium-process-allocator-v1 family=mimalloc wrapper=0.1.52 "
    "source=3.3.2 tls=local-dynamic target-env=musl"
)
TREE = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"[0-9a-f]{64}")
UTC = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{6}Z")
ARMS = ("system", "mimalloc")
STAGES = (
    "daemon-e2e",
    "portable-backup",
    "crash-recovery",
    "mcp-e2e",
    "client-sdk-e2e",
)
PASS_LINES = {
    "daemon-e2e": "E2E PASS:",
    "portable-backup": "PORTABLE BACKUP PASS:",
    "crash-recovery": "PRODUCT CRASH RECOVERY E2E PASS:",
    "mcp-e2e": "MCP SERVER E2E PASS:",
    "client-sdk-e2e": "CLIENT SDK E2E PASS:",
}
RECEIPT_NAMES = {
    "daemon-e2e": ("cogniviumd",),
    "portable-backup": ("cogniviumd",),
    "crash-recovery": ("cogniviumd",),
    "mcp-e2e": ("cogniviumd", "cognivium-mcp"),
    "client-sdk-e2e": ("cogniviumd",),
}
MAX_LOG_BYTES = 64 * 1024 * 1024
STAGE_TIMEOUT_SECONDS = 2 * 60 * 60
READ_BLOCK = 64 * 1024


class CorrectnessError(RuntimeError):
    """The paired allocator correctness contract was not satisfied."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise CorrectnessError(message)


def canonical(path: str, *, exists: bool) -> Path:
    candidate = Path(path)
    require(candidate.is_absolute(), "paths must be absolute")
    require(
        not any(character in path for character in "\n\r\t"),
        "paths must be single-line",
    )
    try:
        resolved = candidate.resolve(strict=exists)
    except OSError as error:
        raise CorrectnessError(f"cannot resolve path: {path}: {error}") from error
    require(resolved == candidate, f"path must already be canonical: {path}")
    return candidate


def regular(path: Path, *, executable: bool = False) -> os.stat_result:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise CorrectnessError(f"cannot stat file: {path}: {error}") from error
    require(
        not stat.S_ISLNK(metadata.st_mode) and stat.S_ISREG(metadata.st_mode),
        f"not a regular file: {path}",
    )
    if executable:
        require(metadata.st_mode & 0o111 != 0, f"file is not executable: {path}")
    return metadata


def directory(path: Path) -> os.stat_result:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise CorrectnessError(f"cannot stat directory: {path}: {error}") from error
    require(
        not stat.S_ISLNK(metadata.st_mode) and stat.S_ISDIR(metadata.st_mode),
        f"not a directory: {path}",
    )
    return metadata


def digest_file(path: Path) -> tuple[int, str]:
    regular(path)
    digest = hashlib.sha256()
    total = 0
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        while True:
            block = os.read(descriptor, READ_BLOCK)
            if not block:
                break
            digest.update(block)
            total += len(block)
    finally:
        os.close(descriptor)
    return total, digest.hexdigest()


def load_json(path: Path, *, maximum: int = 8 * 1024 * 1024) -> Any:
    metadata = regular(path)
    require(metadata.st_size <= maximum, f"JSON file exceeds size limit: {path}")
    try:
        return json.loads(path.read_text(encoding="utf-8", errors="strict"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise CorrectnessError(f"invalid JSON file: {path}: {error}") from error


def canonical_json(value: Any) -> bytes:
    return (
        json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        + "\n"
    ).encode()


def write_new(path: Path, payload: bytes, mode: int = 0o600) -> None:
    descriptor = os.open(
        path,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0),
        mode,
    )
    try:
        view = memoryview(payload)
        while view:
            written = os.write(descriptor, view)
            require(written > 0, f"short write: {path}")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def expected_identity(arm: str) -> str:
    require(arm in ARMS, f"unknown allocator arm: {arm}")
    return SYSTEM_IDENTITY if arm == "system" else MIMALLOC_IDENTITY


def candidate(root: str, source_tree: str, arm: str) -> dict[str, Any]:
    require(TREE.fullmatch(source_tree) is not None, "expected source tree is invalid")
    root_path = canonical(root, exists=True)
    directory(root_path)
    try:
        bundle = sealed.verify(str(root_path), source_tree)
    except sealed.ContractError as error:
        raise CorrectnessError(str(error)) from error
    require(bundle["schema"] == sealed.SCHEMA_V2, f"{arm} bundle is not sealed v2")
    records = bundle["artifacts"]
    require(
        [record["name"] for record in records] == ["cognivium-mcp", "cogniviumd"],
        f"{arm} bundle product set differs",
    )
    identity = expected_identity(arm)
    require(
        {record["allocator_build_identity"] for record in records} == {identity},
        f"{arm} allocator identity differs",
    )
    artifacts: dict[str, Any] = {}
    inodes: set[tuple[int, int]] = set()
    for record in records:
        artifact = root_path / record["path"]
        metadata = regular(artifact, executable=True)
        inode = (metadata.st_dev, metadata.st_ino)
        require(inode not in inodes, f"{arm} bundle members alias")
        inodes.add(inode)
        artifacts[record["name"]] = {
            "path": str(artifact),
            "size": record["size"],
            "sha256": record["sha256"],
            "allocator_build_identity": record["allocator_build_identity"],
            "device": metadata.st_dev,
            "inode": metadata.st_ino,
        }
    manifest_size, manifest_digest = digest_file(root_path / sealed.MANIFEST)
    return {
        "root": str(root_path),
        "schema": bundle["schema"],
        "source_tree": source_tree,
        "allocator_build_identity": identity,
        "manifest_size": manifest_size,
        "manifest_sha256": manifest_digest,
        "artifacts": artifacts,
    }


def candidates(
    system_root: str, mimalloc_root: str, source_tree: str
) -> dict[str, Any]:
    system_path = canonical(system_root, exists=True)
    mimalloc_path = canonical(mimalloc_root, exists=True)
    require(system_path != mimalloc_path, "allocator bundle roots must differ")
    result = {
        "system": candidate(str(system_path), source_tree, "system"),
        "mimalloc": candidate(str(mimalloc_path), source_tree, "mimalloc"),
    }
    identities: set[tuple[int, int]] = set()
    for arm in ARMS:
        for artifact in result[arm]["artifacts"].values():
            inode = (artifact["device"], artifact["inode"])
            require(
                inode not in identities, "allocator bundle members alias across arms"
            )
            identities.add(inode)
    for name in ("cogniviumd", "cognivium-mcp"):
        require(
            result["system"]["artifacts"][name]["sha256"]
            != result["mimalloc"]["artifacts"][name]["sha256"],
            f"allocator arms unexpectedly share {name} bytes",
        )
    return result


def clean_tree(source_tree: str) -> None:
    try:
        actual = subprocess.run(
            ["git", "rev-parse", "HEAD^{tree}"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=normal"],
            check=True,
            capture_output=True,
            text=True,
        ).stdout
    except (OSError, subprocess.CalledProcessError) as error:
        raise CorrectnessError(f"cannot inspect frozen worktree: {error}") from error
    require(actual == source_tree, "current Git tree differs from sealed source tree")
    require(dirty == "", "allocator correctness requires a clean frozen worktree")


def artifact_environment(record: dict[str, Any]) -> dict[str, str]:
    daemon = record["artifacts"]["cogniviumd"]
    mcp = record["artifacts"]["cognivium-mcp"]
    return {
        "COGNIVIUMD_BIN": daemon["path"],
        "COGNIVIUMD_BIN_SHA256": daemon["sha256"],
        "COGNIVIUM_MCP_BIN": mcp["path"],
        "COGNIVIUM_MCP_BIN_SHA256": mcp["sha256"],
    }


def stage_command(
    stage: str,
    *,
    backup: Path,
) -> list[str]:
    require(stage in STAGES, f"unknown correctness stage: {stage}")
    if stage == "daemon-e2e":
        return ["./scripts/test-e2e.sh"]
    if stage == "portable-backup":
        return ["./scripts/test-portable-backup.sh", str(backup)]
    if stage == "crash-recovery":
        return ["./scripts/test-product-crash-recovery-e2e.sh"]
    if stage == "mcp-e2e":
        return ["./scripts/test-mcp-server-e2e.sh"]
    return ["./scripts/test-client-sdk-e2e.sh"]


def signal_group(process: subprocess.Popen[bytes], number: signal.Signals) -> None:
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, number)
    except ProcessLookupError:
        pass


def run_bounded(
    command: list[str],
    environment: dict[str, str],
    stdout_path: Path,
    stderr_path: Path,
) -> dict[str, Any]:
    started_at = utc_now()
    started_ns = time.monotonic_ns()
    timed_out = False
    output_limited = False
    process = subprocess.Popen(
        command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=environment,
        start_new_session=True,
    )
    require(
        process.stdout is not None and process.stderr is not None,
        "stage pipes unavailable",
    )
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ, "stdout")
    selector.register(process.stderr, selectors.EVENT_READ, "stderr")
    totals = {"stdout": 0, "stderr": 0}
    termination_deadline: float | None = None
    killed = False
    with stdout_path.open("xb") as stdout, stderr_path.open("xb") as stderr:
        streams = {"stdout": stdout, "stderr": stderr}
        while selector.get_map():
            elapsed = (time.monotonic_ns() - started_ns) / 1_000_000_000
            if elapsed > STAGE_TIMEOUT_SECONDS and not timed_out:
                timed_out = True
                signal_group(process, signal.SIGTERM)
                termination_deadline = time.monotonic() + 10.0
            if (
                termination_deadline is not None
                and time.monotonic() > termination_deadline
                and not killed
            ):
                signal_group(process, signal.SIGKILL)
                killed = True
            for key, _ in selector.select(timeout=0.1):
                block = os.read(key.fileobj.fileno(), READ_BLOCK)
                if not block:
                    selector.unregister(key.fileobj)
                    key.fileobj.close()
                    continue
                name = key.data
                remaining = max(0, MAX_LOG_BYTES - totals[name])
                streams[name].write(block[:remaining])
                totals[name] += min(remaining, len(block))
                if len(block) > remaining and not output_limited:
                    output_limited = True
                    signal_group(process, signal.SIGTERM)
                    termination_deadline = time.monotonic() + 10.0
        exit_code = process.wait()
        stdout.flush()
        stderr.flush()
        os.fsync(stdout.fileno())
        os.fsync(stderr.fileno())
    ended_ns = time.monotonic_ns()
    return {
        "started_at": started_at,
        "ended_at": utc_now(),
        "duration_ns": ended_ns - started_ns,
        "exit_code": exit_code,
        "timed_out": timed_out,
        "output_limited": output_limited,
    }


def last_nonempty_line(path: Path) -> str:
    metadata = regular(path)
    require(metadata.st_size <= MAX_LOG_BYTES, f"stage log exceeds size limit: {path}")
    try:
        lines = path.read_text(encoding="utf-8", errors="strict").splitlines()
    except (OSError, UnicodeError) as error:
        raise CorrectnessError(f"cannot read stage log: {path}: {error}") from error
    nonempty = [line for line in lines if line]
    require(nonempty, f"stage log is empty: {path}")
    return nonempty[-1]


def receipt_records(
    stderr_path: Path,
    *,
    stage: str,
    candidate_record: dict[str, Any],
) -> list[dict[str, str]]:
    metadata = regular(stderr_path)
    require(metadata.st_size <= MAX_LOG_BYTES, "stage stderr exceeds size limit")
    try:
        lines = stderr_path.read_text(encoding="utf-8", errors="strict").splitlines()
    except (OSError, UnicodeError) as error:
        raise CorrectnessError(f"cannot read stage stderr: {error}") from error
    found: list[tuple[str, str, str, str]] = []
    for line in lines:
        if not line.startswith("SEALED ARTIFACT CONSUMED:"):
            continue
        match = sealed.RECEIPT_V2_PATTERN.fullmatch(line)
        require(match is not None, f"malformed sealed v2 receipt: {stderr_path}")
        name, digest, identity, path = match.groups()
        found.append((name, digest, identity, path))
    expected = RECEIPT_NAMES[stage]
    require(len(found) == len(expected), f"{stage} receipt count differs")
    require(
        sorted(record[0] for record in found) == sorted(expected),
        f"{stage} receipt product set differs",
    )
    accepted: list[dict[str, str]] = []
    for name in expected:
        matches = [record for record in found if record[0] == name]
        require(len(matches) == 1, f"{stage}:{name} receipt is not unique")
        _, digest, identity, path = matches[0]
        artifact = candidate_record["artifacts"][name]
        require(digest == artifact["sha256"], f"{stage}:{name} receipt digest differs")
        require(
            identity == artifact["allocator_build_identity"],
            f"{stage}:{name} receipt allocator differs",
        )
        require(path == artifact["path"], f"{stage}:{name} receipt path differs")
        accepted.append(
            {
                "stage": stage,
                "name": name,
                "sha256": digest,
                "allocator_build_identity": identity,
                "path": path,
            }
        )
    return sorted(accepted, key=lambda value: value["name"])


def expected_oracle() -> dict[str, Any]:
    return {
        "schema": ORACLE_SCHEMA,
        "scenario": "acknowledged-resource-update-sigkill-v1",
        "crash_signal": "SIGKILL",
        "acknowledged_writes": 16,
        "post_crash_verify": {"valid": True, "commit_seq": 16},
        "recovered_resource": {
            "id": "allocator-crash-resource",
            "version": 16,
            "iri": "urn:allocator-crash:16",
        },
        "idempotent_replay": {"version": 16, "commit_seq": 16, "replayed": True},
        "successor": {"version": 17, "commit_seq": 17, "replayed": False},
        "checkpoint_head": 17,
        "backup_head": 17,
        "backup_integrity": {
            "valid": True,
            "scope": "file-integrity",
            "commit_seq": 17,
        },
        "backup_resource": {
            "id": "allocator-crash-resource",
            "version": 17,
            "iri": "urn:allocator-crash:17",
        },
        "final_verify": {"valid": True, "commit_seq": 17},
        "backup_reopen_verify": {"valid": True, "commit_seq": 17},
    }


def validate_oracle(path: Path) -> dict[str, Any]:
    value = load_json(path)
    require(value == expected_oracle(), "crash recovery oracle differs")
    require(
        path.read_bytes() == canonical_json(value),
        "crash recovery oracle is not canonical JSON",
    )
    return value


def validate_stage_files(
    arm: str,
    stage: str,
    evidence_arm: Path,
    candidate_record: dict[str, Any],
) -> dict[str, Any]:
    status_path = evidence_arm / f"{stage}.status.json"
    stdout_path = evidence_arm / f"{stage}.stdout"
    stderr_path = evidence_arm / f"{stage}.stderr"
    status_value = load_json(status_path)
    required = {
        "schema",
        "arm",
        "stage",
        "command",
        "started_at",
        "ended_at",
        "duration_ns",
        "exit_code",
        "timed_out",
        "output_limited",
    }
    require(
        isinstance(status_value, dict) and set(status_value) == required,
        f"{stage} status fields differ",
    )
    require(status_value["schema"] == STATUS_SCHEMA, f"{stage} status schema differs")
    require(
        status_value["arm"] == arm and status_value["stage"] == stage,
        f"{stage} status identity differs",
    )
    command = status_value["command"]
    require(
        isinstance(command, list)
        and command
        and all(isinstance(item, str) for item in command),
        f"{stage} command is invalid",
    )
    expected_program = stage_command(stage, backup=Path("/placeholder"))[0]
    require(command[0] == expected_program, f"{stage} command program differs")
    if stage == "portable-backup":
        require(
            len(command) == 2 and Path(command[1]).is_absolute(),
            "portable backup command differs",
        )
        backup = Path(command[1])
        require(
            backup.name == "portable-backup" and backup.parent.name == arm,
            "portable backup command crosses allocator arms",
        )
    else:
        require(command == [expected_program], f"{stage} command arguments differ")
    require(
        UTC.fullmatch(status_value["started_at"]) is not None,
        f"{stage} start time is invalid",
    )
    require(
        UTC.fullmatch(status_value["ended_at"]) is not None,
        f"{stage} end time is invalid",
    )
    require(
        isinstance(status_value["duration_ns"], int)
        and status_value["duration_ns"] > 0,
        f"{stage} duration is invalid",
    )
    require(status_value["exit_code"] == 0, f"{stage} did not exit successfully")
    require(status_value["timed_out"] is False, f"{stage} timed out")
    require(status_value["output_limited"] is False, f"{stage} exceeded output limit")
    require(
        last_nonempty_line(stdout_path).startswith(PASS_LINES[stage]),
        f"{stage} PASS line differs",
    )
    receipts = receipt_records(
        stderr_path, stage=stage, candidate_record=candidate_record
    )
    record: dict[str, Any] = {
        "arm": arm,
        "stage": stage,
        "status": f"{arm}/{status_path.name}",
        "stdout": f"{arm}/{stdout_path.name}",
        "stderr": f"{arm}/{stderr_path.name}",
        "receipts": receipts,
    }
    if stage == "crash-recovery":
        oracle = evidence_arm / "crash-recovery.oracle.json"
        validate_oracle(oracle)
        record["oracle"] = f"{arm}/{oracle.name}"
    return record


def run_stage(
    *,
    system_root: str,
    mimalloc_root: str,
    source_tree: str,
    arm: str,
    stage: str,
    evidence: str,
    scratch: str,
    base_port: int,
) -> dict[str, Any]:
    require(arm in ARMS and stage in STAGES, "allocator arm or stage is invalid")
    require(
        1024 <= base_port <= 65490, "allocator correctness base port is out of range"
    )
    clean_tree(source_tree)
    pair = candidates(system_root, mimalloc_root, source_tree)
    evidence_root = canonical(evidence, exists=True)
    scratch_root = canonical(scratch, exists=True)
    directory(evidence_root)
    directory(scratch_root)
    arm_evidence = evidence_root / arm
    if not arm_evidence.exists():
        arm_evidence.mkdir(mode=0o700)
    directory(arm_evidence)
    arm_scratch = scratch_root / arm
    arm_scratch.mkdir(mode=0o700, exist_ok=True)
    directory(arm_scratch)
    temporary = arm_scratch / f"tmp-{stage}"
    temporary.mkdir(mode=0o700)
    backup = arm_scratch / "portable-backup"
    command = stage_command(stage, backup=backup)
    if stage == "portable-backup":
        directory(backup)
    stdout_path = arm_evidence / f"{stage}.stdout"
    stderr_path = arm_evidence / f"{stage}.stderr"
    status_path = arm_evidence / f"{stage}.status.json"
    for path in (stdout_path, stderr_path, status_path):
        require(
            not path.exists() and not path.is_symlink(),
            f"stage evidence already exists: {path}",
        )
    environment = dict(os.environ)
    environment.update(artifact_environment(pair[arm]))
    environment["TMPDIR"] = str(temporary)
    offset = 0 if arm == "system" else 10
    port = base_port + offset
    if stage == "daemon-e2e":
        require(
            not backup.exists() and not backup.is_symlink(),
            "portable backup output already exists",
        )
        environment["COGNIVIUM_E2E_PORT"] = str(port)
        environment["COGNIVIUM_E2E_EXPORT_BACKUP"] = str(backup)
        environment["COGNIVIUM_WAL_SEGMENT_BYTES"] = "4096"
    elif stage == "portable-backup":
        environment["COGNIVIUM_PORTABLE_PORT"] = str(port + 1)
        environment["COGNIVIUM_PORTABLE_SOURCE"] = arm
    elif stage == "crash-recovery":
        oracle = arm_evidence / "crash-recovery.oracle.json"
        require(
            not oracle.exists() and not oracle.is_symlink(),
            "crash oracle already exists",
        )
        environment["COGNIVIUM_CRASH_E2E_PORT"] = str(port + 2)
        environment["COGNIVIUM_CRASH_E2E_ORACLE"] = str(oracle)
        environment["COGNIVIUM_CRASH_E2E_KEEP_FAILURE"] = "1"
    elif stage == "mcp-e2e":
        environment["COGNIVIUM_MCP_E2E_PORT"] = str(port + 3)
    else:
        environment["COGNIVIUM_CLIENT_E2E_PORT"] = str(port + 4)
    wrapped = [
        sys.executable,
        "scripts/lib/capacity_guard.py",
        "--path",
        str(evidence_root),
        "--path",
        str(scratch_root),
        "--",
        *command,
    ]
    outcome = run_bounded(wrapped, environment, stdout_path, stderr_path)
    status_value = {
        "schema": STATUS_SCHEMA,
        "arm": arm,
        "stage": stage,
        "command": command,
        **outcome,
    }
    write_new(status_path, canonical_json(status_value))
    pair_after = candidates(system_root, mimalloc_root, source_tree)
    require(pair_after == pair, "sealed allocator candidates changed during a stage")
    validate_stage_files(arm, stage, arm_evidence, pair[arm])
    return status_value


def snapshot_for_manifest(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "root": record["root"],
        "schema": record["schema"],
        "source_tree": record["source_tree"],
        "allocator_build_identity": record["allocator_build_identity"],
        "manifest_size": record["manifest_size"],
        "manifest_sha256": record["manifest_sha256"],
        "artifacts": {
            name: {
                "path": artifact["path"],
                "size": artifact["size"],
                "sha256": artifact["sha256"],
                "allocator_build_identity": artifact["allocator_build_identity"],
            }
            for name, artifact in sorted(record["artifacts"].items())
        },
    }


def file_inventory(root: Path) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    for path in sorted(root.rglob("*")):
        metadata = path.lstat()
        require(not stat.S_ISLNK(metadata.st_mode), f"evidence contains a link: {path}")
        if stat.S_ISDIR(metadata.st_mode):
            continue
        require(stat.S_ISREG(metadata.st_mode), f"evidence contains a non-file: {path}")
        require(metadata.st_nlink == 1, f"evidence file must have one link: {path}")
        if path == root / "manifest.json":
            continue
        size, digest = digest_file(path)
        records.append(
            {"path": str(path.relative_to(root)), "size": size, "sha256": digest}
        )
    return records


def finalize(
    *,
    system_root: str,
    mimalloc_root: str,
    source_tree: str,
    staging: str,
    output: str,
) -> dict[str, Any]:
    clean_tree(source_tree)
    pair = candidates(system_root, mimalloc_root, source_tree)
    staging_path = canonical(staging, exists=True)
    output_path = canonical(output, exists=False)
    directory(staging_path)
    require(
        output_path.parent == staging_path.parent,
        "evidence staging and output must share a parent",
    )
    require(
        staging_path.name.startswith(f".{output_path.name}.staging."),
        "evidence staging name is invalid",
    )
    require(
        not output_path.exists() and not output_path.is_symlink(),
        "evidence output already exists",
    )
    stages: list[dict[str, Any]] = []
    for arm in ARMS:
        arm_path = staging_path / arm
        directory(arm_path)
        manifest_copy = arm_path / "sealed-manifest.json"
        require(not manifest_copy.exists(), "sealed manifest snapshot already exists")
        source_manifest = Path(pair[arm]["root"]) / sealed.MANIFEST
        write_new(manifest_copy, source_manifest.read_bytes())
        for stage in STAGES:
            stages.append(validate_stage_files(arm, stage, arm_path, pair[arm]))
    system_oracle = staging_path / "system/crash-recovery.oracle.json"
    mimalloc_oracle = staging_path / "mimalloc/crash-recovery.oracle.json"
    require(
        system_oracle.read_bytes() == mimalloc_oracle.read_bytes(),
        "allocator crash oracles differ",
    )
    _, oracle_digest = digest_file(system_oracle)
    manifest = {
        "schema": EVIDENCE_SCHEMA,
        "source_tree": source_tree,
        "created_at": utc_now(),
        "candidates": {arm: snapshot_for_manifest(pair[arm]) for arm in ARMS},
        "stages": stages,
        "oracle_sha256": oracle_digest,
        "files": file_inventory(staging_path),
    }
    manifest_path = staging_path / "manifest.json"
    write_new(manifest_path, canonical_json(manifest), 0o444)
    for path in sorted(staging_path.rglob("*"), reverse=True):
        metadata = path.lstat()
        require(not stat.S_ISLNK(metadata.st_mode), f"evidence contains a link: {path}")
        if stat.S_ISDIR(metadata.st_mode):
            os.chmod(path, 0o555)
        elif stat.S_ISREG(metadata.st_mode):
            require(metadata.st_nlink == 1, f"evidence file must have one link: {path}")
            descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            os.chmod(path, 0o444)
        else:
            raise CorrectnessError(f"evidence contains unsupported file: {path}")
    fsync_directory(staging_path)
    os.chmod(staging_path, 0o555)
    os.rename(staging_path, output_path)
    fsync_directory(output_path.parent)
    result = verify(str(output_path))
    live = candidates(system_root, mimalloc_root, source_tree)
    require(
        live == pair, "sealed allocator candidates changed while publishing evidence"
    )
    return result


def validate_snapshot_manifest(path: Path, record: dict[str, Any], arm: str) -> None:
    raw = path.read_bytes()
    require(
        len(raw) == record["manifest_size"],
        f"{arm} sealed manifest snapshot size differs",
    )
    require(
        hashlib.sha256(raw).hexdigest() == record["manifest_sha256"],
        f"{arm} sealed manifest snapshot digest differs",
    )
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as error:
        raise CorrectnessError(
            f"invalid {arm} sealed manifest snapshot: {error}"
        ) from error
    require(
        isinstance(value, dict)
        and set(value) == {"schema", "source_tree", "artifacts"},
        f"{arm} sealed manifest snapshot fields differ",
    )
    require(
        value["schema"] == sealed.SCHEMA_V2
        and value["source_tree"] == record["source_tree"],
        f"{arm} sealed manifest snapshot identity differs",
    )
    artifacts = value.get("artifacts")
    require(isinstance(artifacts, list), f"{arm} sealed manifest artifacts are invalid")
    normalized = {
        item["name"]: {
            "path": str(Path(record["root"]) / item["path"]),
            "size": item["size"],
            "sha256": item["sha256"],
            "allocator_build_identity": item["allocator_build_identity"],
        }
        for item in artifacts
        if isinstance(item, dict) and "name" in item
    }
    require(
        normalized == record["artifacts"],
        f"{arm} sealed manifest snapshot records differ",
    )


def verify(root: str, *, live_candidates: bool = False) -> dict[str, Any]:
    root_path = canonical(root, exists=True)
    root_metadata = directory(root_path)
    require(
        stat.S_IMODE(root_metadata.st_mode) == 0o555, "evidence root mode must be 0555"
    )
    manifest_path = root_path / "manifest.json"
    require(
        stat.S_IMODE(regular(manifest_path).st_mode) == 0o444,
        "evidence manifest mode must be 0444",
    )
    manifest = load_json(manifest_path)
    top = {
        "schema",
        "source_tree",
        "created_at",
        "candidates",
        "stages",
        "oracle_sha256",
        "files",
    }
    require(
        isinstance(manifest, dict) and set(manifest) == top,
        "evidence manifest fields differ",
    )
    require(manifest["schema"] == EVIDENCE_SCHEMA, "evidence schema differs")
    source_tree = manifest["source_tree"]
    require(
        isinstance(source_tree, str) and TREE.fullmatch(source_tree) is not None,
        "evidence source tree is invalid",
    )
    require(
        isinstance(manifest["created_at"], str)
        and UTC.fullmatch(manifest["created_at"]) is not None,
        "evidence creation time is invalid",
    )
    require(
        isinstance(manifest["oracle_sha256"], str)
        and DIGEST.fullmatch(manifest["oracle_sha256"]) is not None,
        "evidence oracle digest is invalid",
    )
    require(
        isinstance(manifest["files"], list) and manifest["files"],
        "evidence file inventory is empty",
    )
    expected_files: set[str] = {"manifest.json"}
    previous = ""
    for record in manifest["files"]:
        require(
            isinstance(record, dict) and set(record) == {"path", "size", "sha256"},
            "evidence file record fields differ",
        )
        relative = record["path"]
        require(
            isinstance(relative, str) and relative > previous,
            "evidence file records are not sorted and unique",
        )
        previous = relative
        require(
            not Path(relative).is_absolute() and ".." not in Path(relative).parts,
            "evidence file path is unsafe",
        )
        require(
            isinstance(record["size"], int) and record["size"] >= 0,
            "evidence file size is invalid",
        )
        require(
            isinstance(record["sha256"], str)
            and DIGEST.fullmatch(record["sha256"]) is not None,
            "evidence file digest is invalid",
        )
        path = root_path / relative
        metadata = regular(path)
        require(
            stat.S_IMODE(metadata.st_mode) == 0o444,
            f"evidence file mode must be 0444: {relative}",
        )
        size, digest = digest_file(path)
        require(
            size == record["size"] and digest == record["sha256"],
            f"evidence file digest differs: {relative}",
        )
        expected_files.add(relative)
    actual_files: set[str] = set()
    actual_directories: set[str] = set()
    for path in root_path.rglob("*"):
        metadata = path.lstat()
        require(not stat.S_ISLNK(metadata.st_mode), f"evidence contains a link: {path}")
        if stat.S_ISDIR(metadata.st_mode):
            require(
                stat.S_IMODE(metadata.st_mode) == 0o555,
                f"evidence directory mode must be 0555: {path}",
            )
            actual_directories.add(str(path.relative_to(root_path)))
        elif stat.S_ISREG(metadata.st_mode):
            require(metadata.st_nlink == 1, f"evidence file must have one link: {path}")
            actual_files.add(str(path.relative_to(root_path)))
        else:
            raise CorrectnessError(f"evidence contains unsupported member: {path}")
    require(actual_files == expected_files, "evidence contains missing or extra files")
    require(
        actual_directories == set(ARMS),
        "evidence contains missing or extra directories",
    )
    candidate_values = manifest["candidates"]
    require(
        isinstance(candidate_values, dict) and set(candidate_values) == set(ARMS),
        "evidence candidate arms differ",
    )
    for arm in ARMS:
        record = candidate_values[arm]
        required = {
            "root",
            "schema",
            "source_tree",
            "allocator_build_identity",
            "manifest_size",
            "manifest_sha256",
            "artifacts",
        }
        require(
            isinstance(record, dict) and set(record) == required,
            f"{arm} candidate fields differ",
        )
        root_record = canonical(record["root"], exists=False)
        require(
            record["schema"] == sealed.SCHEMA_V2
            and record["source_tree"] == source_tree,
            f"{arm} candidate source identity differs",
        )
        require(
            record["allocator_build_identity"] == expected_identity(arm),
            f"{arm} candidate allocator differs",
        )
        require(
            isinstance(record["manifest_size"], int) and record["manifest_size"] > 0,
            f"{arm} manifest size is invalid",
        )
        require(
            isinstance(record["manifest_sha256"], str)
            and DIGEST.fullmatch(record["manifest_sha256"]) is not None,
            f"{arm} manifest digest is invalid",
        )
        artifacts = record["artifacts"]
        require(
            isinstance(artifacts, dict)
            and tuple(artifacts) == ("cognivium-mcp", "cogniviumd"),
            f"{arm} artifact set differs",
        )
        for name, artifact in artifacts.items():
            require(
                isinstance(artifact, dict)
                and set(artifact)
                == {"path", "size", "sha256", "allocator_build_identity"},
                f"{arm}:{name} artifact fields differ",
            )
            require(
                artifact["path"] == str(root_record / name),
                f"{arm}:{name} artifact path differs",
            )
            require(
                isinstance(artifact["size"], int) and artifact["size"] > 0,
                f"{arm}:{name} artifact size is invalid",
            )
            require(
                isinstance(artifact["sha256"], str)
                and DIGEST.fullmatch(artifact["sha256"]) is not None,
                f"{arm}:{name} artifact digest is invalid",
            )
            require(
                artifact["allocator_build_identity"]
                == record["allocator_build_identity"],
                f"{arm}:{name} allocator differs",
            )
        validate_snapshot_manifest(
            root_path / arm / "sealed-manifest.json", record, arm
        )
    stage_values = manifest["stages"]
    require(
        isinstance(stage_values, list) and len(stage_values) == len(ARMS) * len(STAGES),
        "evidence stage count differs",
    )
    rebuilt: list[dict[str, Any]] = []
    for arm in ARMS:
        for stage in STAGES:
            rebuilt.append(
                validate_stage_files(arm, stage, root_path / arm, candidate_values[arm])
            )
    require(stage_values == rebuilt, "evidence stage records differ")
    system_oracle = root_path / "system/crash-recovery.oracle.json"
    mimalloc_oracle = root_path / "mimalloc/crash-recovery.oracle.json"
    validate_oracle(system_oracle)
    validate_oracle(mimalloc_oracle)
    require(
        system_oracle.read_bytes() == mimalloc_oracle.read_bytes(),
        "allocator crash recovery oracles differ",
    )
    require(
        hashlib.sha256(system_oracle.read_bytes()).hexdigest()
        == manifest["oracle_sha256"],
        "evidence oracle digest differs",
    )
    if live_candidates:
        live = candidates(
            candidate_values["system"]["root"],
            candidate_values["mimalloc"]["root"],
            source_tree,
        )
        require(
            {arm: snapshot_for_manifest(live[arm]) for arm in ARMS} == candidate_values,
            "live sealed candidates differ from evidence",
        )
    return {
        "schema": EVIDENCE_SCHEMA,
        "source_tree": source_tree,
        "stages": len(stage_values),
        "oracle_sha256": manifest["oracle_sha256"],
        "allocator_families": list(ARMS),
    }


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    operations = root.add_subparsers(dest="operation", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--system-root", required=True)
    common.add_argument("--mimalloc-root", required=True)
    common.add_argument("--expected-source-tree", required=True)
    inspect = operations.add_parser("inspect", parents=[common])
    inspect.set_defaults(operation="inspect")
    stage = operations.add_parser("run-stage", parents=[common])
    stage.add_argument("--arm", choices=ARMS, required=True)
    stage.add_argument("--stage", choices=STAGES, required=True)
    stage.add_argument("--evidence", required=True)
    stage.add_argument("--scratch", required=True)
    stage.add_argument("--base-port", type=int, required=True)
    final = operations.add_parser("finalize", parents=[common])
    final.add_argument("--staging", required=True)
    final.add_argument("--output", required=True)
    verifier = operations.add_parser("verify")
    verifier.add_argument("--root", required=True)
    verifier.add_argument("--live-candidates", action="store_true")
    return root


def main(argv: list[str] | None = None) -> int:
    arguments = parser().parse_args(argv)
    try:
        if arguments.operation == "inspect":
            clean_tree(arguments.expected_source_tree)
            result = {
                arm: snapshot_for_manifest(record)
                for arm, record in candidates(
                    arguments.system_root,
                    arguments.mimalloc_root,
                    arguments.expected_source_tree,
                ).items()
            }
        elif arguments.operation == "run-stage":
            result = run_stage(
                system_root=arguments.system_root,
                mimalloc_root=arguments.mimalloc_root,
                source_tree=arguments.expected_source_tree,
                arm=arguments.arm,
                stage=arguments.stage,
                evidence=arguments.evidence,
                scratch=arguments.scratch,
                base_port=arguments.base_port,
            )
        elif arguments.operation == "finalize":
            result = finalize(
                system_root=arguments.system_root,
                mimalloc_root=arguments.mimalloc_root,
                source_tree=arguments.expected_source_tree,
                staging=arguments.staging,
                output=arguments.output,
            )
        else:
            result = verify(arguments.root, live_candidates=arguments.live_candidates)
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except (CorrectnessError, OSError, subprocess.SubprocessError) as error:
        print(f"allocator correctness contract failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
