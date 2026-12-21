#!/usr/bin/env python3
"""Fixed runner for sealed allocator cgroup pressure certification."""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

import allocator_cgroup
import allocator_correctness
import allocator_pressure
import musl_allocator_pressure_workload as workload

MIB = 1024 * 1024
GIB = 1024 * MIB
MAXIMUM_HOST_TEXT_BYTES = 8 * MIB
PORT_SPAN = len(allocator_pressure.ARMS) * len(allocator_pressure.STAGES)
NON_PERSISTENT_FILESYSTEMS = frozenset(
    {
        "autofs",
        "cgroup2",
        "configfs",
        "debugfs",
        "devpts",
        "devtmpfs",
        "efivarfs",
        "fusectl",
        "hugetlbfs",
        "mqueue",
        "proc",
        "pstore",
        "ramfs",
        "securityfs",
        "sysfs",
        "tmpfs",
        "tracefs",
    }
)
VIRTUAL_DMI_MARKERS = (
    "amazon ec2",
    "bhyve",
    "bochs",
    "google compute engine",
    "hyper-v",
    "kvm",
    "openstack",
    "parallels",
    "qemu",
    "virtual machine",
    "virtualbox",
    "vmware",
    "xen",
)


class RunnerError(RuntimeError):
    """The fixed pressure runner could not preserve its execution contract."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RunnerError(message)


def read_bounded(path: Path, maximum: int = MAXIMUM_HOST_TEXT_BYTES) -> str:
    require(0 < maximum <= MAXIMUM_HOST_TEXT_BYTES, "host read bound differs")
    try:
        metadata = path.lstat()
    except OSError as error:
        raise RunnerError(f"cannot stat host input {path}: {error}") from error
    require(
        stat.S_ISREG(metadata.st_mode) and not stat.S_ISLNK(metadata.st_mode),
        f"host input is not a regular file: {path}",
    )
    descriptor = -1
    try:
        descriptor = os.open(
            path, os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
        )
        blocks = []
        total = 0
        while True:
            block = os.read(descriptor, min(64 * 1024, maximum + 1 - total))
            if not block:
                break
            blocks.append(block)
            total += len(block)
            require(total <= maximum, f"host input exceeds bound: {path}")
    except OSError as error:
        raise RunnerError(f"cannot read host input {path}: {error}") from error
    finally:
        if descriptor >= 0:
            os.close(descriptor)
    try:
        return b"".join(blocks).decode("utf-8", errors="strict")
    except UnicodeDecodeError as error:
        raise RunnerError(f"host input is not UTF-8: {path}") from error


def optional_text(path: Path) -> str | None:
    try:
        path.lstat()
    except FileNotFoundError:
        return None
    return read_bounded(path).strip()


def canonical_directory(value: str, label: str) -> Path:
    try:
        path = allocator_pressure.canonical_path(value, exists=True)
    except allocator_pressure.PressureError as error:
        raise RunnerError(f"{label} differs: {error}") from error
    metadata = path.lstat()
    require(
        stat.S_ISDIR(metadata.st_mode) and not stat.S_ISLNK(metadata.st_mode),
        f"{label} is not a directory",
    )
    return path


def new_output(value: str) -> Path:
    try:
        path = allocator_pressure.canonical_path(value, exists=False)
    except allocator_pressure.PressureError as error:
        raise RunnerError(f"pressure output differs: {error}") from error
    require(path != Path("/") and path.name not in {"", ".", ".."}, "output differs")
    require(not os.path.lexists(path), "pressure output already exists")
    canonical_directory(str(path.parent), "pressure output parent")
    return path


def filesystem_type(path: Path, mountinfo_path: Path) -> str:
    record = allocator_cgroup.mount_for_path(read_bounded(mountinfo_path), path)
    require(
        record.filesystem not in NON_PERSISTENT_FILESYSTEMS,
        "persistent storage required",
    )
    return record.filesystem


def is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def normalize_architecture(value: str) -> str:
    normalized = value.strip().lower()
    return {"amd64": "x86_64", "arm64": "aarch64"}.get(normalized, normalized)


def virtualization(
    *,
    proc_root: Path = Path("/proc"),
    sys_root: Path = Path("/sys"),
    host_root: Path = Path("/"),
) -> str:
    release = read_bounded(proc_root / "sys/kernel/osrelease").strip().lower()
    version = read_bounded(proc_root / "version").strip().lower()
    if "microsoft" in release or "microsoft" in version or "wsl" in release:
        return "wsl2" if "wsl2" in release or "microsoft-standard" in release else "wsl"
    if (host_root / ".dockerenv").exists() or (
        host_root / "run/.containerenv"
    ).exists():
        return "container"
    init_cgroup = optional_text(proc_root / "1/cgroup")
    if init_cgroup is not None and any(
        marker in init_cgroup.lower()
        for marker in ("docker", "kubepods", "containerd", "libpod", "lxc")
    ):
        return "container"
    hypervisor = optional_text(sys_root / "hypervisor/type")
    if hypervisor:
        return f"hypervisor:{hypervisor.lower()}"
    cpuinfo = read_bounded(proc_root / "cpuinfo").lower()
    if re.search(r"(?:^|\s)hypervisor(?:\s|$)", cpuinfo) is not None:
        return "hypervisor"
    dmi = " ".join(
        value.lower()
        for value in (
            optional_text(sys_root / "class/dmi/id/product_name"),
            optional_text(sys_root / "class/dmi/id/sys_vendor"),
            optional_text(sys_root / "class/dmi/id/board_vendor"),
        )
        if value
    )
    marker = next((item for item in VIRTUAL_DMI_MARKERS if item in dmi), None)
    return "none" if marker is None else f"dmi:{marker.replace(' ', '-')}"


def swap_disabled(proc_root: Path = Path("/proc")) -> bool:
    lines = read_bounded(proc_root / "swaps").splitlines()
    require(
        lines and lines[0].split() == ["Filename", "Type", "Size", "Used", "Priority"],
        "swap report differs",
    )
    require(
        all(len(line.split()) == 5 for line in lines[1:]),
        "swap report record differs",
    )
    return len(lines) == 1


def exclusive_partition(parent: allocator_cgroup.DelegatedParent, cpus: str) -> bool:
    partition = optional_text(parent.path / "cpuset.cpus.partition")
    effective = optional_text(parent.path / "cpuset.cpus.exclusive.effective")
    if partition != "isolated" or not effective:
        return False
    try:
        return allocator_cgroup.cpu_list(effective) == allocator_cgroup.cpu_list(cpus)
    except allocator_cgroup.CgroupError:
        return False


def capture_environment(
    parent: allocator_cgroup.DelegatedParent,
    cpus: str,
    *,
    proc_root: Path = Path("/proc"),
    sys_root: Path = Path("/sys"),
    host_root: Path = Path("/"),
    machine: str | None = None,
) -> dict[str, Any]:
    mountinfo_path = proc_root / "self/mountinfo"
    mount_record = allocator_cgroup.mount_for_path(
        read_bounded(mountinfo_path), parent.path
    )
    require(
        mount_record.filesystem == "cgroup2"
        and mount_record.mount_point == parent.mount_root,
        "cgroup mount changed after delegated-parent validation",
    )
    controllers = sorted(
        allocator_cgroup.controller_list(
            allocator_cgroup.read_text(parent.path / "cgroup.controllers")
        )
    )
    enabled = sorted(
        allocator_cgroup.controller_list(
            allocator_cgroup.read_text(parent.path / "cgroup.subtree_control")
        )
    )
    exclusive = exclusive_partition(parent, cpus)
    environment = {
        "architecture": normalize_architecture(machine or platform.machine()),
        "kernel": read_bounded(proc_root / "sys/kernel/osrelease").strip(),
        "virtualization": virtualization(
            proc_root=proc_root, sys_root=sys_root, host_root=host_root
        ),
        "host_exclusive": exclusive,
        "cpuset_exclusive": exclusive,
        "cgroup_v2": True,
        "delegated_parent_valid": True,
        "swap_disabled": swap_disabled(proc_root),
        "cgroup_mount": str(parent.mount_root),
        "cgroup_filesystem_root": mount_record.root,
        "cgroup_mount_read_write": "rw" in mount_record.options
        or "rw" in mount_record.super_options,
        "cgroup_type": allocator_cgroup.read_text(parent.path / "cgroup.type").strip(),
        "cgroup_controllers": controllers,
        "cgroup_subtree_control": enabled,
        "delegated_parent": str(parent.path),
        "parent_cpus_effective": allocator_cgroup.format_cpu_list(
            parent.cpus_effective
        ),
        "parent_mems_effective": allocator_cgroup.format_cpu_list(
            parent.mems_effective
        ),
        "driver_cgroup": allocator_cgroup.process_membership(
            os.getpid(), proc_root=proc_root
        ),
    }
    allocator_pressure.environment_preconditions(environment)
    return environment


def stable_environment(
    parent: allocator_cgroup.DelegatedParent,
    cpus: str,
    expected: dict[str, Any],
) -> None:
    require(
        capture_environment(parent, cpus) == expected,
        "pressure execution environment changed during run",
    )


def verify_parent(
    parent: allocator_cgroup.DelegatedParent,
    expected_leaves: list[allocator_cgroup.CgroupLeaf],
) -> None:
    require(
        not allocator_cgroup.pid_list(
            allocator_cgroup.read_text(parent.path / "cgroup.procs")
        )
        and not allocator_cgroup.pid_list(
            allocator_cgroup.read_text(parent.path / "cgroup.threads")
        ),
        "delegated parent gained a process",
    )
    require(
        allocator_cgroup.REQUIRED_CONTROLLERS
        <= allocator_cgroup.controller_list(
            allocator_cgroup.read_text(parent.path / "cgroup.controllers")
        )
        and allocator_cgroup.REQUIRED_CONTROLLERS
        <= allocator_cgroup.controller_list(
            allocator_cgroup.read_text(parent.path / "cgroup.subtree_control")
        ),
        "delegated parent controller authority changed",
    )
    require(
        allocator_cgroup.read_text(parent.path / "cgroup.type").strip() == "domain"
        and allocator_cgroup.read_text(parent.path / "cpuset.cpus.effective").strip()
        == allocator_cgroup.format_cpu_list(parent.cpus_effective)
        and allocator_cgroup.read_text(parent.path / "cpuset.mems.effective").strip()
        == allocator_cgroup.format_cpu_list(parent.mems_effective),
        "delegated parent domain or cpuset changed",
    )
    expected = sorted(str(leaf.path) for leaf in expected_leaves)
    actual = sorted(
        str(Path(entry.path))
        for entry in os.scandir(parent.path)
        if entry.is_dir(follow_symlinks=False)
    )
    require(actual == expected, "delegated parent child set changed")


def workload_for(stage: str) -> dict[str, Any]:
    parameters = {
        "admission": {
            "query_result_hard_limit_bytes": 256 * MIB,
            "query_wire_hard_limit_bytes": 64 * MIB,
            "payload_bytes": 256 * 1024,
            "preload_resources": 16,
            "concurrency": 4,
            "request_timeout_millis": 10_000,
            "stage_timeout_millis": 180_000,
        },
        "idle-reclaim": {
            "connections": 16,
            "payload_bytes": MIB,
            "preload_resources": 8,
            "query_result_hard_limit_bytes": 2 * GIB,
            "query_wire_hard_limit_bytes": 2 * GIB,
            "idle_millis": 300_000,
            "sample_interval_millis": 1_000,
            "ready_probe_interval_millis": 10_000,
            "request_timeout_millis": 10_000,
            "stage_timeout_millis": 480_000,
            "malloc_trim": False,
            "memory_reclaim": False,
        },
        "oom-recovery": {
            "pressure_kind": "anonymous",
            "pressure_chunk_bytes": 4 * MIB,
            "pressure_timeout_millis": 30_000,
            "recovery_timeout_millis": 120_000,
            "query_result_hard_limit_bytes": 256 * MIB,
            "query_wire_hard_limit_bytes": 64 * MIB,
            "request_timeout_millis": 10_000,
            "stage_timeout_millis": 240_000,
            "checkpoint_after_recovery": True,
        },
    }
    require(stage in parameters, "pressure runner stage differs")
    value = {
        "schema": allocator_pressure.WORKLOAD_SCHEMA,
        "profile": allocator_pressure.WORKLOAD_PROFILE,
        "stage": stage,
        "parameters": parameters[stage],
    }
    allocator_pressure.validate_workload(value, stage)
    return value


def cgroup_configs(cpus: str, mems: str) -> dict[str, allocator_cgroup.CgroupConfig]:
    values = {
        "admission": allocator_cgroup.CgroupConfig(cpus, mems, GIB, 768 * MIB, 64),
        "idle-reclaim": allocator_cgroup.CgroupConfig(cpus, mems, GIB, 768 * MIB, 64),
        "oom-pressure": allocator_cgroup.CgroupConfig(
            cpus, mems, 256 * MIB, 192 * MIB, 64
        ),
        "oom-recovery": allocator_cgroup.CgroupConfig(cpus, mems, GIB, 768 * MIB, 64),
    }
    for value in values.values():
        value.validated()
    return values


def stable_candidates(
    system_root: str,
    mimalloc_root: str,
    source_tree: str,
    expected: dict[str, Any] | None = None,
) -> dict[str, Any]:
    current = allocator_correctness.candidates(system_root, mimalloc_root, source_tree)
    if expected is not None:
        require(current == expected, "sealed allocator candidates changed during run")
    return current


def validate_production_result(mode: str, manifest: dict[str, Any]) -> None:
    if mode != "production-certification":
        return
    summary = manifest.get("summary")
    require(
        isinstance(summary, dict) and summary.get("system_certification_pass") is True,
        "system allocator pressure certification failed",
    )


def write_stage(path: Path, stage: dict[str, Any]) -> None:
    allocator_pressure.validate_stage(stage)
    raw = allocator_pressure.canonical_json(stage)
    require(
        len(raw) <= allocator_pressure.MAX_STAGE_BYTES, "pressure stage exceeds bound"
    )
    require(not os.path.lexists(path), "pressure stage already exists")
    try:
        with path.open("xb") as target:
            target.write(raw)
            target.flush()
            os.fsync(target.fileno())
        allocator_pressure.fsync_directory(path.parent)
    except OSError as error:
        raise RunnerError(f"cannot write pressure stage {path}: {error}") from error


def remove_owned_tree(
    path: Path, parent: Path, ownership: str, *, exact_name: bool = False
) -> None:
    require(path.is_absolute() and parent.is_absolute(), "cleanup path differs")
    require(
        path.parent == parent
        and (
            path.name == ownership
            if exact_name
            else path.name.startswith(ownership) and path.name != ownership
        )
        and path.is_dir()
        and not path.is_symlink(),
        "cleanup ownership differs",
    )
    shutil.rmtree(path)
    require(not os.path.lexists(path), "owned scratch tree survived cleanup")


def execute_workload(
    *,
    arm: str,
    stage: str,
    candidate: dict[str, Any],
    source_tree: str,
    parent: allocator_cgroup.DelegatedParent,
    nonce: str,
    configs: dict[str, allocator_cgroup.CgroupConfig],
    stage_root: Path,
    port: int,
) -> tuple[dict[str, Any], list[allocator_cgroup.CgroupLeaf]]:
    fixed_workload = workload_for(stage)
    if stage == "admission":
        leaf = parent.create_leaf(nonce, arm, "admission", configs["admission"])
        value = workload.run_admission(
            arm=arm,
            candidate=candidate,
            source_tree=source_tree,
            leaf=leaf,
            root=stage_root,
            port=port,
            workload=fixed_workload,
        )
        return value, [leaf]
    if stage == "idle-reclaim":
        leaf = parent.create_leaf(nonce, arm, "idle", configs["idle-reclaim"])
        value = workload.run_idle_reclaim(
            arm=arm,
            candidate=candidate,
            source_tree=source_tree,
            leaf=leaf,
            root=stage_root,
            port=port,
            workload=fixed_workload,
        )
        return value, [leaf]
    require(stage == "oom-recovery", "pressure runner stage differs")
    pressure_leaf = parent.create_leaf(
        nonce, arm, "oom-pressure", configs["oom-pressure"]
    )
    recovery_leaf = parent.create_leaf(
        nonce, arm, "oom-recovery", configs["oom-recovery"]
    )
    value = workload.run_oom_recovery(
        arm=arm,
        candidate=candidate,
        source_tree=source_tree,
        pressure_leaf=pressure_leaf,
        recovery_leaf=recovery_leaf,
        root=stage_root,
        port=port,
        workload=fixed_workload,
    )
    return value, [pressure_leaf, recovery_leaf]


def run(
    *,
    system_root: str,
    mimalloc_root: str,
    source_tree: str,
    output: str,
    scratch_parent: str,
    cgroup_mount: str,
    delegated_parent: str,
    cpus: str,
    mems: str,
    mode: str,
    base_port: int,
) -> dict[str, Any]:
    require(
        isinstance(source_tree, str)
        and allocator_correctness.TREE.fullmatch(source_tree) is not None,
        "pressure source tree differs",
    )
    require(mode in allocator_pressure.MODES, "pressure mode differs")
    require(
        isinstance(base_port, int)
        and not isinstance(base_port, bool)
        and 1024 <= base_port <= 65535 - PORT_SPAN,
        "pressure base port differs",
    )
    output_path = new_output(output)
    scratch_parent_path = canonical_directory(scratch_parent, "pressure scratch parent")
    mount_root = canonical_directory(cgroup_mount, "cgroup mount")
    canonical_directory(delegated_parent, "delegated cgroup parent")
    require(
        not is_within(output_path, mount_root)
        and not is_within(scratch_parent_path, mount_root),
        "pressure persistent paths cannot be inside cgroupfs",
    )
    mountinfo_path = Path("/proc/self/mountinfo")
    filesystem_type(output_path.parent, mountinfo_path)
    filesystem_type(scratch_parent_path, mountinfo_path)
    allocator_correctness.clean_tree(source_tree)
    frozen = stable_candidates(system_root, mimalloc_root, source_tree)
    for arm in allocator_pressure.ARMS:
        candidate_root = Path(frozen[arm]["root"])
        require(
            not is_within(output_path, candidate_root)
            and not is_within(scratch_parent_path, candidate_root),
            "pressure persistent paths cannot be inside sealed candidates",
        )
    parent = allocator_cgroup.DelegatedParent.open(str(mount_root), delegated_parent)
    configs = cgroup_configs(cpus, mems)
    environment = capture_environment(parent, cpus)
    verify_parent(parent, [])
    if mode == "production-certification":
        require(
            allocator_pressure.environment_preconditions(environment),
            "production pressure environment preconditions are absent",
        )

    staging: Path | None = None
    scratch: Path | None = None
    nonce: str | None = None
    published = False
    try:
        staging = Path(
            tempfile.mkdtemp(
                prefix=".allocator-pressure-staging.", dir=output_path.parent
            )
        ).resolve(strict=True)
        scratch = Path(
            tempfile.mkdtemp(
                prefix=".allocator-pressure-scratch.", dir=scratch_parent_path
            )
        ).resolve(strict=True)
        nonce = secrets.token_hex(8)
        require(
            allocator_cgroup.NONCE.fullmatch(nonce) is not None,
            "run nonce differs",
        )
        (staging / "stages/system").mkdir(parents=True, mode=0o700)
        (staging / "stages/mimalloc").mkdir(parents=True, mode=0o700)
        (scratch / "system").mkdir(mode=0o700)
        (scratch / "mimalloc").mkdir(mode=0o700)
        for arm_index, arm in enumerate(allocator_pressure.ARMS):
            for stage_index, stage in enumerate(allocator_pressure.STAGES):
                verify_parent(parent, [])
                stable_environment(parent, cpus, environment)
                stable_candidates(
                    system_root, mimalloc_root, source_tree, expected=frozen
                )
                stage_root = scratch / arm / stage
                candidate = frozen[arm]
                value, stage_leaves = execute_workload(
                    arm=arm,
                    stage=stage,
                    candidate=candidate,
                    source_tree=source_tree,
                    parent=parent,
                    nonce=nonce,
                    configs=configs,
                    stage_root=stage_root,
                    port=base_port
                    + arm_index * len(allocator_pressure.STAGES)
                    + stage_index,
                )
                stable_candidates(
                    system_root, mimalloc_root, source_tree, expected=frozen
                )
                stable_environment(parent, cpus, environment)
                verify_parent(parent, stage_leaves)
                write_stage(staging / "stages" / arm / f"{stage}.json", value)
                for leaf in stage_leaves:
                    leaf.remove_empty()
                verify_parent(parent, [])
                remove_owned_tree(stage_root, scratch / arm, stage, exact_name=True)
        manifest = allocator_pressure.finalize(
            system_root=system_root,
            mimalloc_root=mimalloc_root,
            source_tree=source_tree,
            mode=mode,
            staging=str(staging),
            output=str(output_path),
            environment=environment,
        )
        verified = allocator_pressure.verify(str(output_path), live_candidates=True)
        require(
            verified["schema"] == allocator_pressure.SCHEMA
            and verified["mode"] == mode
            and verified["source_tree"] == source_tree,
            "final pressure verification differs",
        )
        validate_production_result(mode, manifest)
        remove_owned_tree(scratch, scratch_parent_path, ".allocator-pressure-scratch.")
        published = True
        return manifest
    except BaseException:
        retained_leaves = (
            sorted(
                str(Path(entry.path))
                for entry in os.scandir(parent.path)
                if entry.name.startswith(f"cognivium-{nonce}-")
                and entry.is_dir(follow_symlinks=False)
            )
            if nonce is not None
            else []
        )
        if staging is not None and staging.exists():
            print(
                f"allocator pressure failed staging preserved: {staging}",
                file=sys.stderr,
            )
        elif output_path.exists():
            print(
                f"allocator pressure failed published evidence preserved: {output_path}",
                file=sys.stderr,
            )
        else:
            print(
                "allocator pressure failed before staging creation",
                file=sys.stderr,
            )
        if scratch is not None:
            print(
                f"allocator pressure failed scratch preserved: {scratch}",
                file=sys.stderr,
            )
        if retained_leaves:
            print(
                "allocator pressure failed leaves preserved: "
                + ",".join(retained_leaves),
                file=sys.stderr,
            )
        raise
    finally:
        if published:
            require(
                staging is not None and not staging.exists(),
                "published staging unexpectedly remains",
            )


def parser() -> argparse.ArgumentParser:
    root = argparse.ArgumentParser(description=__doc__)
    root.add_argument("--system-root", required=True)
    root.add_argument("--mimalloc-root", required=True)
    root.add_argument("--source-tree", required=True)
    root.add_argument("--output", required=True)
    root.add_argument("--scratch-parent", required=True)
    root.add_argument("--cgroup-mount", required=True)
    root.add_argument("--delegated-parent", required=True)
    root.add_argument("--cpus", required=True)
    root.add_argument("--mems", required=True)
    root.add_argument("--mode", choices=allocator_pressure.MODES, required=True)
    root.add_argument("--base-port", type=int, default=18400)
    return root


def main(argv: list[str] | None = None) -> int:
    arguments = parser().parse_args(argv)
    try:
        result = run(
            system_root=arguments.system_root,
            mimalloc_root=arguments.mimalloc_root,
            source_tree=arguments.source_tree,
            output=arguments.output,
            scratch_parent=arguments.scratch_parent,
            cgroup_mount=arguments.cgroup_mount,
            delegated_parent=arguments.delegated_parent,
            cpus=arguments.cpus,
            mems=arguments.mems,
            mode=arguments.mode,
            base_port=arguments.base_port,
        )
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except (
        RunnerError,
        allocator_cgroup.CgroupError,
        allocator_correctness.CorrectnessError,
        allocator_pressure.PressureError,
        workload.WorkloadError,
        OSError,
        subprocess.SubprocessError,
    ) as error:
        print(f"allocator pressure runner failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
