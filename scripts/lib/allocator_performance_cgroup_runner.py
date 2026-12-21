#!/usr/bin/env python3
"""Fixed production cgroup runner for paired sealed allocator performance."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import allocator_cgroup
import allocator_correctness
import allocator_performance
import allocator_pressure
import allocator_pressure_runner as common
import musl_allocator_workload as workload

MIB = 1024 * 1024
GIB = 1024 * MIB
MINIMUM_PAIRS = allocator_performance.MINIMUM_CERTIFICATION_PAIRS
MAXIMUM_PAIRS = 100
MEMORY_MAX_BYTES = 2 * GIB
MEMORY_HIGH_BYTES = 1536 * MIB
PIDS_MAX = 64
SAMPLE_STORAGE_GUARD_BYTES = 8 * GIB
LAUNCHER = Path(__file__).resolve().with_name("allocator_cgroup_exec.py")


class RunnerError(RuntimeError):
    """The production performance runner could not preserve its contract."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RunnerError(message)


def new_output(value: str) -> Path:
    try:
        path = allocator_pressure.canonical_path(value, exists=False)
    except allocator_pressure.PressureError as error:
        raise RunnerError(f"performance output differs: {error}") from error
    require(path != Path("/") and path.name not in {"", ".", ".."}, "output differs")
    require(not os.path.lexists(path), "performance output already exists")
    common.canonical_directory(str(path.parent), "performance output parent")
    return path


def cgroup_config(cpus: str, mems: str) -> allocator_cgroup.CgroupConfig:
    value = allocator_cgroup.CgroupConfig(
        cpus=cpus,
        mems=mems,
        memory_max_bytes=MEMORY_MAX_BYTES,
        memory_high_bytes=MEMORY_HIGH_BYTES,
        pids_max=PIDS_MAX,
    )
    return value.validated()


def config_evidence(value: allocator_cgroup.CgroupConfig) -> dict[str, Any]:
    return {
        "cpus": value.cpus,
        "mems": value.mems,
        "memory_max_bytes": value.memory_max_bytes,
        "memory_high_bytes": value.memory_high_bytes,
        "pids_max": value.pids_max,
        "swap_max_bytes": 0,
        "oom_group": 1,
    }


def occupancy(leaf: allocator_cgroup.CgroupLeaf, phase: str) -> dict[str, list[int]]:
    require(phase in {"before", "after"}, "performance occupancy phase differs")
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
    """Build fixed launcher commands and recheck long-lived product membership."""

    def __init__(self, leaf: allocator_cgroup.CgroupLeaf) -> None:
        self.leaf = leaf
        self.launch_roles: list[str] = []
        self.live_memberships: dict[str, str] = {}

    def command(self, role: str, binary: Path, arguments: list[str]) -> list[str]:
        expected_index = len(self.launch_roles)
        require(
            expected_index < len(allocator_performance.PRODUCT_LAUNCH_ROLES)
            and role == allocator_performance.PRODUCT_LAUNCH_ROLES[expected_index],
            "performance product launch order differs",
        )
        require(
            binary.is_absolute()
            and binary.is_file()
            and not binary.is_symlink()
            and all(
                isinstance(argument, str) and "\x00" not in argument
                for argument in arguments
            ),
            "performance product command differs",
        )
        self.launch_roles.append(role)
        command = [
            sys.executable,
            str(LAUNCHER),
            "--mount-root",
            str(self.leaf.parent.mount_root),
            "--leaf",
            str(self.leaf.path),
            "--binary",
            str(binary),
        ]
        if role == "mcp":
            command.append("--allow-populated")
        command.extend(["--", *arguments])
        return command

    def started(self, role: str, process: subprocess.Popen[Any]) -> None:
        require(
            role in allocator_performance.LIVE_PRODUCT_ROLES
            and role not in self.live_memberships,
            "performance live product role differs",
        )
        deadline = time.monotonic() + 10.0
        last_error: BaseException | None = None
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise RunnerError(
                    f"performance product exited before cgroup verification: {role}"
                )
            try:
                self.leaf.verify_pid(process.pid)
                self.live_memberships[role] = self.leaf.membership_path()
                return
            except allocator_cgroup.CgroupError as error:
                last_error = error
                time.sleep(0.005)
        raise RunnerError(
            f"performance product did not enter cgroup leaf: {role}: {last_error}"
        )

    def evidence(self) -> tuple[list[str], dict[str, str]]:
        require(
            tuple(self.launch_roles) == allocator_performance.PRODUCT_LAUNCH_ROLES,
            "performance product launch set differs",
        )
        require(
            set(self.live_memberships) == set(allocator_performance.LIVE_PRODUCT_ROLES),
            "performance live product membership set differs",
        )
        return list(self.launch_roles), dict(self.live_memberships)


def execute_sample(
    *,
    arm: str,
    candidate: dict[str, Any],
    source_tree: str,
    ordinal: int,
    root: Path,
    port: int,
    leaf: allocator_cgroup.CgroupLeaf,
) -> dict[str, Any]:
    driver_before = allocator_cgroup.process_membership(os.getpid())
    before = leaf.snapshot()
    before_occupancy = occupancy(leaf, "before")
    execution = CgroupProductExecution(leaf)
    sample = workload.run_sample(
        arm=arm,
        candidate=candidate,
        source_tree=source_tree,
        ordinal=ordinal,
        root=root,
        port=port,
        execution=execution,
    )
    driver_after = allocator_cgroup.process_membership(os.getpid())
    after_occupancy = occupancy(leaf, "after")
    after = leaf.snapshot()
    launch_roles, live_memberships = execution.evidence()
    delta = allocator_cgroup.snapshot_delta(before, after)
    sample["cgroup"] = {
        "config": config_evidence(leaf.config),
        "before": before.evidence(),
        "after": after.evidence(),
        "delta": delta.evidence(),
        "occupancy": {**before_occupancy, **after_occupancy},
        "memberships": {
            "driver_before": driver_before,
            "driver_after": driver_after,
            "leaf": leaf.membership_path(),
            **live_memberships,
        },
        "launch_roles": launch_roles,
    }
    allocator_performance.sample_metrics(sample)
    allocator_performance.validate_cgroup(sample["cgroup"])
    return sample


def production_environment(
    authority: dict[str, Any], pressure_start: dict[str, str]
) -> dict[str, Any]:
    return {
        "cgroup_authority": authority,
        "load_average_start": list(os.getloadavg()),
        "pressure_start": pressure_start,
    }


def complete_environment(environment: dict[str, Any]) -> dict[str, Any]:
    pressure_end = allocator_performance.pressure()
    require(
        all(isinstance(item, str) for item in pressure_end.values()),
        "production pressure end capture is incomplete",
    )
    environment["load_average_end"] = list(os.getloadavg())
    environment["pressure_end"] = pressure_end
    allocator_performance.production_environment(environment)
    return environment


def sample_component(ordinal: int) -> str:
    return "perf-warmup" if ordinal == -1 else f"perf-{ordinal:02}"


def sample_port(base_port: int, ordinal: int, arm: str) -> int:
    slot = 0 if ordinal == -1 else ordinal + 1
    return (
        base_port
        + slot * len(allocator_performance.ARMS)
        + (0 if arm == "system" else 1)
    )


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
    pairs: int,
    base_port: int,
) -> dict[str, Any]:
    require(
        isinstance(source_tree, str)
        and allocator_correctness.TREE.fullmatch(source_tree) is not None,
        "performance source tree differs",
    )
    require(
        isinstance(pairs, int)
        and not isinstance(pairs, bool)
        and MINIMUM_PAIRS <= pairs <= MAXIMUM_PAIRS,
        "production performance pair count differs",
    )
    require(
        isinstance(base_port, int)
        and not isinstance(base_port, bool)
        and 1024 <= base_port
        and sample_port(base_port, pairs - 1, "mimalloc") <= 65535,
        "production performance base port differs",
    )
    output_path = new_output(output)
    scratch_parent_path = common.canonical_directory(
        scratch_parent, "performance scratch parent"
    )
    mount_root = common.canonical_directory(cgroup_mount, "cgroup mount")
    common.canonical_directory(delegated_parent, "delegated cgroup parent")
    require(
        not common.is_within(output_path, mount_root)
        and not common.is_within(scratch_parent_path, mount_root),
        "performance persistent paths cannot be inside cgroupfs",
    )
    mountinfo_path = Path("/proc/self/mountinfo")
    common.filesystem_type(output_path.parent, mountinfo_path)
    common.filesystem_type(scratch_parent_path, mountinfo_path)
    allocator_correctness.clean_tree(source_tree)
    frozen = common.stable_candidates(system_root, mimalloc_root, source_tree)
    for arm in allocator_performance.ARMS:
        candidate_root = Path(frozen[arm]["root"])
        require(
            not common.is_within(output_path, candidate_root)
            and not common.is_within(scratch_parent_path, candidate_root),
            "performance persistent paths cannot be inside sealed candidates",
        )
    parent = allocator_cgroup.DelegatedParent.open(str(mount_root), delegated_parent)
    configuration = cgroup_config(cpus, mems)
    authority = common.capture_environment(parent, cpus)
    require(
        allocator_pressure.environment_preconditions(authority)
        and authority["architecture"] == "x86_64",
        "production performance environment preconditions are absent",
    )
    common.verify_parent(parent, [])
    pressure_start_raw = allocator_performance.pressure()
    require(
        all(isinstance(item, str) for item in pressure_start_raw.values()),
        "production pressure start capture is incomplete",
    )
    pressure_start = {
        name: item for name, item in pressure_start_raw.items() if isinstance(item, str)
    }
    require(
        allocator_performance.pressure_full_avg10(pressure_start["io"])
        <= allocator_performance.LOCAL_MAXIMUM_IO_FULL_AVG10,
        "production I/O full pressure exceeds the 10% preflight bound",
    )
    environment = production_environment(authority, pressure_start)

    staging: Path | None = None
    scratch: Path | None = None
    nonce: str | None = None
    published = False
    try:
        staging = allocator_performance.new_staging(output_path)
        scratch = Path(
            tempfile.mkdtemp(
                prefix=".allocator-performance-cgroup-scratch.",
                dir=scratch_parent_path,
            )
        ).resolve(strict=True)
        nonce = secrets.token_hex(8)
        require(
            allocator_cgroup.NONCE.fullmatch(nonce) is not None,
            "performance run nonce differs",
        )
        for ordinal in [-1, *range(pairs)]:
            order = (
                allocator_performance.ARMS
                if ordinal == -1 or ordinal % 2 == 0
                else tuple(reversed(allocator_performance.ARMS))
            )
            for arm in order:
                common.verify_parent(parent, [])
                common.stable_environment(parent, cpus, authority)
                common.stable_candidates(
                    system_root, mimalloc_root, source_tree, expected=frozen
                )
                require(
                    allocator_performance.available_bytes(scratch)
                    >= SAMPLE_STORAGE_GUARD_BYTES,
                    "production performance capacity guard rejected sample",
                )
                leaf = parent.create_leaf(
                    nonce, arm, sample_component(ordinal), configuration
                )
                common.verify_parent(parent, [leaf])
                sample_parent = scratch / (
                    "warmup" if ordinal == -1 else f"sample-{ordinal:02}"
                )
                sample_parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                sample_root = sample_parent / arm
                sample = execute_sample(
                    arm=arm,
                    candidate=frozen[arm],
                    source_tree=source_tree,
                    ordinal=ordinal,
                    root=sample_root,
                    port=sample_port(base_port, ordinal, arm),
                    leaf=leaf,
                )
                common.stable_candidates(
                    system_root, mimalloc_root, source_tree, expected=frozen
                )
                common.stable_environment(parent, cpus, authority)
                common.verify_parent(parent, [leaf])
                relative = (
                    Path("warmup") / f"{arm}.json"
                    if ordinal == -1
                    else Path("samples") / f"{ordinal:02}" / f"{arm}.json"
                )
                allocator_performance.write_sample(staging / relative, sample)
                common.remove_owned_tree(
                    sample_root, sample_parent, arm, exact_name=True
                )
                sample_parent.rmdir()
                leaf.remove_empty()
                common.verify_parent(parent, [])
        common.stable_candidates(
            system_root, mimalloc_root, source_tree, expected=frozen
        )
        common.stable_environment(parent, cpus, authority)
        common.verify_parent(parent, [])
        complete_environment(environment)
        manifest = allocator_performance.finalize(
            system_root=system_root,
            mimalloc_root=mimalloc_root,
            source_tree=source_tree,
            mode="production-certification",
            staging=str(staging),
            output=str(output_path),
            pairs=pairs,
            environment=environment,
        )
        verified = allocator_performance.verify(str(output_path), live_candidates=True)
        require(
            verified["schema"] == allocator_performance.SCHEMA
            and verified["mode"] == "production-certification"
            and verified["source_tree"] == source_tree
            and verified["pairs"] == pairs,
            "final production performance verification differs",
        )
        common.remove_owned_tree(
            scratch,
            scratch_parent_path,
            ".allocator-performance-cgroup-scratch.",
        )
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
                f"allocator performance failed staging preserved: {staging}",
                file=sys.stderr,
            )
        elif output_path.exists():
            print(
                "allocator performance failed published evidence preserved: "
                f"{output_path}",
                file=sys.stderr,
            )
        else:
            print(
                "allocator performance failed before staging creation",
                file=sys.stderr,
            )
        if scratch is not None:
            print(
                f"allocator performance failed scratch preserved: {scratch}",
                file=sys.stderr,
            )
        if retained_leaves:
            print(
                "allocator performance failed leaves preserved: "
                + ",".join(retained_leaves),
                file=sys.stderr,
            )
        raise
    finally:
        if published:
            require(
                staging is not None and not staging.exists(),
                "published performance staging unexpectedly remains",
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
    root.add_argument("--pairs", type=int, required=True)
    root.add_argument("--base-port", type=int, default=18700)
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
            pairs=arguments.pairs,
            base_port=arguments.base_port,
        )
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
        return 0
    except (
        RunnerError,
        common.RunnerError,
        allocator_cgroup.CgroupError,
        allocator_correctness.CorrectnessError,
        allocator_performance.PerformanceError,
        allocator_pressure.PressureError,
        workload.WorkloadError,
        OSError,
        subprocess.SubprocessError,
    ) as error:
        print(f"allocator performance cgroup runner failed: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
