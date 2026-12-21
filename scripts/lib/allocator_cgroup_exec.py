#!/usr/bin/env python3
"""Enter one configured allocator cgroup leaf before execve."""

from __future__ import annotations

import argparse
import os
import stat
import sys
from pathlib import Path

import allocator_cgroup


def executable(path: str) -> Path:
    candidate = Path(path)
    allocator_cgroup.require(
        candidate.is_absolute(), "product binary path must be absolute"
    )
    allocator_cgroup.require(
        not any(character in path for character in "\n\r\t"),
        "product binary path must be single-line",
    )
    try:
        resolved = candidate.resolve(strict=True)
        metadata = candidate.lstat()
    except OSError as error:
        raise allocator_cgroup.CgroupError(
            f"cannot resolve product binary: {path}: {error}"
        ) from error
    allocator_cgroup.require(
        candidate == resolved, "product binary path must already be canonical"
    )
    allocator_cgroup.require(
        not stat.S_ISLNK(metadata.st_mode)
        and stat.S_ISREG(metadata.st_mode)
        and metadata.st_mode & 0o111 != 0,
        "product binary is not an executable regular file",
    )
    return candidate


def expected_membership(
    mount_root: Path, leaf: Path, filesystem_root: str = "/"
) -> str:
    try:
        relative = leaf.relative_to(mount_root)
    except ValueError as error:
        raise allocator_cgroup.CgroupError(
            "cgroup leaf is outside mount root"
        ) from error
    allocator_cgroup.require(
        len(relative.parts) >= 2, "cgroup leaf must be below a delegated parent"
    )
    return allocator_cgroup.mounted_membership(filesystem_root, relative)


def validate_leaf(
    mount_root: str,
    leaf: str,
    *,
    allow_populated: bool = False,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
) -> tuple[Path, Path, str]:
    allocator_cgroup.require(
        isinstance(allow_populated, bool), "populated-leaf policy differs"
    )
    root = allocator_cgroup.canonical_directory(mount_root)
    target = allocator_cgroup.canonical_directory(leaf)
    allocator_cgroup.require(
        allocator_cgroup.LEAF_NAME.fullmatch(target.name) is not None,
        "cgroup leaf name differs",
    )
    expected_membership(root, target)
    record = allocator_cgroup.mount_for_path(
        allocator_cgroup.read_text(
            mountinfo_path, maximum=allocator_cgroup.MAX_TEXT_BYTES
        ),
        target,
    )
    allocator_cgroup.require(
        record.filesystem == "cgroup2" and record.mount_point == root,
        "cgroup leaf is not on expected cgroup2 mount",
    )
    allocator_cgroup.require(
        "rw" in record.options or "rw" in record.super_options,
        "cgroup2 mount is not writable",
    )
    membership = expected_membership(root, target, record.root)
    allocator_cgroup.require(
        allocator_cgroup.read_text(target / "cgroup.type").strip() == "domain",
        "cgroup leaf is not a domain cgroup",
    )
    allocator_cgroup.require(
        not [
            entry.name
            for entry in os.scandir(target)
            if entry.is_dir(follow_symlinks=False)
        ],
        "cgroup leaf contains child cgroups",
    )
    processes = allocator_cgroup.pid_list(
        allocator_cgroup.read_text(target / "cgroup.procs")
    )
    threads = allocator_cgroup.pid_list(
        allocator_cgroup.read_text(target / "cgroup.threads")
    )
    if not allow_populated:
        allocator_cgroup.require(
            not processes, "cgroup leaf already contains processes"
        )
        allocator_cgroup.require(not threads, "cgroup leaf already contains threads")
    events = allocator_cgroup.key_values(
        allocator_cgroup.read_text(target / "cgroup.events"),
        required=allocator_cgroup.REQUIRED_CGROUP_EVENTS,
    )
    allocator_cgroup.require(
        events["populated"] == (1 if processes or threads else 0),
        "cgroup populated state differs from membership",
    )
    allocator_cgroup.require(
        allocator_cgroup.scalar(target / "memory.oom.group") == 1,
        "cgroup OOM group is not enabled",
    )
    allocator_cgroup.require(
        allocator_cgroup.scalar(target / "memory.swap.max") == 0,
        "cgroup swap is not disabled",
    )
    memory_max = allocator_cgroup.scalar(target / "memory.max", allow_max=True)
    memory_high = allocator_cgroup.scalar(target / "memory.high", allow_max=True)
    pids_max = allocator_cgroup.scalar(target / "pids.max", allow_max=True)
    allocator_cgroup.require(
        isinstance(memory_max, int)
        and isinstance(memory_high, int)
        and 0 < memory_high < memory_max,
        "cgroup memory limits differ",
    )
    allocator_cgroup.require(
        isinstance(pids_max, int) and 16 <= pids_max <= 4096,
        "cgroup pids limit differs",
    )
    allocator_cgroup.cpu_list(
        allocator_cgroup.read_text(target / "cpuset.cpus.effective")
    )
    allocator_cgroup.cpu_list(
        allocator_cgroup.read_text(target / "cpuset.mems.effective")
    )
    return root, target, membership


def launch(
    mount_root: str,
    leaf: str,
    binary: str,
    arguments: list[str],
    *,
    allow_populated: bool = False,
    mountinfo_path: Path = Path("/proc/self/mountinfo"),
    proc_root: Path = Path("/proc"),
) -> None:
    _, target, membership = validate_leaf(
        mount_root,
        leaf,
        allow_populated=allow_populated,
        mountinfo_path=mountinfo_path,
    )
    product = executable(binary)
    allocator_cgroup.require(
        all(
            isinstance(argument, str) and "\x00" not in argument
            for argument in arguments
        ),
        "product argument differs",
    )
    pid = os.getpid()
    allocator_cgroup.write_text(target / "cgroup.procs", f"{pid}\n")
    allocator_cgroup.require(
        allocator_cgroup.process_membership(pid, proc_root=proc_root) == membership,
        "launcher did not enter expected cgroup leaf",
    )
    allocator_cgroup.require(
        pid
        in allocator_cgroup.pid_list(
            allocator_cgroup.read_text(target / "cgroup.procs")
        ),
        "launcher PID is absent from cgroup leaf",
    )
    try:
        os.execve(str(product), [str(product), *arguments], dict(os.environ))
    except OSError as error:
        raise allocator_cgroup.CgroupError(
            f"cannot exec sealed product binary: {error}"
        ) from error
    raise allocator_cgroup.CgroupError("execve unexpectedly returned")


def cli() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mount-root", required=True)
    parser.add_argument("--leaf", required=True)
    parser.add_argument("--binary", required=True)
    parser.add_argument("--allow-populated", action="store_true")
    parser.add_argument("arguments", nargs=argparse.REMAINDER)
    return parser


def main() -> None:
    arguments = cli().parse_args()
    product_arguments = arguments.arguments
    if product_arguments[:1] == ["--"]:
        product_arguments = product_arguments[1:]
    try:
        launch(
            arguments.mount_root,
            arguments.leaf,
            arguments.binary,
            product_arguments,
            allow_populated=arguments.allow_populated,
        )
    except allocator_cgroup.CgroupError as error:
        print(f"allocator cgroup launch rejected: {error}", file=sys.stderr)
        raise SystemExit(2) from error


if __name__ == "__main__":
    main()
