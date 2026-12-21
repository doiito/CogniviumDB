#!/usr/bin/env python3
"""Strict cgroup v2 authority for allocator resource evidence."""

from __future__ import annotations

import dataclasses
import math
import os
import re
import stat
import time
from pathlib import Path
from pathlib import PurePosixPath
from typing import Any

DEFAULT_TEXT_BYTES = 256 * 1024
MAX_TEXT_BYTES = 2 * 1024 * 1024
U64_MAX = (1 << 64) - 1
MAX_CPUSET_ITEMS = 1 << 20
REQUIRED_CONTROLLERS = frozenset({"cpuset", "memory", "pids"})
REQUIRED_MEMORY_EVENTS = frozenset(
    {"low", "high", "max", "oom", "oom_kill", "oom_group_kill"}
)
REQUIRED_MEMORY_STAT = frozenset({"anon", "file", "kernel", "slab"})
REQUIRED_PIDS_EVENTS = frozenset({"max"})
REQUIRED_CGROUP_EVENTS = frozenset({"populated", "frozen"})
NAME = re.compile(r"[a-z][a-z0-9_-]{0,31}")
KEY = re.compile(r"[a-z][a-z0-9_.-]{0,63}")
NONCE = re.compile(r"[0-9a-f]{16}")
LEAF_NAME = re.compile(
    r"cognivium-[0-9a-f]{16}-[a-z][a-z0-9_-]{0,31}-[a-z][a-z0-9_-]{0,31}"
)
PSI_AVERAGE = re.compile(r"(?:0|[1-9][0-9]*)\.[0-9]{2}")


class CgroupError(RuntimeError):
    """The delegated cgroup contract was not satisfied."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise CgroupError(message)


def _directory(path: Path) -> os.stat_result:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise CgroupError(f"cannot stat cgroup directory: {path}: {error}") from error
    require(
        not stat.S_ISLNK(metadata.st_mode) and stat.S_ISDIR(metadata.st_mode),
        f"not a cgroup directory: {path}",
    )
    return metadata


def canonical_directory(path: str) -> Path:
    candidate = Path(path)
    require(candidate.is_absolute(), "cgroup path must be absolute")
    require(
        not any(character in path for character in "\n\r\t"),
        "cgroup path must be single-line",
    )
    try:
        resolved = candidate.resolve(strict=True)
    except OSError as error:
        raise CgroupError(f"cannot resolve cgroup path: {path}: {error}") from error
    require(candidate == resolved, f"cgroup path must already be canonical: {path}")
    _directory(candidate)
    return candidate


def _regular(path: Path) -> os.stat_result:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise CgroupError(f"cannot stat cgroup file: {path}: {error}") from error
    require(
        not stat.S_ISLNK(metadata.st_mode) and stat.S_ISREG(metadata.st_mode),
        f"not a cgroup file: {path}",
    )
    return metadata


def read_text(path: Path, maximum: int = DEFAULT_TEXT_BYTES) -> str:
    require(0 < maximum <= MAX_TEXT_BYTES, "cgroup read bound differs")
    _regular(path)
    descriptor = -1
    try:
        descriptor = os.open(
            path, os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
        )
        chunks = []
        total = 0
        while True:
            block = os.read(descriptor, min(16 * 1024, maximum + 1 - total))
            if not block:
                break
            chunks.append(block)
            total += len(block)
            require(total <= maximum, f"cgroup file exceeds bound: {path}")
    except OSError as error:
        raise CgroupError(f"cannot read cgroup file: {path}: {error}") from error
    finally:
        if descriptor >= 0:
            os.close(descriptor)
    try:
        return b"".join(chunks).decode("ascii")
    except UnicodeDecodeError as error:
        raise CgroupError(f"cgroup file is not ASCII: {path}") from error


def write_text(path: Path, value: str) -> None:
    require(value and len(value) <= 4096, "cgroup write value differs")
    require(value.isascii() and "\x00" not in value, "cgroup write value is not ASCII")
    _regular(path)
    data = value.encode("ascii")
    descriptor = -1
    try:
        descriptor = os.open(
            path,
            os.O_WRONLY | os.O_TRUNC | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0),
        )
        written = 0
        while written < len(data):
            count = os.write(descriptor, data[written:])
            require(count > 0, f"zero-byte cgroup write: {path}")
            written += count
    except OSError as error:
        raise CgroupError(f"cannot write cgroup file: {path}: {error}") from error
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def write_and_verify(path: Path, value: str) -> None:
    write_text(path, value + "\n")
    require(
        read_text(path).strip() == value,
        f"cgroup control readback differs: {path.name}",
    )


def unsigned(text: str, *, allow_max: bool = False) -> int | str:
    value = text.strip()
    if allow_max and value == "max":
        return value
    require(
        value and value.isascii() and value.isdecimal(),
        "cgroup scalar is not unsigned decimal",
    )
    parsed = int(value)
    require(parsed <= U64_MAX, "cgroup scalar exceeds u64")
    return parsed


def scalar(path: Path, *, allow_max: bool = False) -> int | str:
    return unsigned(read_text(path), allow_max=allow_max)


def key_values(text: str, *, required: frozenset[str] = frozenset()) -> dict[str, int]:
    result: dict[str, int] = {}
    lines = text.splitlines()
    require(lines, "cgroup key/value report is empty")
    for line in lines:
        fields = line.split()
        require(
            len(fields) == 2 and KEY.fullmatch(fields[0]) is not None,
            "cgroup key/value line differs",
        )
        require(fields[0] not in result, f"duplicate cgroup key: {fields[0]}")
        value = unsigned(fields[1])
        require(isinstance(value, int), "cgroup counter cannot be max")
        result[fields[0]] = value
    require(
        required <= result.keys(),
        f"cgroup report lacks required keys: {sorted(required - result.keys())}",
    )
    return result


def controller_list(text: str) -> frozenset[str]:
    fields = text.split()
    require(
        all(KEY.fullmatch(field) is not None for field in fields),
        "cgroup controller name differs",
    )
    require(len(fields) == len(set(fields)), "duplicate cgroup controller")
    return frozenset(fields)


def pid_list(text: str) -> tuple[int, ...]:
    result = []
    for line in text.splitlines():
        value = unsigned(line)
        require(isinstance(value, int) and value > 0, "cgroup PID differs")
        result.append(value)
    require(len(result) == len(set(result)), "duplicate cgroup PID")
    return tuple(result)


def cpu_list(text: str) -> tuple[int, ...]:
    value = text.strip()
    require(value and value.isascii(), "cpuset list is empty")
    result: list[int] = []
    for component in value.split(","):
        require(
            component and component == component.strip(), "cpuset component differs"
        )
        bounds = component.split("-")
        require(
            len(bounds) in {1, 2} and all(bound.isdecimal() for bound in bounds),
            "cpuset range differs",
        )
        start = int(bounds[0])
        end = int(bounds[-1])
        require(0 <= start <= end <= (1 << 31) - 1, "cpuset value is out of range")
        require(
            end - start + 1 <= MAX_CPUSET_ITEMS - len(result),
            "cpuset expands beyond its item bound",
        )
        result.extend(range(start, end + 1))
    require(result == sorted(set(result)), "cpuset list is not canonical and disjoint")
    require(format_cpu_list(tuple(result)) == value, "cpuset list is not canonical")
    return tuple(result)


def format_cpu_list(values: tuple[int, ...]) -> str:
    require(values and list(values) == sorted(set(values)), "CPU values differ")
    ranges = []
    start = previous = values[0]
    for value in values[1:]:
        if value == previous + 1:
            previous = value
            continue
        ranges.append(str(start) if start == previous else f"{start}-{previous}")
        start = previous = value
    ranges.append(str(start) if start == previous else f"{start}-{previous}")
    return ",".join(ranges)


def _unescape_mount(value: str) -> str:
    def replace(match: re.Match[str]) -> str:
        return chr(int(match.group(1), 8))

    return re.sub(r"\\([0-7]{3})", replace, value)


@dataclasses.dataclass(frozen=True)
class MountRecord:
    root: str
    mount_point: Path
    filesystem: str
    options: tuple[str, ...]
    super_options: tuple[str, ...]


def mount_for_path(mountinfo: str, target: Path) -> MountRecord:
    matches = []
    for line in mountinfo.splitlines():
        halves = line.split(" - ")
        require(len(halves) == 2, "mountinfo separator differs")
        left = halves[0].split()
        right = halves[1].split()
        require(len(left) >= 6 and len(right) >= 3, "mountinfo record is truncated")
        mount_point = Path(_unescape_mount(left[4]))
        try:
            target.relative_to(mount_point)
        except ValueError:
            continue
        matches.append(
            MountRecord(
                root=_unescape_mount(left[3]),
                mount_point=mount_point,
                filesystem=right[0],
                options=tuple(left[5].split(",")),
                super_options=tuple(right[2].split(",")),
            )
        )
    require(matches, f"no mountinfo record covers cgroup path: {target}")
    return max(matches, key=lambda item: len(item.mount_point.parts))


def mounted_membership(filesystem_root: str, relative: Path) -> str:
    root = PurePosixPath(filesystem_root)
    require(
        root.is_absolute()
        and str(root) == filesystem_root
        and "//" not in filesystem_root
        and all(component not in {"", ".", ".."} for component in root.parts[1:]),
        "cgroup mount filesystem root differs",
    )
    require(
        relative.parts
        and all(component not in {"", ".", ".."} for component in relative.parts),
        "cgroup membership relative path differs",
    )
    return str(root.joinpath(*relative.parts))


def pressure(text: str) -> dict[str, dict[str, int | float]]:
    result: dict[str, dict[str, int | float]] = {}
    for line in text.splitlines():
        fields = line.split()
        require(
            len(fields) == 5 and fields[0] in {"some", "full"},
            "cgroup pressure line differs",
        )
        require(fields[0] not in result, "duplicate cgroup pressure class")
        values: dict[str, int | float] = {}
        for field in fields[1:]:
            parts = field.split("=", 1)
            require(
                len(parts) == 2 and parts[0] in {"avg10", "avg60", "avg300", "total"},
                "pressure field differs",
            )
            require(parts[0] not in values, "duplicate pressure field")
            if parts[0] == "total":
                parsed = unsigned(parts[1])
                require(isinstance(parsed, int), "pressure total differs")
                values[parts[0]] = parsed
            else:
                require(
                    PSI_AVERAGE.fullmatch(parts[1]) is not None,
                    "pressure average is not canonical",
                )
                try:
                    parsed_float = float(parts[1])
                except ValueError as error:
                    raise CgroupError("pressure average differs") from error
                require(
                    math.isfinite(parsed_float) and 0.0 <= parsed_float <= 100.0,
                    "pressure average is out of range",
                )
                values[parts[0]] = parsed_float
        require(
            set(values) == {"avg10", "avg60", "avg300", "total"},
            "pressure fields differ",
        )
        result[fields[0]] = values
    require(set(result) == {"some", "full"}, "pressure classes differ")
    return result


@dataclasses.dataclass(frozen=True)
class CgroupConfig:
    cpus: str
    mems: str
    memory_max_bytes: int
    memory_high_bytes: int
    pids_max: int

    def validated(self) -> "CgroupConfig":
        cpu_list(self.cpus)
        cpu_list(self.mems)
        require(
            128 * 1024 * 1024 <= self.memory_max_bytes <= U64_MAX,
            "memory.max is out of range",
        )
        require(
            0 < self.memory_high_bytes < self.memory_max_bytes,
            "memory.high must be below memory.max",
        )
        require(16 <= self.pids_max <= 4096, "pids.max is out of range")
        return self


@dataclasses.dataclass(frozen=True)
class CgroupSnapshot:
    monotonic_ns: int
    memory_current_bytes: int
    memory_peak_bytes: int
    memory_max_bytes: int
    memory_high_bytes: int
    memory_swap_max_bytes: int
    memory_stat: dict[str, int]
    memory_events: dict[str, int]
    memory_pressure: dict[str, dict[str, int | float]]
    pids_current: int
    pids_max: int
    pids_events: dict[str, int]
    cgroup_events: dict[str, int]
    cpus_effective: str
    mems_effective: str

    def evidence(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class SnapshotDelta:
    memory_events: dict[str, int]
    pids_events: dict[str, int]
    memory_pressure_total: dict[str, int]

    def evidence(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


@dataclasses.dataclass(frozen=True)
class DelegatedParent:
    mount_root: Path
    membership_root: str
    path: Path
    cpus_effective: tuple[int, ...]
    mems_effective: tuple[int, ...]

    @classmethod
    def open(
        cls,
        mount_root: str,
        parent: str,
        *,
        mountinfo_path: Path = Path("/proc/self/mountinfo"),
    ) -> "DelegatedParent":
        root = canonical_directory(mount_root)
        delegated = canonical_directory(parent)
        require(delegated != root, "delegated parent cannot be the cgroup mount root")
        try:
            relative = delegated.relative_to(root)
        except ValueError as error:
            raise CgroupError("delegated parent is outside cgroup mount") from error
        require(relative.parts, "delegated parent relative path is empty")
        record = mount_for_path(
            read_text(mountinfo_path, maximum=2 * 1024 * 1024), delegated
        )
        require(
            record.filesystem == "cgroup2" and record.mount_point == root,
            "delegated parent is not on expected cgroup2 mount",
        )
        require(
            "rw" in record.options or "rw" in record.super_options,
            "cgroup2 mount is not writable",
        )
        require(
            _directory(delegated).st_mode & 0o222 != 0,
            "delegated parent has no write mode",
        )
        require(
            read_text(delegated / "cgroup.type").strip() == "domain",
            "delegated parent is not a domain cgroup",
        )
        controllers = controller_list(read_text(delegated / "cgroup.controllers"))
        enabled = controller_list(read_text(delegated / "cgroup.subtree_control"))
        require(
            REQUIRED_CONTROLLERS <= controllers,
            "delegated parent lacks required controllers",
        )
        require(
            REQUIRED_CONTROLLERS <= enabled,
            "delegated parent has not enabled required controllers",
        )
        require(
            not pid_list(read_text(delegated / "cgroup.procs")),
            "delegated parent contains processes",
        )
        require(
            not pid_list(read_text(delegated / "cgroup.threads")),
            "delegated parent contains threads",
        )
        require(
            not [
                entry.name
                for entry in os.scandir(delegated)
                if entry.is_dir(follow_symlinks=False)
            ],
            "delegated parent contains child cgroups",
        )
        mounted_membership(record.root, relative)
        return cls(
            mount_root=root,
            membership_root=record.root,
            path=delegated,
            cpus_effective=cpu_list(read_text(delegated / "cpuset.cpus.effective")),
            mems_effective=cpu_list(read_text(delegated / "cpuset.mems.effective")),
        )

    def create_leaf(
        self, nonce: str, arm: str, stage: str, config: CgroupConfig
    ) -> "CgroupLeaf":
        require(NONCE.fullmatch(nonce) is not None, "cgroup leaf nonce differs")
        require(
            NAME.fullmatch(arm) is not None and NAME.fullmatch(stage) is not None,
            "cgroup leaf component differs",
        )
        validated = config.validated()
        require(
            set(cpu_list(validated.cpus)) <= set(self.cpus_effective),
            "leaf cpuset exceeds delegated CPUs",
        )
        require(
            set(cpu_list(validated.mems)) <= set(self.mems_effective),
            "leaf cpuset exceeds delegated memory nodes",
        )
        name = f"cognivium-{nonce}-{arm}-{stage}"
        require(len(name) <= 127, "cgroup leaf name is too long")
        require(LEAF_NAME.fullmatch(name) is not None, "cgroup leaf name differs")
        path = self.path / name
        require(not os.path.lexists(path), "cgroup leaf already exists")
        _create_leaf_directory(path)
        leaf = CgroupLeaf(parent=self, path=path, name=name, config=validated)
        leaf._configure()
        return leaf


@dataclasses.dataclass(frozen=True)
class CgroupLeaf:
    parent: DelegatedParent
    path: Path
    name: str
    config: CgroupConfig

    def _configure(self) -> None:
        _directory(self.path)
        require(
            self.path.parent == self.parent.path and self.path.name == self.name,
            "cgroup leaf ownership differs",
        )
        require(
            not pid_list(read_text(self.path / "cgroup.procs")),
            "new cgroup leaf contains processes",
        )
        require(
            not pid_list(read_text(self.path / "cgroup.threads")),
            "new cgroup leaf contains threads",
        )
        write_and_verify(self.path / "cpuset.mems", self.config.mems)
        write_and_verify(self.path / "cpuset.cpus", self.config.cpus)
        write_and_verify(self.path / "memory.swap.max", "0")
        write_and_verify(self.path / "memory.max", str(self.config.memory_max_bytes))
        write_and_verify(self.path / "memory.high", str(self.config.memory_high_bytes))
        write_and_verify(self.path / "memory.oom.group", "1")
        write_and_verify(self.path / "pids.max", str(self.config.pids_max))
        require(
            read_text(self.path / "cpuset.cpus.effective").strip() == self.config.cpus,
            "effective CPU set differs",
        )
        require(
            read_text(self.path / "cpuset.mems.effective").strip() == self.config.mems,
            "effective memory-node set differs",
        )
        initial = self.snapshot()
        require(
            initial.memory_current_bytes == 0 and initial.memory_peak_bytes == 0,
            "new cgroup leaf has memory usage",
        )
        require(initial.pids_current == 0, "new cgroup leaf has PID usage")
        require(
            all(value == 0 for value in initial.memory_events.values()),
            "new cgroup leaf has memory events",
        )
        require(
            all(value == 0 for value in initial.pids_events.values()),
            "new cgroup leaf has PID events",
        )
        require(initial.cgroup_events["populated"] == 0, "new cgroup leaf is populated")

    def membership_path(self) -> str:
        relative = self.path.relative_to(self.parent.mount_root)
        return mounted_membership(self.parent.membership_root, relative)

    def attach_pid(self, pid: int, *, proc_root: Path = Path("/proc")) -> None:
        require(
            isinstance(pid, int) and not isinstance(pid, bool) and pid > 0,
            "PID differs",
        )
        write_text(self.path / "cgroup.procs", f"{pid}\n")
        self.verify_pid(pid, proc_root=proc_root)

    def verify_pid(self, pid: int, *, proc_root: Path = Path("/proc")) -> None:
        require(
            process_membership(pid, proc_root=proc_root) == self.membership_path(),
            "process cgroup membership differs",
        )
        require(
            pid in pid_list(read_text(self.path / "cgroup.procs")),
            "PID is absent from leaf cgroup.procs",
        )

    def snapshot(self) -> CgroupSnapshot:
        memory_current = scalar(self.path / "memory.current")
        memory_peak = scalar(self.path / "memory.peak")
        memory_max = scalar(self.path / "memory.max")
        memory_high = scalar(self.path / "memory.high")
        memory_swap = scalar(self.path / "memory.swap.max")
        pids_current = scalar(self.path / "pids.current")
        pids_max = scalar(self.path / "pids.max")
        values = (
            memory_current,
            memory_peak,
            memory_max,
            memory_high,
            memory_swap,
            pids_current,
            pids_max,
        )
        require(
            all(isinstance(value, int) for value in values),
            "configured cgroup limit unexpectedly became max",
        )
        require(memory_peak >= memory_current, "cgroup memory peak is below current")
        require(memory_max == self.config.memory_max_bytes, "cgroup memory.max drifted")
        require(
            memory_high == self.config.memory_high_bytes, "cgroup memory.high drifted"
        )
        require(memory_swap == 0, "cgroup swap limit drifted")
        require(
            pids_max == self.config.pids_max and pids_current <= pids_max,
            "cgroup pids limit drifted",
        )
        cpus = read_text(self.path / "cpuset.cpus.effective").strip()
        mems = read_text(self.path / "cpuset.mems.effective").strip()
        require(
            cpus == self.config.cpus and mems == self.config.mems,
            "effective cpuset drifted",
        )
        return CgroupSnapshot(
            monotonic_ns=time.monotonic_ns(),
            memory_current_bytes=memory_current,
            memory_peak_bytes=memory_peak,
            memory_max_bytes=memory_max,
            memory_high_bytes=memory_high,
            memory_swap_max_bytes=memory_swap,
            memory_stat=key_values(
                read_text(self.path / "memory.stat"), required=REQUIRED_MEMORY_STAT
            ),
            memory_events=key_values(
                read_text(self.path / "memory.events.local"),
                required=REQUIRED_MEMORY_EVENTS,
            ),
            memory_pressure=pressure(read_text(self.path / "memory.pressure")),
            pids_current=pids_current,
            pids_max=pids_max,
            pids_events=key_values(
                read_text(self.path / "pids.events"), required=REQUIRED_PIDS_EVENTS
            ),
            cgroup_events=key_values(
                read_text(self.path / "cgroup.events"), required=REQUIRED_CGROUP_EVENTS
            ),
            cpus_effective=cpus,
            mems_effective=mems,
        )

    def remove_empty(self) -> None:
        require(
            self.path.parent == self.parent.path
            and self.path.name == self.name
            and LEAF_NAME.fullmatch(self.name) is not None,
            "cgroup cleanup escaped parent",
        )
        _directory(self.path)
        require(
            not pid_list(read_text(self.path / "cgroup.procs")),
            "cannot remove populated cgroup leaf",
        )
        require(
            not pid_list(read_text(self.path / "cgroup.threads")),
            "cannot remove cgroup leaf with threads",
        )
        events = key_values(
            read_text(self.path / "cgroup.events"), required=REQUIRED_CGROUP_EVENTS
        )
        require(events["populated"] == 0, "cannot remove populated cgroup leaf")
        child_directories = [
            entry.name
            for entry in os.scandir(self.path)
            if entry.is_dir(follow_symlinks=False)
        ]
        require(not child_directories, "cannot remove cgroup leaf with child cgroups")
        _remove_leaf_directory(self.path)
        require(
            not os.path.lexists(self.path), "cgroup leaf still exists after cleanup"
        )


def process_membership(pid: int, *, proc_root: Path = Path("/proc")) -> str:
    require(
        isinstance(pid, int) and not isinstance(pid, bool) and pid > 0, "PID differs"
    )
    text = read_text(proc_root / str(pid) / "cgroup")
    lines = text.splitlines()
    require(len(lines) == 1, "process must have exactly one cgroup v2 membership")
    fields = lines[0].split(":", 2)
    require(
        len(fields) == 3 and fields[0] == "0" and fields[1] == "",
        "process is not in unified cgroup v2",
    )
    require(
        fields[2].startswith("/") and "//" not in fields[2],
        "process cgroup path differs",
    )
    require(
        all(component not in {"", ".", ".."} for component in fields[2].split("/")[1:]),
        "process cgroup path is invalid",
    )
    return fields[2]


def snapshot_delta(before: CgroupSnapshot, after: CgroupSnapshot) -> SnapshotDelta:
    require(
        after.monotonic_ns >= before.monotonic_ns, "cgroup snapshot clock regressed"
    )
    require(
        (
            before.memory_max_bytes,
            before.memory_high_bytes,
            before.memory_swap_max_bytes,
            before.pids_max,
            before.cpus_effective,
            before.mems_effective,
        )
        == (
            after.memory_max_bytes,
            after.memory_high_bytes,
            after.memory_swap_max_bytes,
            after.pids_max,
            after.cpus_effective,
            after.mems_effective,
        ),
        "cgroup configuration changed between snapshots",
    )
    require(
        after.memory_peak_bytes >= before.memory_peak_bytes,
        "cgroup memory peak regressed",
    )

    def counters(
        left: dict[str, int], right: dict[str, int], label: str
    ) -> dict[str, int]:
        require(set(left) == set(right), f"{label} counter keys changed")
        require(
            all(right[name] >= value for name, value in left.items()),
            f"{label} counter regressed",
        )
        return {name: right[name] - value for name, value in left.items()}

    require(
        set(before.memory_pressure) == set(after.memory_pressure),
        "memory pressure classes changed",
    )
    pressure_delta = {}
    for name in before.memory_pressure:
        left = before.memory_pressure[name]["total"]
        right = after.memory_pressure[name]["total"]
        require(
            isinstance(left, int) and isinstance(right, int) and right >= left,
            "memory pressure total regressed",
        )
        pressure_delta[name] = right - left
    return SnapshotDelta(
        memory_events=counters(
            before.memory_events, after.memory_events, "memory events"
        ),
        pids_events=counters(before.pids_events, after.pids_events, "pids events"),
        memory_pressure_total=pressure_delta,
    )


def _create_leaf_directory(path: Path) -> None:
    try:
        os.mkdir(path, 0o700)
    except OSError as error:
        raise CgroupError(f"cannot create cgroup leaf: {path}: {error}") from error


def _remove_leaf_directory(path: Path) -> None:
    try:
        os.rmdir(path)
    except OSError as error:
        raise CgroupError(f"cannot remove cgroup leaf: {path}: {error}") from error
