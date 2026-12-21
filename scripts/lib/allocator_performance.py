#!/usr/bin/env python3
"""Strict paired runtime-performance evidence for sealed musl allocators."""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import platform
import shutil
import stat
import subprocess
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any

import allocator_cgroup
import allocator_correctness
import allocator_pressure

SCHEMA = "cognivium.musl-allocator-performance-evidence.v1"
SAMPLE_SCHEMA = "cognivium.musl-allocator-performance-sample.v1"
MODES = ("local-characterization", "production-certification")
ARMS = ("system", "mimalloc")
MINIMUM_CERTIFICATION_PAIRS = 30
BOOTSTRAP_REPLICATES = 2000
BOOTSTRAP_SEED = 0x752EADE3AE79ABC1
MASK64 = (1 << 64) - 1
LOCAL_MAXIMUM_IO_FULL_AVG10 = 10.0
PRODUCTION_MEMORY_MAX_BYTES = 2 * 1024**3
PRODUCTION_MEMORY_HIGH_BYTES = 1536 * 1024**2
PRODUCTION_PIDS_MAX = 64
PRODUCT_LAUNCH_ROLES = (
    "daemon-identity",
    "mcp-identity",
    "daemon",
    "mcp",
    "checkpoint",
    "verify",
    "reopen-daemon",
)
LIVE_PRODUCT_ROLES = ("daemon", "mcp", "reopen-daemon")
CGROUP_PEAK_SPEC = {
    "direction": "lower",
    "regression_limit": 0.10,
    "target": False,
}

METRICS: dict[str, dict[str, Any]] = {
    "mixed_throughput_milli": {
        "direction": "higher",
        "regression_limit": 0.03,
        "target": True,
    },
    "mixed_p95_ns": {
        "direction": "lower",
        "regression_limit": 0.03,
        "target": True,
    },
    "mixed_p99_ns": {
        "direction": "lower",
        "regression_limit": 0.05,
        "target": False,
    },
    "mcp_throughput_milli": {
        "direction": "higher",
        "regression_limit": 0.03,
        "target": True,
    },
    "mcp_p95_ns": {
        "direction": "lower",
        "regression_limit": 0.03,
        "target": True,
    },
    "mcp_p99_ns": {
        "direction": "lower",
        "regression_limit": 0.05,
        "target": False,
    },
    "checkpoint_ns": {
        "direction": "lower",
        "regression_limit": 0.03,
        "target": False,
    },
    "reopen_ready_ns": {
        "direction": "lower",
        "regression_limit": 0.03,
        "target": False,
    },
    "daemon_peak_rss_bytes": {
        "direction": "lower",
        "regression_limit": 0.10,
        "target": False,
    },
    "mcp_peak_rss_bytes": {
        "direction": "lower",
        "regression_limit": 0.10,
        "target": False,
    },
}


class PerformanceError(RuntimeError):
    """The performance evidence contract was not satisfied."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise PerformanceError(message)


def canonical_json(value: Any) -> bytes:
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode()


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while block := source.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def uint(value: Any, *, positive: bool = False) -> int:
    require(
        isinstance(value, int) and not isinstance(value, bool),
        "expected unsigned integer",
    )
    require(value > 0 if positive else value >= 0, "unsigned integer is out of range")
    require(value <= (1 << 64) - 1, "unsigned integer exceeds u64")
    return value


def finite(value: Any) -> float:
    require(
        isinstance(value, (int, float)) and not isinstance(value, bool),
        "expected finite number",
    )
    number = float(value)
    require(math.isfinite(number), "number is not finite")
    return number


def exact_fields(value: dict[str, Any], expected: set[str], label: str) -> None:
    require(set(value) == expected, f"{label} fields differ")


def nearest_rank(ordered: list[int], percentile: int) -> int:
    require(ordered, "distribution is empty")
    require(1 <= percentile <= 100, "percentile is out of range")
    return ordered[(len(ordered) * percentile + 99) // 100 - 1]


def distribution(values: list[int]) -> dict[str, Any]:
    require(values, "distribution is empty")
    samples = [uint(value, positive=True) for value in values]
    ordered = sorted(samples)
    return {
        "samples": samples,
        "minimum": ordered[0],
        "p50": nearest_rank(ordered, 50),
        "p95": nearest_rank(ordered, 95),
        "p99": nearest_rank(ordered, 99),
        "maximum": ordered[-1],
    }


def paired_interval(reference: list[int], candidate: list[int]) -> dict[str, Any]:
    require(
        len(reference) == len(candidate) and reference,
        "paired vectors differ or are empty",
    )
    old = [uint(value, positive=True) for value in reference]
    new = [uint(value, positive=True) for value in candidate]
    differences = [right / left - 1.0 for left, right in zip(old, new, strict=True)]
    seed = BOOTSTRAP_SEED
    draws: list[float] = []
    for _ in range(BOOTSTRAP_REPLICATES):
        total = 0.0
        for _ in differences:
            seed ^= (seed << 13) & MASK64
            seed ^= seed >> 7
            seed ^= (seed << 17) & MASK64
            total += differences[seed % len(differences)]
        draws.append(total / len(differences))
    draws.sort()
    mean = sum(differences) / len(differences)
    return {
        "mean_relative_change": mean,
        "median_relative_change": sorted(differences)[(len(differences) - 1) // 2],
        "lower": draws[49],
        "upper": draws[1949],
        "replicates": BOOTSTRAP_REPLICATES,
        "seed": BOOTSTRAP_SEED,
    }


def configured_observation(
    spec: dict[str, Any], reference: list[int], candidate: list[int]
) -> dict[str, Any]:
    interval = paired_interval(reference, candidate)
    if spec["direction"] == "higher":
        improvement = (
            interval["mean_relative_change"] >= 0.10 and interval["lower"] > 0.0
        )
        regression_pass = interval["lower"] >= -spec["regression_limit"]
    else:
        improvement = (
            interval["mean_relative_change"] <= -0.10 and interval["upper"] < 0.0
        )
        regression_pass = interval["upper"] <= spec["regression_limit"]
    return {
        "direction": spec["direction"],
        "regression_limit": spec["regression_limit"],
        "target": spec["target"],
        "system": distribution(reference),
        "mimalloc": distribution(candidate),
        "paired_relative_change": interval,
        "target_improvement_observed": improvement if spec["target"] else False,
        "regression_threshold_observed": regression_pass,
    }


def metric_observation(
    name: str, reference: list[int], candidate: list[int]
) -> dict[str, Any]:
    return configured_observation(METRICS[name], reference, candidate)


def sample_metrics(sample: dict[str, Any]) -> dict[str, int]:
    exact_fields(
        sample,
        {
            "schema",
            "arm",
            "ordinal",
            "warmup",
            "source_tree",
            "artifact_sha256",
            "oracle",
            "metrics",
            "resources",
            "cgroup",
        },
        "sample",
    )
    require(sample["schema"] == SAMPLE_SCHEMA, "sample schema differs")
    require(sample["arm"] in ARMS, "sample arm differs")
    ordinal = sample["ordinal"]
    require(
        isinstance(ordinal, int) and not isinstance(ordinal, bool) and ordinal >= -1,
        "sample ordinal differs",
    )
    require(isinstance(sample["warmup"], bool), "sample warmup flag differs")
    require(sample["warmup"] == (ordinal == -1), "sample warmup ordinal differs")
    require(
        isinstance(sample["source_tree"], str)
        and allocator_correctness.TREE.fullmatch(sample["source_tree"]) is not None,
        "sample source tree differs",
    )
    hashes = sample["artifact_sha256"]
    require(isinstance(hashes, dict), "sample artifact hashes differ")
    exact_fields(hashes, {"cogniviumd", "cognivium-mcp"}, "sample artifact hashes")
    require(
        all(
            isinstance(value, str) and allocator_correctness.DIGEST.fullmatch(value)
            for value in hashes.values()
        ),
        "sample artifact digest differs",
    )
    require(
        isinstance(sample["oracle"], dict) and sample["oracle"],
        "sample oracle is empty",
    )
    metrics = sample["metrics"]
    require(isinstance(metrics, dict), "sample metrics differ")
    exact_fields(metrics, set(METRICS), "sample metrics")
    parsed = {name: uint(value, positive=True) for name, value in metrics.items()}
    resources = sample["resources"]
    require(isinstance(resources, dict), "sample resources differ")
    exact_fields(resources, {"daemon", "mcp"}, "sample resources")
    for process in resources.values():
        validate_process_resources(process)
    cgroup = sample["cgroup"]
    require(cgroup is None or isinstance(cgroup, dict), "sample cgroup differs")
    return parsed


def validate_process_resources(value: dict[str, Any]) -> None:
    require(isinstance(value, dict), "process resources differ")
    expected = {
        "samples",
        "peak_rss_bytes",
        "high_water_bytes",
        "user_ticks",
        "system_ticks",
        "voluntary_context_switches",
        "nonvoluntary_context_switches",
        "minor_faults",
        "major_faults",
        "read_bytes",
        "write_bytes",
        "read_calls",
        "write_calls",
    }
    exact_fields(value, expected, "process resources")
    for name, item in value.items():
        uint(item, positive=name in {"samples", "peak_rss_bytes", "high_water_bytes"})
    require(
        value["high_water_bytes"] >= value["peak_rss_bytes"],
        "process high-water is below sampled RSS",
    )


def validate_cgroup(value: dict[str, Any]) -> int:
    require(isinstance(value, dict), "cgroup sample differs")
    exact_fields(
        value,
        {
            "config",
            "before",
            "after",
            "delta",
            "occupancy",
            "memberships",
            "launch_roles",
        },
        "cgroup sample",
    )
    try:
        configuration = allocator_pressure.config(value["config"])
        before = allocator_pressure.snapshot(value["before"])
        after = allocator_pressure.snapshot(value["after"])
        delta = allocator_pressure.validate_delta(before, after, value["delta"])
        allocator_pressure.snapshot_matches(before, configuration, "performance before")
        allocator_pressure.snapshot_matches(after, configuration, "performance after")
    except (allocator_pressure.PressureError, allocator_cgroup.CgroupError) as error:
        raise PerformanceError(f"invalid performance cgroup sample: {error}") from error
    require(
        configuration.memory_max_bytes == PRODUCTION_MEMORY_MAX_BYTES
        and configuration.memory_high_bytes == PRODUCTION_MEMORY_HIGH_BYTES
        and configuration.pids_max == PRODUCTION_PIDS_MAX,
        "performance cgroup limits differ",
    )
    require(
        before.memory_current_bytes == 0
        and before.memory_peak_bytes == 0
        and before.pids_current == 0
        and before.cgroup_events["populated"] == 0
        and all(item == 0 for item in before.memory_events.values())
        and all(item == 0 for item in before.pids_events.values()),
        "performance cgroup initial state differs",
    )
    require(
        after.memory_peak_bytes > 0
        and after.pids_current == 0
        and after.cgroup_events["populated"] == 0,
        "performance cgroup final state differs",
    )
    require(
        allocator_pressure.quiet(delta),
        "performance cgroup reported a limit or OOM event",
    )

    occupancy = value["occupancy"]
    require(isinstance(occupancy, dict), "performance cgroup occupancy differs")
    exact_fields(
        occupancy,
        {"before_procs", "before_threads", "after_procs", "after_threads"},
        "performance cgroup occupancy",
    )
    require(
        all(occupancy[name] == [] for name in occupancy),
        "performance cgroup retained a process or thread",
    )

    memberships = value["memberships"]
    require(isinstance(memberships, dict), "performance cgroup memberships differ")
    exact_fields(
        memberships,
        {"driver_before", "driver_after", "leaf", *LIVE_PRODUCT_ROLES},
        "performance cgroup memberships",
    )
    try:
        parsed_memberships = {
            name: allocator_pressure.cgroup_membership(item)
            for name, item in memberships.items()
        }
    except allocator_pressure.PressureError as error:
        raise PerformanceError(f"invalid performance membership: {error}") from error
    leaf = parsed_memberships["leaf"]
    require(
        parsed_memberships["driver_before"] == parsed_memberships["driver_after"],
        "performance driver cgroup membership changed",
    )
    require(
        parsed_memberships["driver_before"] != leaf
        and all(parsed_memberships[role] == leaf for role in LIVE_PRODUCT_ROLES),
        "performance product cgroup membership differs",
    )
    launch_roles = value["launch_roles"]
    require(
        isinstance(launch_roles, list) and tuple(launch_roles) == PRODUCT_LAUNCH_ROLES,
        "performance product launch roles differ",
    )
    return after.memory_peak_bytes


def validate_pressure_capture(value: Any, label: str) -> None:
    require(isinstance(value, dict), f"{label} pressure capture differs")
    exact_fields(value, {"cpu", "io", "memory"}, f"{label} pressure capture")
    for name, item in value.items():
        require(
            isinstance(item, str)
            and item
            and len(item.encode("utf-8")) <= 64 * 1024
            and "\x00" not in item,
            f"{label} {name} pressure report differs",
        )
    pressure_full_avg10(value["io"])
    pressure_full_avg10(value["memory"])


def validate_load_average(value: Any, label: str) -> None:
    require(
        isinstance(value, list) and len(value) == 3, f"{label} load average differs"
    )
    require(all(finite(item) >= 0.0 for item in value), f"{label} load average differs")


def production_environment(value: dict[str, Any]) -> dict[str, Any]:
    require(isinstance(value, dict), "production performance environment differs")
    exact_fields(
        value,
        {
            "cgroup_authority",
            "load_average_start",
            "load_average_end",
            "pressure_start",
            "pressure_end",
        },
        "production performance environment",
    )
    authority = value["cgroup_authority"]
    try:
        eligible = allocator_pressure.environment_preconditions(authority)
    except allocator_pressure.PressureError as error:
        raise PerformanceError(
            f"invalid production cgroup authority: {error}"
        ) from error
    require(eligible, "production performance environment preconditions are absent")
    require(
        authority["architecture"] == "x86_64",
        "production performance architecture is not native x86-64",
    )
    validate_load_average(value["load_average_start"], "start")
    validate_load_average(value["load_average_end"], "end")
    validate_pressure_capture(value["pressure_start"], "start")
    validate_pressure_capture(value["pressure_end"], "end")
    return authority


def bind_production_samples(
    samples: list[dict[str, Any]], environment: dict[str, Any]
) -> None:
    authority = production_environment(environment)
    try:
        mount = allocator_pressure.canonical_path(
            authority["cgroup_mount"], exists=False
        )
        parent = allocator_pressure.canonical_path(
            authority["delegated_parent"], exists=False
        )
        relative_parent = parent.relative_to(mount)
        delegated_membership = allocator_cgroup.mounted_membership(
            authority["cgroup_filesystem_root"], relative_parent
        )
        parent_cpus = set(allocator_cgroup.cpu_list(authority["parent_cpus_effective"]))
        parent_mems = set(allocator_cgroup.cpu_list(authority["parent_mems_effective"]))
    except (
        ValueError,
        allocator_cgroup.CgroupError,
        allocator_pressure.PressureError,
    ) as error:
        raise PerformanceError(
            f"invalid delegated performance environment: {error}"
        ) from error
    leaves: set[str] = set()
    configurations: set[tuple[Any, ...]] = set()
    for sample in samples:
        cgroup = sample["cgroup"]
        require(
            isinstance(cgroup, dict), "production performance cgroup sample is absent"
        )
        validate_cgroup(cgroup)
        memberships = cgroup["memberships"]
        require(
            memberships["driver_before"] == authority["driver_cgroup"],
            "performance driver membership differs from environment",
        )
        leaf = PurePosixPath(memberships["leaf"])
        require(
            str(leaf.parent) == delegated_membership,
            "performance leaf is not a direct delegated child",
        )
        require(str(leaf) not in leaves, "performance samples reused a cgroup leaf")
        leaves.add(str(leaf))
        parsed = allocator_pressure.config(cgroup["config"])
        try:
            cpus = set(allocator_cgroup.cpu_list(parsed.cpus))
            mems = set(allocator_cgroup.cpu_list(parsed.mems))
        except allocator_cgroup.CgroupError as error:
            raise PerformanceError(
                f"invalid performance sample cpuset: {error}"
            ) from error
        require(
            cpus <= parent_cpus and mems <= parent_mems,
            "performance sample cpuset is outside delegated parent",
        )
        configurations.add(
            (
                parsed.cpus,
                parsed.mems,
                parsed.memory_max_bytes,
                parsed.memory_high_bytes,
                parsed.pids_max,
            )
        )
    require(len(leaves) == len(samples), "performance cgroup leaf count differs")
    require(
        len(configurations) == 1,
        "performance samples do not share one fixed cgroup configuration",
    )


def summarize(
    mode: str,
    pairs: list[dict[str, dict[str, Any]]],
) -> dict[str, Any]:
    require(mode in MODES, "performance mode differs")
    require(pairs, "performance pairs are empty")
    vectors = {name: {arm: [] for arm in ARMS} for name in METRICS}
    cgroup_peaks = {arm: [] for arm in ARMS}
    for expected_ordinal, pair in enumerate(pairs):
        require(set(pair) == set(ARMS), "pair arms differ")
        system = pair["system"]
        mimalloc = pair["mimalloc"]
        system_metrics = sample_metrics(system)
        mimalloc_metrics = sample_metrics(mimalloc)
        require(
            system["arm"] == "system" and mimalloc["arm"] == "mimalloc",
            "pair sample arm differs",
        )
        require(
            system["ordinal"] == mimalloc["ordinal"] == expected_ordinal,
            "pair ordinal differs",
        )
        require(
            not system["warmup"] and not mimalloc["warmup"],
            "warmup entered measured pairs",
        )
        require(
            system["source_tree"] == mimalloc["source_tree"], "pair source tree differs"
        )
        require(system["oracle"] == mimalloc["oracle"], "pair oracle differs")
        for name in METRICS:
            vectors[name]["system"].append(system_metrics[name])
            vectors[name]["mimalloc"].append(mimalloc_metrics[name])
        if mode == "production-certification":
            require(
                system["cgroup"] is not None and mimalloc["cgroup"] is not None,
                "certification cgroup sample is absent",
            )
            cgroup_peaks["system"].append(validate_cgroup(system["cgroup"]))
            cgroup_peaks["mimalloc"].append(validate_cgroup(mimalloc["cgroup"]))
        else:
            require(
                system["cgroup"] is None and mimalloc["cgroup"] is None,
                "local performance sample must not claim cgroup evidence",
            )

    observations = {
        name: metric_observation(name, values["system"], values["mimalloc"])
        for name, values in vectors.items()
    }
    target = any(
        value["target_improvement_observed"] for value in observations.values()
    )
    regressions = all(
        value["regression_threshold_observed"] for value in observations.values()
    )
    cgroup_peak_observation = None
    if mode == "production-certification":
        cgroup_peak_observation = configured_observation(
            CGROUP_PEAK_SPEC,
            cgroup_peaks["system"],
            cgroup_peaks["mimalloc"],
        )
        regressions = (
            regressions and cgroup_peak_observation["regression_threshold_observed"]
        )
    enough = len(pairs) >= MINIMUM_CERTIFICATION_PAIRS
    certification_preconditions = mode == "production-certification" and enough
    activation_pass = certification_preconditions and target and regressions
    result = {
        "pairs": len(pairs),
        "bootstrap_replicates": BOOTSTRAP_REPLICATES,
        "threshold_observation": {
            "target_improvement": target,
            "all_regressions_within_limits": regressions,
        },
        "metrics": observations,
        "certification_preconditions": certification_preconditions,
        "activation_eligible": mode == "production-certification" and enough,
        "activation_pass": activation_pass,
    }
    if cgroup_peak_observation is not None:
        result["cgroup_memory_peak"] = cgroup_peak_observation
    return result


def read_sample(path: Path) -> dict[str, Any]:
    require(
        path.is_file() and not path.is_symlink(),
        f"sample is not a regular file: {path}",
    )
    require(
        path.stat().st_size <= 16 * 1024 * 1024, f"sample exceeds size bound: {path}"
    )
    try:
        value = json.loads(path.read_bytes())
    except (OSError, json.JSONDecodeError) as error:
        raise PerformanceError(f"cannot decode sample {path}: {error}") from error
    require(isinstance(value, dict), "sample root differs")
    sample_metrics(value)
    return value


def expected_sample_paths(root: Path, pairs: int) -> list[Path]:
    paths = [root / "warmup" / f"{arm}.json" for arm in ARMS]
    for ordinal in range(pairs):
        paths.extend(root / "samples" / f"{ordinal:02}" / f"{arm}.json" for arm in ARMS)
    return paths


def expected_directories(pairs: int) -> set[str]:
    return {
        "warmup",
        "samples",
        *(f"samples/{ordinal:02}" for ordinal in range(pairs)),
    }


def validate_staging_closure(root: Path, pairs: int, *, manifest: bool) -> None:
    require(
        root.is_dir() and not root.is_symlink(),
        "performance staging root differs",
    )
    expected_files = {
        path.relative_to(root).as_posix() for path in expected_sample_paths(root, pairs)
    }
    if manifest:
        expected_files.add("manifest.json")
    actual_files = set()
    actual_directories = set()
    for path in root.rglob("*"):
        metadata = path.lstat()
        require(
            not stat.S_ISLNK(metadata.st_mode), "performance staging contains a link"
        )
        relative = path.relative_to(root).as_posix()
        if stat.S_ISDIR(metadata.st_mode):
            actual_directories.add(relative)
        elif stat.S_ISREG(metadata.st_mode):
            require(
                metadata.st_nlink == 1,
                "performance staging file has multiple links",
            )
            actual_files.add(relative)
        else:
            raise PerformanceError("performance staging contains unsupported file type")
    require(
        actual_directories == expected_directories(pairs),
        "performance staging directories differ",
    )
    require(actual_files == expected_files, "performance staging files differ")


def candidate_snapshot(record: dict[str, Any]) -> dict[str, Any]:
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


def file_inventory(root: Path, files: list[Path]) -> list[dict[str, Any]]:
    inventory = []
    for path in sorted(files):
        require(
            path.is_file() and not path.is_symlink(), f"evidence file differs: {path}"
        )
        relative = path.relative_to(root).as_posix()
        inventory.append(
            {"path": relative, "size": path.stat().st_size, "sha256": sha256(path)}
        )
    return inventory


def finalize(
    *,
    system_root: str,
    mimalloc_root: str,
    source_tree: str,
    mode: str,
    staging: str,
    output: str,
    pairs: int,
    environment: dict[str, Any],
) -> dict[str, Any]:
    require(mode in MODES, "performance mode differs")
    require(pairs >= 1, "performance pair count is empty")
    staging_path = Path(staging).resolve(strict=True)
    output_path = Path(output).resolve(strict=False)
    require(
        staging_path.is_dir() and not staging_path.is_symlink(),
        "staging directory differs",
    )
    require(
        not output_path.exists() and not output_path.is_symlink(),
        "output already exists",
    )
    require(
        staging_path.parent == output_path.parent,
        "performance staging and output parents differ",
    )
    if mode == "production-certification":
        require(
            pairs >= MINIMUM_CERTIFICATION_PAIRS,
            "production performance pair count is below certification minimum",
        )
    candidates = allocator_correctness.candidates(
        system_root, mimalloc_root, source_tree
    )
    validate_staging_closure(staging_path, pairs, manifest=False)
    sample_paths = expected_sample_paths(staging_path, pairs)
    warmups = {
        arm: read_sample(staging_path / "warmup" / f"{arm}.json") for arm in ARMS
    }
    require(
        all(
            sample["ordinal"] == -1 and sample["warmup"] and sample["arm"] == arm
            for arm, sample in warmups.items()
        ),
        "warmup sample differs",
    )
    require(
        warmups["system"]["oracle"] == warmups["mimalloc"]["oracle"],
        "warmup oracle differs",
    )
    measured = []
    for ordinal in range(pairs):
        pair = {
            arm: read_sample(staging_path / "samples" / f"{ordinal:02}" / f"{arm}.json")
            for arm in ARMS
        }
        require(
            all(
                sample["arm"] == arm and sample["ordinal"] == ordinal
                for arm, sample in pair.items()
            ),
            "measured sample path identity differs",
        )
        measured.append(pair)
    all_samples = [
        *warmups.values(),
        *(item for pair in measured for item in pair.values()),
    ]
    for sample in all_samples:
        arm = sample["arm"]
        require(
            sample["source_tree"] == source_tree,
            "sample source tree differs from candidate",
        )
        expected = {
            name: artifact["sha256"]
            for name, artifact in candidates[arm]["artifacts"].items()
        }
        require(
            sample["artifact_sha256"] == expected,
            "sample artifact digest differs from candidate",
        )
    summary = summarize(mode, measured)
    require(
        isinstance(environment, dict) and environment, "environment evidence is empty"
    )
    if mode == "local-characterization":
        require(
            environment.get("host_exclusive") is False,
            "local host must be marked non-exclusive",
        )
        require(
            environment.get("cgroup_sample_available") is False,
            "local cgroup absence must be explicit",
        )
        require(
            summary["activation_eligible"] is False,
            "local evidence became activation eligible",
        )
        require(
            all(sample["cgroup"] is None for sample in all_samples),
            "local evidence contains a cgroup claim",
        )
    else:
        bind_production_samples(all_samples, environment)
    manifest = {
        "schema": SCHEMA,
        "mode": mode,
        "source_tree": source_tree,
        "order": "even=system,mimalloc;odd=mimalloc,system",
        "warmup_pairs": 1,
        "measured_pairs": pairs,
        "candidates": {arm: candidate_snapshot(candidates[arm]) for arm in ARMS},
        "environment": environment,
        "summary": summary,
        "files": file_inventory(staging_path, sample_paths),
    }
    manifest_path = staging_path / "manifest.json"
    with manifest_path.open("xb") as target:
        target.write(canonical_json(manifest))
        target.flush()
        os.fsync(target.fileno())
    validate_staging_closure(staging_path, pairs, manifest=True)
    require(
        {
            arm: candidate_snapshot(value)
            for arm, value in allocator_correctness.candidates(
                system_root, mimalloc_root, source_tree
            ).items()
        }
        == manifest["candidates"],
        "performance candidates changed during publication",
    )
    try:
        allocator_pressure.publish_readonly(staging_path, output_path)
    except allocator_pressure.PressureError as error:
        raise PerformanceError(
            f"cannot publish performance evidence: {error}"
        ) from error
    verify(str(output_path))
    return manifest


def verify(root: str, *, live_candidates: bool = False) -> dict[str, Any]:
    evidence = Path(root).resolve(strict=True)
    require(evidence.is_dir() and not evidence.is_symlink(), "evidence root differs")
    require(
        stat.S_IMODE(evidence.stat().st_mode) == 0o555, "evidence root is not readonly"
    )
    manifest_path = evidence / "manifest.json"
    require(
        manifest_path.is_file() and not manifest_path.is_symlink(),
        "evidence manifest differs",
    )
    require(
        stat.S_IMODE(manifest_path.stat().st_mode) == 0o444,
        "evidence manifest is not readonly",
    )
    require(
        manifest_path.stat().st_nlink == 1
        and manifest_path.stat().st_size <= 16 * 1024 * 1024,
        "evidence manifest metadata differs",
    )
    try:
        manifest = json.loads(manifest_path.read_bytes())
    except (OSError, json.JSONDecodeError) as error:
        raise PerformanceError(f"cannot decode evidence manifest: {error}") from error
    require(isinstance(manifest, dict), "evidence manifest root differs")
    exact_fields(
        manifest,
        {
            "schema",
            "mode",
            "source_tree",
            "order",
            "warmup_pairs",
            "measured_pairs",
            "candidates",
            "environment",
            "summary",
            "files",
        },
        "evidence manifest",
    )
    require(manifest["schema"] == SCHEMA, "evidence schema differs")
    require(manifest["mode"] in MODES, "evidence mode differs")
    require(
        manifest["order"] == "even=system,mimalloc;odd=mimalloc,system",
        "performance sample order differs",
    )
    require(
        isinstance(manifest["source_tree"], str)
        and allocator_correctness.TREE.fullmatch(manifest["source_tree"]) is not None,
        "performance source tree differs",
    )
    try:
        allocator_pressure.validate_candidate_snapshots(
            manifest["candidates"], manifest["source_tree"]
        )
    except allocator_pressure.PressureError as error:
        raise PerformanceError(f"invalid performance candidates: {error}") from error
    pairs = uint(manifest["measured_pairs"], positive=True)
    require(manifest["warmup_pairs"] == 1, "warmup pair count differs")
    expected_paths = {
        path.relative_to(evidence).as_posix()
        for path in expected_sample_paths(evidence, pairs)
    }
    inventory = manifest["files"]
    require(isinstance(inventory, list), "evidence inventory differs")
    seen: set[str] = set()
    for item in inventory:
        require(isinstance(item, dict), "evidence inventory entry differs")
        exact_fields(item, {"path", "size", "sha256"}, "evidence inventory entry")
        relative = item["path"]
        require(
            isinstance(relative, str)
            and relative in expected_paths
            and relative not in seen,
            "evidence inventory path differs",
        )
        seen.add(relative)
        path = evidence / relative
        require(
            path.is_file() and not path.is_symlink(),
            f"evidence file differs: {relative}",
        )
        require(
            path.stat().st_nlink == 1, f"evidence file has multiple links: {relative}"
        )
        require(
            stat.S_IMODE(path.stat().st_mode) == 0o444,
            f"evidence file is not readonly: {relative}",
        )
        require(
            path.stat().st_size == item["size"] and sha256(path) == item["sha256"],
            f"evidence digest differs: {relative}",
        )
    require(seen == expected_paths, "evidence inventory is incomplete")
    actual_paths = set()
    actual_directories = set()
    for path in evidence.rglob("*"):
        metadata = path.lstat()
        require(not stat.S_ISLNK(metadata.st_mode), "evidence contains a link")
        if stat.S_ISDIR(metadata.st_mode):
            require(
                stat.S_IMODE(metadata.st_mode) == 0o555,
                "evidence directory is not readonly",
            )
            actual_directories.add(path.relative_to(evidence).as_posix())
        elif stat.S_ISREG(metadata.st_mode):
            require(metadata.st_nlink == 1, "evidence file has multiple links")
            actual_paths.add(path.relative_to(evidence).as_posix())
        else:
            raise PerformanceError("evidence contains an unsupported file type")
    require(
        actual_paths == expected_paths | {"manifest.json"},
        "evidence contains missing or extra files",
    )
    require(
        actual_directories == expected_directories(pairs),
        "evidence contains missing or extra directories",
    )
    warmups = {arm: read_sample(evidence / "warmup" / f"{arm}.json") for arm in ARMS}
    require(
        all(
            sample["arm"] == arm and sample["ordinal"] == -1 and sample["warmup"]
            for arm, sample in warmups.items()
        ),
        "warmup sample path identity differs",
    )
    require(
        warmups["system"]["oracle"] == warmups["mimalloc"]["oracle"],
        "warmup oracle differs",
    )
    measured = []
    for ordinal in range(pairs):
        pair = {
            arm: read_sample(evidence / "samples" / f"{ordinal:02}" / f"{arm}.json")
            for arm in ARMS
        }
        require(
            all(
                sample["arm"] == arm and sample["ordinal"] == ordinal
                for arm, sample in pair.items()
            ),
            "measured sample path identity differs",
        )
        measured.append(pair)
    require(
        summarize(manifest["mode"], measured) == manifest["summary"],
        "performance summary differs",
    )
    all_samples = [
        *warmups.values(),
        *(item for pair in measured for item in pair.values()),
    ]
    if manifest["mode"] == "local-characterization":
        environment = manifest["environment"]
        require(
            isinstance(environment, dict)
            and environment.get("host_exclusive") is False
            and environment.get("cgroup_sample_available") is False,
            "local performance environment differs",
        )
        require(
            all(sample["cgroup"] is None for sample in all_samples),
            "local evidence contains a cgroup claim",
        )
    else:
        require(
            pairs >= MINIMUM_CERTIFICATION_PAIRS,
            "production performance pair count is below certification minimum",
        )
        bind_production_samples(all_samples, manifest["environment"])
    if live_candidates:
        candidate_values = manifest["candidates"]
        require(
            isinstance(candidate_values, dict) and set(candidate_values) == set(ARMS),
            "candidate records differ",
        )
        actual = allocator_correctness.candidates(
            candidate_values["system"]["root"],
            candidate_values["mimalloc"]["root"],
            manifest["source_tree"],
        )
        require(
            {arm: candidate_snapshot(actual[arm]) for arm in ARMS} == candidate_values,
            "live candidates differ",
        )
    return {
        "schema": SCHEMA,
        "mode": manifest["mode"],
        "source_tree": manifest["source_tree"],
        "pairs": pairs,
        "activation_eligible": manifest["summary"]["activation_eligible"],
        "activation_pass": manifest["summary"]["activation_pass"],
    }


def new_staging(output: Path) -> Path:
    require(output.is_absolute(), "output path must be absolute")
    parent = output.parent.resolve(strict=True)
    require(parent.is_dir() and not parent.is_symlink(), "output parent differs")
    require(not output.exists() and not output.is_symlink(), "output already exists")
    return Path(
        tempfile.mkdtemp(prefix=f".{output.name}.staging.", dir=parent)
    ).resolve()


def remove_private_tree(path: Path, parent: Path) -> None:
    resolved_parent = parent.resolve(strict=True)
    resolved = path.resolve(strict=True)
    require(
        resolved.parent == resolved_parent and resolved != resolved_parent,
        "cleanup path escaped parent",
    )
    require(not path.is_symlink(), "cleanup path is a link")
    shutil.rmtree(path)


def command_output(arguments: list[str], maximum: int = 1024 * 1024) -> str:
    try:
        result = subprocess.run(
            arguments,
            check=True,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as error:
        raise PerformanceError(
            f"environment command failed: {arguments[0]}: {error}"
        ) from error
    require(
        not result.stderr and len(result.stdout) <= maximum,
        f"environment command output differs: {arguments[0]}",
    )
    return result.stdout.decode().strip()


def small_text(path: Path, maximum: int = 64 * 1024) -> str:
    require(
        path.is_file() and not path.is_symlink(), f"environment file differs: {path}"
    )
    data = path.read_bytes()
    require(len(data) <= maximum, f"environment file exceeds bound: {path}")
    return data.decode().strip()


def pressure() -> dict[str, str | None]:
    result: dict[str, str | None] = {}
    for name in ("cpu", "io", "memory"):
        path = Path("/proc/pressure") / name
        result[name] = small_text(path) if path.is_file() else None
    return result


def pressure_full_avg10(text: str) -> float:
    lines = text.splitlines()
    require(len(lines) == 2, "pressure report line count differs")
    full = lines[1].split()
    require(full and full[0] == "full", "pressure full line differs")
    fields = {
        name: value for name, value in (field.split("=", 1) for field in full[1:])
    }
    require(
        set(fields) == {"avg10", "avg60", "avg300", "total"},
        "pressure full fields differ",
    )
    value = finite(float(fields["avg10"]))
    require(0.0 <= value <= 100.0, "pressure full avg10 is out of range")
    return value


def host_environment() -> dict[str, Any]:
    version = small_text(Path("/proc/version"))
    cgroup_mount = command_output(
        ["findmnt", "-T", "/sys/fs/cgroup", "-n", "-o", "SOURCE,FSTYPE,TARGET,OPTIONS"]
    )
    workspace_mount = command_output(
        ["findmnt", "-T", ".", "-n", "-o", "SOURCE,FSTYPE,TARGET,OPTIONS"]
    )
    cgroup_peak = Path("/sys/fs/cgroup/memory.peak")
    cgroup_available = cgroup_peak.is_file() and os.access(cgroup_peak, os.R_OK)
    return {
        "architecture": platform.machine(),
        "kernel": command_output(["uname", "-a"]),
        "cpu": command_output(["lscpu"]),
        "cpu_count": os.cpu_count(),
        "virtualization": "wsl2" if "microsoft" in version.lower() else "not-wsl2",
        "workspace_mount": workspace_mount,
        "cgroup_mount": cgroup_mount,
        "cgroup_membership": small_text(Path("/proc/self/cgroup")),
        "cgroup_sample_available": cgroup_available,
        "host_exclusive": False,
        "load_average_start": list(os.getloadavg()),
        "pressure_start": pressure(),
    }


def available_bytes(path: Path) -> int:
    value = os.statvfs(path)
    return value.f_bavail * value.f_frsize


def write_sample(path: Path, value: dict[str, Any]) -> None:
    require(
        not path.exists() and not path.is_symlink(),
        f"sample output already exists: {path}",
    )
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with path.open("xb") as output:
        output.write(canonical_json(value))
        output.flush()
        os.fsync(output.fileno())


def run(
    *,
    system_root: str,
    mimalloc_root: str,
    source_tree: str,
    output: str,
    scratch_parent: str,
    pairs: int,
    base_port: int,
    mode: str,
) -> dict[str, Any]:
    require(mode in MODES, "performance mode differs")
    require(
        mode == "local-characterization",
        "production cgroup certification is not implemented",
    )
    require(1 <= pairs <= 100, "performance pair count is out of range")
    require(1024 <= base_port <= 65000, "performance base port is out of range")
    allocator_correctness.clean_tree(source_tree)
    candidate_pair = allocator_correctness.candidates(
        system_root, mimalloc_root, source_tree
    )
    output_path = Path(output)
    require(output_path.is_absolute(), "performance output must be absolute")
    scratch_base = Path(scratch_parent).resolve(strict=True)
    require(
        scratch_base.is_dir() and not scratch_base.is_symlink(),
        "scratch parent differs",
    )
    environment = host_environment()
    require(
        environment["cgroup_sample_available"] is False,
        "local mode requires explicit cgroup absence",
    )
    pressure_start = environment.get("pressure_start")
    require(isinstance(pressure_start, dict), "local pressure preflight is absent")
    io_pressure = pressure_start.get("io")
    require(isinstance(io_pressure, str), "local I/O pressure preflight is absent")
    require(
        pressure_full_avg10(io_pressure) <= LOCAL_MAXIMUM_IO_FULL_AVG10,
        "local I/O full pressure exceeds the 10% preflight bound",
    )
    staging = new_staging(output_path)
    scratch = Path(
        tempfile.mkdtemp(prefix=".allocator-performance-scratch.", dir=scratch_base)
    ).resolve()
    succeeded = False
    try:
        import musl_allocator_workload

        for ordinal in [-1, *range(pairs)]:
            order = ARMS if ordinal == -1 or ordinal % 2 == 0 else tuple(reversed(ARMS))
            for position, arm in enumerate(order):
                require(
                    available_bytes(scratch) >= 8 * 1024**3,
                    "performance capacity guard rejected sample",
                )
                candidate_pair = allocator_correctness.candidates(
                    system_root, mimalloc_root, source_tree
                )
                sample_root = (
                    scratch
                    / ("warmup" if ordinal == -1 else f"sample-{ordinal:02}")
                    / arm
                )
                sample_root.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                sample = musl_allocator_workload.run_sample(
                    arm=arm,
                    candidate=candidate_pair[arm],
                    source_tree=source_tree,
                    ordinal=ordinal,
                    root=sample_root,
                    port=base_port + position,
                )
                relative = (
                    Path("warmup") / f"{arm}.json"
                    if ordinal == -1
                    else Path("samples") / f"{ordinal:02}" / f"{arm}.json"
                )
                write_sample(staging / relative, sample)
        environment["load_average_end"] = list(os.getloadavg())
        environment["pressure_end"] = pressure()
        manifest = finalize(
            system_root=system_root,
            mimalloc_root=mimalloc_root,
            source_tree=source_tree,
            mode=mode,
            staging=str(staging),
            output=output,
            pairs=pairs,
            environment=environment,
        )
        allocator_correctness.candidates(system_root, mimalloc_root, source_tree)
        remove_private_tree(scratch, scratch_base)
        succeeded = True
        return manifest
    except Exception as error:
        raise PerformanceError(
            f"{error}; failed staging preserved: {staging}; failed scratch preserved: {scratch}"
        ) from error
    finally:
        if succeeded:
            require(
                not scratch.exists(), "successful performance scratch was not removed"
            )


def cli() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    verify_command = commands.add_parser("verify")
    verify_command.add_argument("--root", required=True)
    verify_command.add_argument("--live-candidates", action="store_true")
    run_command = commands.add_parser("run")
    run_command.add_argument("--system-root", required=True)
    run_command.add_argument("--mimalloc-root", required=True)
    run_command.add_argument("--source-tree", required=True)
    run_command.add_argument("--output", required=True)
    run_command.add_argument("--scratch-parent", required=True)
    run_command.add_argument("--pairs", type=int, required=True)
    run_command.add_argument("--base-port", type=int, required=True)
    run_command.add_argument("--mode", choices=MODES, required=True)
    return parser


def main() -> None:
    arguments = cli().parse_args()
    if arguments.command == "verify":
        print(
            json.dumps(
                verify(arguments.root, live_candidates=arguments.live_candidates),
                sort_keys=True,
            )
        )
    elif arguments.command == "run":
        result = run(
            system_root=arguments.system_root,
            mimalloc_root=arguments.mimalloc_root,
            source_tree=arguments.source_tree,
            output=arguments.output,
            scratch_parent=arguments.scratch_parent,
            pairs=arguments.pairs,
            base_port=arguments.base_port,
            mode=arguments.mode,
        )
        print(
            "MUSL ALLOCATOR PERFORMANCE PASS: "
            f"mode={result['mode']} pairs={result['measured_pairs']} output={arguments.output}"
        )


if __name__ == "__main__":
    main()
