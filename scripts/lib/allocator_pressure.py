#!/usr/bin/env python3
"""Allocator cgroup resource-safety evidence and policy."""

from __future__ import annotations

import argparse
import ctypes
import dataclasses
import hashlib
import json
import math
import os
import re
import stat
from pathlib import Path, PurePosixPath
from typing import Any

import allocator_cgroup
import allocator_correctness

SCHEMA = "cognivium.musl-allocator-pressure-evidence.v1"
STAGE_SCHEMA = "cognivium.musl-allocator-pressure-stage.v1"
WORKLOAD_SCHEMA = "cognivium.musl-allocator-pressure-workload.v1"
WORKLOAD_PROFILE = "production-v1"
MODES = ("local-characterization", "production-certification")
ARMS = ("system", "mimalloc")
STAGES = ("admission", "idle-reclaim", "oom-recovery")
MINIMUM_IDLE_MILLISECONDS = 300_000
STABLE_IDLE_MILLISECONDS = 30_000
MINIMUM_BURST_BYTES = 64 * 1024 * 1024
ABSOLUTE_IDLE_ALLOWANCE_BYTES = 16 * 1024 * 1024
MAX_STAGE_BYTES = 16 * 1024 * 1024
MAX_MANIFEST_BYTES = 16 * 1024 * 1024
MAX_LOG_RECORDS = 16
MAX_LOG_BYTES = 64 * 1024 * 1024
DIGEST = re.compile(r"[0-9a-f]{64}")
LOG_NAME = re.compile(r"[a-z][a-z0-9_.-]{0,63}")
EXPECTED_DIRECTORIES = {"stages", "stages/system", "stages/mimalloc"}
AT_FDCWD = -100
RENAME_NOREPLACE = 1


class PressureError(RuntimeError):
    """The allocator pressure evidence contract was not satisfied."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise PressureError(message)


def canonical_json(value: Any) -> bytes:
    return (
        json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        + "\n"
    ).encode()


def exact_fields(value: dict[str, Any], expected: set[str], label: str) -> None:
    require(set(value) == expected, f"{label} fields differ")


def uint(value: Any, *, positive: bool = False) -> int:
    require(
        isinstance(value, int) and not isinstance(value, bool),
        "expected unsigned integer",
    )
    require(value > 0 if positive else value >= 0, "unsigned integer is out of range")
    require(value <= allocator_cgroup.U64_MAX, "unsigned integer exceeds u64")
    return value


def bounded_uint(value: Any, minimum: int, maximum: int, label: str) -> int:
    parsed = uint(value)
    require(minimum <= parsed <= maximum, f"{label} is out of range")
    return parsed


def canonical_path(value: str, *, exists: bool) -> Path:
    require(isinstance(value, str) and value, "pressure path differs")
    require(
        not any(character in value for character in "\x00\n\r\t"),
        "pressure path must be single-line",
    )
    candidate = Path(value)
    require(candidate.is_absolute(), "pressure path must be absolute")
    try:
        resolved = candidate.resolve(strict=exists)
    except OSError as error:
        raise PressureError(
            f"cannot resolve pressure path: {value}: {error}"
        ) from error
    require(candidate == resolved, f"pressure path must be canonical: {value}")
    return candidate


def cgroup_membership(value: Any) -> str:
    require(
        isinstance(value, str) and value.startswith("/"), "cgroup membership differs"
    )
    require(
        value == "/"
        or (
            "//" not in value
            and not value.endswith("/")
            and all(
                component not in {"", ".", ".."} for component in value.split("/")[1:]
            )
        ),
        "cgroup membership is not canonical",
    )
    require(
        value.isascii()
        and len(value.encode("utf-8")) <= 4096
        and not any(character in value for character in "\x00\n\r\t"),
        "cgroup membership exceeds bounds",
    )
    return value


def digest_file(path: Path) -> tuple[int, str]:
    require(
        path.is_file() and not path.is_symlink(), f"not a regular evidence file: {path}"
    )
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as source:
        while block := source.read(1024 * 1024):
            digest.update(block)
            size += len(block)
    return size, digest.hexdigest()


def config(value: dict[str, Any]) -> allocator_cgroup.CgroupConfig:
    require(isinstance(value, dict), "cgroup configuration differs")
    exact_fields(
        value,
        {
            "cpus",
            "mems",
            "memory_max_bytes",
            "memory_high_bytes",
            "pids_max",
            "swap_max_bytes",
            "oom_group",
        },
        "cgroup configuration",
    )
    require(value["swap_max_bytes"] == 0, "cgroup swap must be disabled")
    require(value["oom_group"] == 1, "cgroup OOM group must be enabled")
    require(
        isinstance(value["cpus"], str) and isinstance(value["mems"], str),
        "cgroup cpuset differs",
    )
    parsed = allocator_cgroup.CgroupConfig(
        cpus=value["cpus"],
        mems=value["mems"],
        memory_max_bytes=uint(value["memory_max_bytes"], positive=True),
        memory_high_bytes=uint(value["memory_high_bytes"], positive=True),
        pids_max=uint(value["pids_max"], positive=True),
    )
    try:
        return parsed.validated()
    except allocator_cgroup.CgroupError as error:
        raise PressureError(f"invalid cgroup configuration: {error}") from error


def pressure_values(value: Any) -> dict[str, dict[str, int | float]]:
    require(isinstance(value, dict), "snapshot memory pressure differs")
    require(set(value) == {"some", "full"}, "snapshot pressure classes differ")
    normalized: dict[str, dict[str, int | float]] = {}
    for name in ("some", "full"):
        fields = value[name]
        require(isinstance(fields, dict), "snapshot pressure class differs")
        exact_fields(fields, {"avg10", "avg60", "avg300", "total"}, "pressure class")
        parsed: dict[str, int | float] = {}
        for field in ("avg10", "avg60", "avg300"):
            item = fields[field]
            require(
                isinstance(item, (int, float)) and not isinstance(item, bool),
                "pressure average differs",
            )
            number = float(item)
            require(
                math.isfinite(number) and 0.0 <= number <= 100.0,
                "pressure average is out of range",
            )
            parsed[field] = number
        parsed["total"] = uint(fields["total"])
        normalized[name] = parsed
    return normalized


def snapshot(value: dict[str, Any]) -> allocator_cgroup.CgroupSnapshot:
    require(isinstance(value, dict), "cgroup snapshot differs")
    expected = {
        field.name for field in dataclasses.fields(allocator_cgroup.CgroupSnapshot)
    }
    exact_fields(value, expected, "cgroup snapshot")
    integer_fields = {
        "monotonic_ns",
        "memory_current_bytes",
        "memory_peak_bytes",
        "memory_max_bytes",
        "memory_high_bytes",
        "memory_swap_max_bytes",
        "pids_current",
        "pids_max",
    }
    for name in integer_fields:
        uint(
            value[name],
            positive=name
            in {"monotonic_ns", "memory_max_bytes", "memory_high_bytes", "pids_max"},
        )
    require(
        value["memory_peak_bytes"] >= value["memory_current_bytes"],
        "snapshot peak is below current",
    )
    require(value["memory_swap_max_bytes"] == 0, "snapshot swap limit differs")
    require(
        value["pids_current"] <= value["pids_max"], "snapshot pids usage exceeds limit"
    )
    try:
        for name, required in (
            ("memory_stat", allocator_cgroup.REQUIRED_MEMORY_STAT),
            ("memory_events", allocator_cgroup.REQUIRED_MEMORY_EVENTS),
            ("pids_events", allocator_cgroup.REQUIRED_PIDS_EVENTS),
            ("cgroup_events", allocator_cgroup.REQUIRED_CGROUP_EVENTS),
        ):
            require(isinstance(value[name], dict), f"snapshot {name} differs")
            allocator_cgroup.key_values(
                "".join(f"{key} {item}\n" for key, item in value[name].items()),
                required=required,
            )
        normalized_pressure = pressure_values(value["memory_pressure"])
    except allocator_cgroup.CgroupError as error:
        raise PressureError(f"invalid cgroup snapshot: {error}") from error
    require(
        isinstance(value["cpus_effective"], str)
        and isinstance(value["mems_effective"], str),
        "snapshot cpuset differs",
    )
    try:
        allocator_cgroup.cpu_list(value["cpus_effective"])
        allocator_cgroup.cpu_list(value["mems_effective"])
    except allocator_cgroup.CgroupError as error:
        raise PressureError(f"invalid snapshot cpuset: {error}") from error
    normalized = dict(value)
    normalized["memory_pressure"] = normalized_pressure
    return allocator_cgroup.CgroupSnapshot(**normalized)


def snapshot_matches(
    value: allocator_cgroup.CgroupSnapshot,
    configuration: allocator_cgroup.CgroupConfig,
    label: str,
) -> None:
    require(
        value.memory_max_bytes == configuration.memory_max_bytes
        and value.memory_high_bytes == configuration.memory_high_bytes
        and value.memory_swap_max_bytes == 0
        and value.pids_max == configuration.pids_max
        and value.cpus_effective == configuration.cpus
        and value.mems_effective == configuration.mems,
        f"{label} cgroup configuration differs from snapshot",
    )


def validate_memberships(value: Any, *, helper: bool = False) -> None:
    require(isinstance(value, dict), "stage cgroup memberships differ")
    expected = {"driver_before", "driver_after", "daemon"}
    if helper:
        expected.update({"helper", "recovery_daemon"})
    exact_fields(value, expected, "stage cgroup memberships")
    parsed = {name: cgroup_membership(item) for name, item in value.items()}
    require(
        parsed["driver_before"] == parsed["driver_after"],
        "driver cgroup membership changed",
    )
    require(
        parsed["driver_before"] != parsed["daemon"],
        "driver entered the product cgroup",
    )
    if helper:
        require(
            parsed["helper"] == parsed["daemon"],
            "OOM helper and daemon cgroup memberships differ",
        )
        require(
            parsed["recovery_daemon"] != parsed["daemon"]
            and parsed["recovery_daemon"] != parsed["driver_before"],
            "OOM recovery daemon cgroup membership differs",
        )


def delta(value: dict[str, Any]) -> allocator_cgroup.SnapshotDelta:
    require(isinstance(value, dict), "cgroup delta differs")
    expected = {
        field.name for field in dataclasses.fields(allocator_cgroup.SnapshotDelta)
    }
    exact_fields(value, expected, "cgroup delta")
    for name in expected:
        require(isinstance(value[name], dict), f"cgroup delta {name} differs")
        for item in value[name].values():
            uint(item)
    return allocator_cgroup.SnapshotDelta(**value)


def validate_delta(
    before: allocator_cgroup.CgroupSnapshot,
    after: allocator_cgroup.CgroupSnapshot,
    reported: dict[str, Any],
) -> allocator_cgroup.SnapshotDelta:
    try:
        actual = allocator_cgroup.snapshot_delta(before, after)
    except allocator_cgroup.CgroupError as error:
        raise PressureError(f"invalid cgroup snapshot delta: {error}") from error
    parsed = delta(reported)
    require(parsed == actual, "reported cgroup delta differs")
    return actual


def validate_logs(value: Any) -> None:
    require(
        isinstance(value, list) and 1 <= len(value) <= MAX_LOG_RECORDS,
        "stage logs differ",
    )
    names = set()
    for record in value:
        require(isinstance(record, dict), "stage log record differs")
        exact_fields(record, {"name", "size", "sha256"}, "stage log record")
        require(
            isinstance(record["name"], str) and LOG_NAME.fullmatch(record["name"]),
            "stage log name differs",
        )
        require(record["name"] not in names, "duplicate stage log name")
        names.add(record["name"])
        require(uint(record["size"]) <= MAX_LOG_BYTES, "stage log exceeds bound")
        require(
            isinstance(record["sha256"], str) and DIGEST.fullmatch(record["sha256"]),
            "stage log digest differs",
        )


def quiet(delta_value: allocator_cgroup.SnapshotDelta) -> bool:
    memory = delta_value.memory_events
    return (
        memory["max"] == 0
        and memory["oom"] == 0
        and memory["oom_kill"] == 0
        and memory["oom_group_kill"] == 0
        and delta_value.pids_events["max"] == 0
    )


def admission(stage: dict[str, Any]) -> dict[str, Any]:
    configuration = config(stage["cgroup_config"])
    measurement = stage["measurement"]
    require(isinstance(measurement, dict), "admission measurement differs")
    exact_fields(
        measurement,
        {"before", "after", "delta", "memberships"},
        "admission measurement",
    )
    validate_memberships(measurement["memberships"])
    before = snapshot(measurement["before"])
    after = snapshot(measurement["after"])
    observed = validate_delta(before, after, measurement["delta"])
    snapshot_matches(before, configuration, "admission")
    snapshot_matches(after, configuration, "admission")
    require(
        after.pids_current == 0 and after.cgroup_events["populated"] == 0,
        "admission leaf remained populated",
    )
    oracle = stage["oracle"]
    require(isinstance(oracle, dict), "admission oracle differs")
    exact_fields(
        oracle,
        {
            "head_before",
            "head_after_rejection",
            "head_after_followup",
            "verify_head",
            "reopen_head",
            "rejected_requests",
            "rejection_code",
            "logical_rejections_delta",
            "logical_admissions_delta",
            "logical_used_before",
            "logical_used_after",
        },
        "admission oracle",
    )
    for name, item in oracle.items():
        if name == "rejection_code":
            require(
                item in {"QUERY_RESULT_MEMORY", "QUERY_WIRE_MEMORY"},
                "admission rejection code differs",
            )
        else:
            uint(item)
    head = oracle["head_before"]
    require(
        oracle["head_after_rejection"] == head
        and oracle["head_after_followup"] == head + 1
        and oracle["verify_head"] == head + 1
        and oracle["reopen_head"] == head + 1,
        "admission durable-head oracle differs",
    )
    require(
        oracle["rejected_requests"] == stage["workload"]["parameters"]["concurrency"]
        and oracle["logical_rejections_delta"] >= oracle["rejected_requests"]
        and oracle["logical_admissions_delta"] >= 1,
        "admission rejection/admission oracle differs",
    )
    require(
        oracle["logical_used_before"] == oracle["logical_used_after"] == 0,
        "admission logical memory did not return to baseline",
    )
    return {
        "pass": quiet(observed),
        "memory_peak_bytes": after.memory_peak_bytes,
        "memory_events": observed.memory_events,
        "pids_events": observed.pids_events,
    }


def idle_sample(value: dict[str, Any]) -> dict[str, Any]:
    require(isinstance(value, dict), "idle sample differs")
    exact_fields(
        value,
        {
            "elapsed_millis",
            "memory_current_bytes",
            "rss_bytes",
            "high_water_bytes",
            "threads",
            "voluntary_context_switches",
            "nonvoluntary_context_switches",
            "minor_faults",
            "major_faults",
            "ready",
            "logical_result_used_bytes",
            "logical_wire_used_bytes",
        },
        "idle sample",
    )
    for name in (
        "elapsed_millis",
        "memory_current_bytes",
        "rss_bytes",
        "high_water_bytes",
        "threads",
        "voluntary_context_switches",
        "nonvoluntary_context_switches",
        "minor_faults",
        "major_faults",
        "logical_result_used_bytes",
        "logical_wire_used_bytes",
    ):
        uint(
            value[name],
            positive=name in {"rss_bytes", "high_water_bytes", "threads"},
        )
    require(
        value["high_water_bytes"] >= value["rss_bytes"],
        "idle process high-water mark is below RSS",
    )
    require(isinstance(value["ready"], bool), "idle ready flag differs")
    return value


def idle_reclaim(stage: dict[str, Any]) -> dict[str, Any]:
    configuration = config(stage["cgroup_config"])
    measurement = stage["measurement"]
    require(isinstance(measurement, dict), "idle measurement differs")
    exact_fields(
        measurement,
        {
            "before",
            "burst",
            "after",
            "cleanup",
            "delta",
            "idle_samples",
            "memberships",
        },
        "idle measurement",
    )
    validate_memberships(measurement["memberships"])
    before = snapshot(measurement["before"])
    burst = snapshot(measurement["burst"])
    after = snapshot(measurement["after"])
    cleanup = snapshot(measurement["cleanup"])
    observed = validate_delta(before, cleanup, measurement["delta"])
    for item in (before, burst, after, cleanup):
        snapshot_matches(item, configuration, "idle")
    require(
        before.monotonic_ns
        <= burst.monotonic_ns
        <= after.monotonic_ns
        <= cleanup.monotonic_ns,
        "idle snapshot order differs",
    )
    require(
        before.memory_peak_bytes
        <= burst.memory_peak_bytes
        <= after.memory_peak_bytes
        <= cleanup.memory_peak_bytes,
        "idle memory peak regressed",
    )
    require(
        after.pids_current > 0
        and after.cgroup_events["populated"] == 1
        and cleanup.pids_current == 0
        and cleanup.cgroup_events["populated"] == 0,
        "idle live or cleanup cgroup state differs",
    )
    samples = measurement["idle_samples"]
    require(
        isinstance(samples, list) and len(samples) >= 301,
        "idle sample count is insufficient",
    )
    parsed = [idle_sample(value) for value in samples]
    require(parsed[0]["elapsed_millis"] == 0, "idle samples must begin at zero")
    for left, right in zip(parsed, parsed[1:]):
        gap = right["elapsed_millis"] - left["elapsed_millis"]
        require(1 <= gap <= 3_000, "idle sample cadence differs")
        require(
            all(
                right[name] >= left[name]
                for name in (
                    "high_water_bytes",
                    "voluntary_context_switches",
                    "nonvoluntary_context_switches",
                    "minor_faults",
                    "major_faults",
                )
            ),
            "idle process counter regressed",
        )
    final_millis = parsed[-1]["elapsed_millis"]
    require(final_millis >= MINIMUM_IDLE_MILLISECONDS, "idle duration is insufficient")
    require(
        all(
            value["ready"]
            and value["logical_result_used_bytes"] == 0
            and value["logical_wire_used_bytes"] == 0
            and value["memory_current_bytes"] <= configuration.memory_max_bytes
            and value["threads"] <= configuration.pids_max
            for value in parsed
        ),
        "idle readiness or logical memory differs",
    )
    require(
        parsed[-1]["memory_current_bytes"] == after.memory_current_bytes,
        "final idle sample differs from final cgroup snapshot",
    )
    baseline = before.memory_current_bytes
    peak = max(
        burst.memory_peak_bytes, *(value["memory_current_bytes"] for value in parsed)
    )
    require(
        peak >= max(baseline, before.memory_peak_bytes) + MINIMUM_BURST_BYTES,
        "idle workload did not create the required burst",
    )
    stable = min(
        value["memory_current_bytes"]
        for value in parsed
        if value["elapsed_millis"] >= final_millis - STABLE_IDLE_MILLISECONDS
    )
    excess = peak - baseline
    allowance = max(ABSOLUTE_IDLE_ALLOWANCE_BYTES, (excess + 3) // 4)
    return_threshold = baseline + allowance
    oracle = stage["oracle"]
    require(isinstance(oracle, dict), "idle oracle differs")
    exact_fields(
        oracle,
        {
            "head_before",
            "head_after",
            "ready_probes",
            "logical_result_used_after",
            "logical_wire_used_after",
        },
        "idle oracle",
    )
    for item in oracle.values():
        uint(item)
    require(oracle["head_before"] == oracle["head_after"], "idle durable head changed")
    require(
        oracle["ready_probes"] >= 10
        and oracle["logical_result_used_after"] == 0
        and oracle["logical_wire_used_after"] == 0,
        "idle logical/ready oracle differs",
    )
    passed = quiet(observed) and stable <= return_threshold
    return {
        "pass": passed,
        "baseline_current_bytes": baseline,
        "peak_bytes": peak,
        "burst_excess_bytes": excess,
        "stable_idle_current_bytes": stable,
        "return_threshold_bytes": return_threshold,
        "returned_bytes": peak - stable if stable <= peak else 0,
        "memory_events": observed.memory_events,
        "pids_events": observed.pids_events,
    }


def oom_recovery(stage: dict[str, Any]) -> dict[str, Any]:
    configurations = stage["cgroup_config"]
    require(isinstance(configurations, dict), "OOM cgroup configurations differ")
    exact_fields(configurations, {"pressure", "recovery"}, "OOM cgroup configurations")
    pressure_config = config(configurations["pressure"])
    recovery_config = config(configurations["recovery"])
    require(
        recovery_config.memory_max_bytes > pressure_config.memory_max_bytes,
        "OOM recovery limit must exceed pressure limit",
    )
    measurement = stage["measurement"]
    require(isinstance(measurement, dict), "OOM measurement differs")
    exact_fields(
        measurement,
        {
            "pressure_before",
            "pressure_after",
            "pressure_delta",
            "recovery_before",
            "recovery_after",
            "recovery_delta",
            "memberships",
        },
        "OOM measurement",
    )
    validate_memberships(measurement["memberships"], helper=True)
    pressure_before = snapshot(measurement["pressure_before"])
    pressure_after = snapshot(measurement["pressure_after"])
    recovery_before = snapshot(measurement["recovery_before"])
    recovery_after = snapshot(measurement["recovery_after"])
    pressure_observed = validate_delta(
        pressure_before, pressure_after, measurement["pressure_delta"]
    )
    recovery_observed = validate_delta(
        recovery_before, recovery_after, measurement["recovery_delta"]
    )
    snapshot_matches(pressure_before, pressure_config, "OOM pressure")
    snapshot_matches(pressure_after, pressure_config, "OOM pressure")
    snapshot_matches(recovery_before, recovery_config, "OOM recovery")
    snapshot_matches(recovery_after, recovery_config, "OOM recovery")
    require(
        pressure_after.pids_current == 0
        and pressure_after.cgroup_events["populated"] == 0
        and recovery_after.pids_current == 0
        and recovery_after.cgroup_events["populated"] == 0,
        "OOM pressure or recovery leaf remained populated",
    )
    oracle = stage["oracle"]
    require(isinstance(oracle, dict), "OOM oracle differs")
    exact_fields(
        oracle,
        {
            "head_before",
            "offline_verify_head",
            "reopen_head",
            "replay_head",
            "followup_head",
            "checkpoint_head",
            "final_verify_head",
            "daemon_returncode",
            "helper_returncode",
        },
        "OOM oracle",
    )
    for name, item in oracle.items():
        if name.endswith("returncode"):
            require(
                isinstance(item, int) and not isinstance(item, bool),
                "OOM return code differs",
            )
        else:
            uint(item)
    head = oracle["head_before"]
    require(
        oracle["offline_verify_head"]
        == oracle["reopen_head"]
        == oracle["replay_head"]
        == head
        and oracle["followup_head"]
        == oracle["checkpoint_head"]
        == oracle["final_verify_head"]
        == head + 1,
        "OOM recovery durable-head oracle differs",
    )
    expected_events = pressure_observed.memory_events
    expected_oom = (
        expected_events["max"] >= 1
        and expected_events["oom"] >= 1
        and expected_events["oom_kill"] >= 1
        and expected_events["oom_group_kill"] >= 1
        and pressure_observed.pids_events["max"] == 0
    )
    killed = oracle["daemon_returncode"] == -9 and oracle["helper_returncode"] == -9
    return {
        "pass": expected_oom and killed and quiet(recovery_observed),
        "pressure_memory_peak_bytes": pressure_after.memory_peak_bytes,
        "pressure_memory_events": pressure_observed.memory_events,
        "pressure_pids_events": pressure_observed.pids_events,
        "recovery_memory_events": recovery_observed.memory_events,
        "recovery_pids_events": recovery_observed.pids_events,
        "daemon_returncode": oracle["daemon_returncode"],
        "helper_returncode": oracle["helper_returncode"],
    }


def validate_workload(value: Any, stage: str) -> None:
    require(isinstance(value, dict), "pressure workload differs")
    exact_fields(
        value, {"schema", "profile", "stage", "parameters"}, "pressure workload"
    )
    require(
        value["schema"] == WORKLOAD_SCHEMA
        and value["profile"] == WORKLOAD_PROFILE
        and value["stage"] == stage,
        "pressure workload identity differs",
    )
    parameters = value["parameters"]
    require(isinstance(parameters, dict), "pressure workload parameters differ")
    if stage == "admission":
        exact_fields(
            parameters,
            {
                "query_result_hard_limit_bytes",
                "query_wire_hard_limit_bytes",
                "payload_bytes",
                "preload_resources",
                "concurrency",
                "request_timeout_millis",
                "stage_timeout_millis",
            },
            "admission workload parameters",
        )
        result_limit = bounded_uint(
            parameters["query_result_hard_limit_bytes"],
            8 * 1024 * 1024,
            512 * 1024 * 1024,
            "query-result hard limit",
        )
        wire_limit = bounded_uint(
            parameters["query_wire_hard_limit_bytes"],
            64 * 1024,
            512 * 1024 * 1024,
            "query-wire hard limit",
        )
        payload = bounded_uint(
            parameters["payload_bytes"],
            64 * 1024,
            8 * 1024 * 1024,
            "admission payload",
        )
        resources = bounded_uint(
            parameters["preload_resources"], 4, 64, "admission preload resources"
        )
        require(
            payload * resources <= 16 * 1024 * 1024
            and result_limit >= payload * resources
            and wire_limit >= payload * resources,
            "admission response shape exceeds bounded logical limits",
        )
        bounded_uint(parameters["concurrency"], 2, 16, "admission concurrency")
        bounded_uint(
            parameters["request_timeout_millis"],
            1_000,
            60_000,
            "admission request timeout",
        )
        bounded_uint(
            parameters["stage_timeout_millis"],
            60_000,
            600_000,
            "admission stage timeout",
        )
    elif stage == "idle-reclaim":
        exact_fields(
            parameters,
            {
                "connections",
                "payload_bytes",
                "preload_resources",
                "query_result_hard_limit_bytes",
                "query_wire_hard_limit_bytes",
                "idle_millis",
                "sample_interval_millis",
                "ready_probe_interval_millis",
                "request_timeout_millis",
                "stage_timeout_millis",
                "malloc_trim",
                "memory_reclaim",
            },
            "idle workload parameters",
        )
        connections = bounded_uint(
            parameters["connections"], 2, 128, "idle connections"
        )
        payload = bounded_uint(
            parameters["payload_bytes"],
            64 * 1024,
            4 * 1024 * 1024,
            "idle payload",
        )
        resources = bounded_uint(
            parameters["preload_resources"], 4, 32, "idle preload resources"
        )
        require(
            payload * resources <= 16 * 1024 * 1024
            and payload * resources * connections >= 128 * 1024 * 1024,
            "idle workload response shape is insufficient or oversized",
        )
        response_peak = payload * resources * connections
        for name in (
            "query_result_hard_limit_bytes",
            "query_wire_hard_limit_bytes",
        ):
            require(
                bounded_uint(
                    parameters[name],
                    256 * 1024 * 1024,
                    2 * 1024 * 1024 * 1024,
                    f"idle {name}",
                )
                >= response_peak * 2,
                f"idle {name} is insufficient",
            )
        idle_millis = bounded_uint(
            parameters["idle_millis"],
            MINIMUM_IDLE_MILLISECONDS,
            900_000,
            "idle duration",
        )
        require(
            parameters["sample_interval_millis"] == 1_000,
            "idle sample interval differs",
        )
        bounded_uint(
            parameters["ready_probe_interval_millis"],
            1_000,
            30_000,
            "idle ready-probe interval",
        )
        bounded_uint(
            parameters["request_timeout_millis"],
            1_000,
            60_000,
            "idle request timeout",
        )
        stage_timeout = bounded_uint(
            parameters["stage_timeout_millis"],
            360_000,
            1_200_000,
            "idle stage timeout",
        )
        require(stage_timeout > idle_millis, "idle stage timeout is insufficient")
        require(
            parameters["malloc_trim"] is False
            and parameters["memory_reclaim"] is False,
            "idle workload contains an artificial reclaim operation",
        )
    else:
        exact_fields(
            parameters,
            {
                "pressure_kind",
                "pressure_chunk_bytes",
                "pressure_timeout_millis",
                "recovery_timeout_millis",
                "query_result_hard_limit_bytes",
                "query_wire_hard_limit_bytes",
                "request_timeout_millis",
                "stage_timeout_millis",
                "checkpoint_after_recovery",
            },
            "OOM workload parameters",
        )
        require(
            parameters["pressure_kind"] == "anonymous",
            "OOM pressure kind differs",
        )
        bounded_uint(
            parameters["pressure_chunk_bytes"],
            1024 * 1024,
            16 * 1024 * 1024,
            "OOM pressure chunk",
        )
        pressure_timeout = bounded_uint(
            parameters["pressure_timeout_millis"],
            1_000,
            120_000,
            "OOM pressure timeout",
        )
        recovery_timeout = bounded_uint(
            parameters["recovery_timeout_millis"],
            10_000,
            300_000,
            "OOM recovery timeout",
        )
        for name in (
            "query_result_hard_limit_bytes",
            "query_wire_hard_limit_bytes",
        ):
            bounded_uint(
                parameters[name],
                8 * 1024 * 1024,
                512 * 1024 * 1024,
                f"OOM {name}",
            )
        bounded_uint(
            parameters["request_timeout_millis"],
            1_000,
            60_000,
            "OOM request timeout",
        )
        stage_timeout = bounded_uint(
            parameters["stage_timeout_millis"],
            60_000,
            600_000,
            "OOM stage timeout",
        )
        require(
            stage_timeout > pressure_timeout + recovery_timeout,
            "OOM stage timeout is insufficient",
        )
        require(
            parameters["checkpoint_after_recovery"] is True,
            "OOM recovery checkpoint must be enabled",
        )


def validate_stage(stage: dict[str, Any]) -> dict[str, Any]:
    require(isinstance(stage, dict), "pressure stage root differs")
    exact_fields(
        stage,
        {
            "schema",
            "arm",
            "stage",
            "source_tree",
            "artifact_sha256",
            "allocator_build_identity",
            "workload",
            "cgroup_config",
            "oracle",
            "measurement",
            "logs",
        },
        "pressure stage",
    )
    require(stage["schema"] == STAGE_SCHEMA, "pressure stage schema differs")
    require(
        stage["arm"] in ARMS and stage["stage"] in STAGES,
        "pressure arm or stage differs",
    )
    require(
        isinstance(stage["source_tree"], str)
        and allocator_correctness.TREE.fullmatch(stage["source_tree"]),
        "pressure stage source tree differs",
    )
    require(
        isinstance(stage["artifact_sha256"], str)
        and DIGEST.fullmatch(stage["artifact_sha256"]),
        "pressure stage artifact digest differs",
    )
    expected_identity = (
        allocator_correctness.SYSTEM_IDENTITY
        if stage["arm"] == "system"
        else allocator_correctness.MIMALLOC_IDENTITY
    )
    require(
        stage["allocator_build_identity"] == expected_identity,
        "pressure stage allocator identity differs",
    )
    validate_workload(stage["workload"], stage["stage"])
    require(
        len(canonical_json(stage["workload"])) <= 64 * 1024,
        "pressure workload exceeds bound",
    )
    validate_logs(stage["logs"])
    functions = {
        "admission": admission,
        "idle-reclaim": idle_reclaim,
        "oom-recovery": oom_recovery,
    }
    return functions[stage["stage"]](stage)


def environment_preconditions(environment: dict[str, Any]) -> bool:
    required = {
        "architecture",
        "kernel",
        "virtualization",
        "host_exclusive",
        "cpuset_exclusive",
        "cgroup_v2",
        "delegated_parent_valid",
        "swap_disabled",
        "cgroup_mount",
        "cgroup_filesystem_root",
        "cgroup_mount_read_write",
        "cgroup_type",
        "cgroup_controllers",
        "cgroup_subtree_control",
        "delegated_parent",
        "parent_cpus_effective",
        "parent_mems_effective",
        "driver_cgroup",
    }
    require(
        isinstance(environment, dict) and set(environment) == required,
        "pressure environment fields differ",
    )
    boolean_fields = {
        "host_exclusive",
        "cpuset_exclusive",
        "cgroup_v2",
        "cgroup_mount_read_write",
        "delegated_parent_valid",
        "swap_disabled",
    }
    require(
        all(isinstance(environment[name], bool) for name in boolean_fields),
        "pressure environment boolean differs",
    )
    text_fields = (
        required
        - boolean_fields
        - {
            "cgroup_controllers",
            "cgroup_subtree_control",
        }
    )
    require(
        all(
            isinstance(environment[name], str)
            and environment[name]
            and len(environment[name].encode("utf-8")) <= 4096
            and not any(character in environment[name] for character in "\x00\n\r\t")
            for name in text_fields
        ),
        "pressure environment text differs",
    )
    for name in ("cgroup_controllers", "cgroup_subtree_control"):
        controllers = environment[name]
        require(
            isinstance(controllers, list)
            and all(
                isinstance(item, str) and re.fullmatch(r"[a-z][a-z0-9_]*", item)
                for item in controllers
            )
            and controllers == sorted(set(controllers))
            and allocator_cgroup.REQUIRED_CONTROLLERS <= set(controllers),
            f"pressure {name} differs",
        )
    mount = canonical_path(environment["cgroup_mount"], exists=False)
    parent = canonical_path(environment["delegated_parent"], exists=False)
    try:
        relative_parent = parent.relative_to(mount)
    except ValueError as error:
        raise PressureError("delegated parent is outside cgroup mount") from error
    require(relative_parent.parts, "delegated parent cannot be cgroup mount root")
    cgroup_membership(environment["cgroup_filesystem_root"])
    cgroup_membership(environment["driver_cgroup"])
    try:
        allocator_cgroup.cpu_list(environment["parent_cpus_effective"])
        allocator_cgroup.cpu_list(environment["parent_mems_effective"])
    except allocator_cgroup.CgroupError as error:
        raise PressureError(f"invalid parent cpuset: {error}") from error
    require(
        environment["cgroup_v2"]
        and environment["cgroup_mount_read_write"]
        and environment["cgroup_type"] == "domain"
        and environment["delegated_parent_valid"],
        "pressure execution cgroup preconditions are absent",
    )
    return (
        environment["architecture"] in {"x86_64", "aarch64"}
        and environment["virtualization"] == "none"
        and environment["host_exclusive"]
        and environment["cpuset_exclusive"]
        and environment["cgroup_v2"]
        and environment["cgroup_mount_read_write"]
        and environment["cgroup_type"] == "domain"
        and environment["delegated_parent_valid"]
        and environment["swap_disabled"]
    )


def bind_environment(
    stages: dict[str, dict[str, dict[str, Any]]], environment: dict[str, Any]
) -> None:
    mount = canonical_path(environment["cgroup_mount"], exists=False)
    parent = canonical_path(environment["delegated_parent"], exists=False)
    relative_parent = parent.relative_to(mount)
    try:
        delegated_membership = allocator_cgroup.mounted_membership(
            environment["cgroup_filesystem_root"], relative_parent
        )
        parent_cpus = set(
            allocator_cgroup.cpu_list(environment["parent_cpus_effective"])
        )
        parent_mems = set(
            allocator_cgroup.cpu_list(environment["parent_mems_effective"])
        )
    except allocator_cgroup.CgroupError as error:
        raise PressureError(f"invalid delegated cgroup environment: {error}") from error
    leaves = set()
    configured_cpusets = set()
    for arm in ARMS:
        for name in STAGES:
            stage = stages[arm][name]
            memberships = stage["measurement"]["memberships"]
            require(
                memberships["driver_before"] == environment["driver_cgroup"],
                "stage driver membership differs from environment",
            )
            daemon = PurePosixPath(memberships["daemon"])
            stage_leaves = [daemon]
            if name == "oom-recovery":
                stage_leaves.append(PurePosixPath(memberships["recovery_daemon"]))
            for leaf in stage_leaves:
                require(
                    str(leaf.parent) == delegated_membership,
                    "product leaf is not a direct delegated child",
                )
                require(
                    str(leaf) not in leaves,
                    "pressure stages reused a cgroup leaf",
                )
                leaves.add(str(leaf))
            raw_configs = (
                stage["cgroup_config"].values()
                if name == "oom-recovery"
                else (stage["cgroup_config"],)
            )
            for raw in raw_configs:
                parsed = config(raw)
                cpus = set(allocator_cgroup.cpu_list(parsed.cpus))
                mems = set(allocator_cgroup.cpu_list(parsed.mems))
                require(
                    cpus <= parent_cpus and mems <= parent_mems,
                    "stage cpuset is outside delegated parent",
                )
                configured_cpusets.add((parsed.cpus, parsed.mems))
    require(
        len(configured_cpusets) == 1,
        "pressure stages do not share one fixed cpuset",
    )


def comparable_oracle(stage: str, value: dict[str, Any]) -> dict[str, Any]:
    fields = {
        "admission": {
            "head_before",
            "head_after_rejection",
            "head_after_followup",
            "verify_head",
            "reopen_head",
        },
        "idle-reclaim": {"head_before", "head_after"},
        "oom-recovery": {
            "head_before",
            "offline_verify_head",
            "reopen_head",
            "replay_head",
            "followup_head",
            "checkpoint_head",
            "final_verify_head",
        },
    }[stage]
    return {name: value[name] for name in fields}


def summarize(
    mode: str,
    stages: dict[str, dict[str, dict[str, Any]]],
    environment: dict[str, Any],
) -> dict[str, Any]:
    require(mode in MODES, "pressure mode differs")
    require(set(stages) == set(ARMS), "pressure summary arms differ")
    observations: dict[str, dict[str, Any]] = {}
    for arm in ARMS:
        require(set(stages[arm]) == set(STAGES), f"{arm} pressure stages differ")
        observations[arm] = {}
        for name in STAGES:
            record = stages[arm][name]
            require(
                record["arm"] == arm and record["stage"] == name,
                "pressure stage location differs",
            )
            observations[arm][name] = validate_stage(record)
    for name in STAGES:
        system = stages["system"][name]
        mimalloc = stages["mimalloc"][name]
        require(
            system["source_tree"] == mimalloc["source_tree"],
            "pressure source trees differ",
        )
        require(system["workload"] == mimalloc["workload"], f"{name} workloads differ")
        require(
            system["cgroup_config"] == mimalloc["cgroup_config"],
            f"{name} cgroup configurations differ",
        )
        require(
            comparable_oracle(name, system["oracle"])
            == comparable_oracle(name, mimalloc["oracle"]),
            f"{name} logical oracles differ",
        )
    system_safety = all(observations["system"][name]["pass"] for name in STAGES)
    mimalloc_safety = all(observations["mimalloc"][name]["pass"] for name in STAGES)
    system_idle = observations["system"]["idle-reclaim"]
    mimalloc_idle = observations["mimalloc"]["idle-reclaim"]
    peak_within = mimalloc_idle["peak_bytes"] * 10 <= system_idle["peak_bytes"] * 11
    idle_within = (
        mimalloc_idle["stable_idle_current_bytes"] * 10
        <= system_idle["stable_idle_current_bytes"] * 11
    )
    candidate_resource = mimalloc_safety and peak_within and idle_within
    preconditions = environment_preconditions(environment)
    bind_environment(stages, environment)
    if mode == "production-certification":
        require(
            preconditions, "production pressure environment preconditions are absent"
        )
    eligible = mode == "production-certification" and preconditions
    return {
        "stage_observations": observations,
        "system_safety_pass": system_safety,
        "mimalloc_safety_pass": mimalloc_safety,
        "candidate_peak_within_ten_percent": peak_within,
        "candidate_idle_within_ten_percent": idle_within,
        "candidate_resource_pass": candidate_resource,
        "certification_preconditions": preconditions,
        "certification_eligible": eligible,
        "system_certification_pass": eligible and system_safety,
        "candidate_certification_pass": eligible
        and system_safety
        and candidate_resource,
    }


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


def expected_stage_paths(root: Path) -> list[Path]:
    return [root / "stages" / arm / f"{stage}.json" for arm in ARMS for stage in STAGES]


def read_stage(path: Path) -> dict[str, Any]:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise PressureError(f"cannot stat pressure stage: {path}: {error}") from error
    require(
        stat.S_ISREG(metadata.st_mode)
        and not stat.S_ISLNK(metadata.st_mode)
        and metadata.st_nlink == 1,
        f"pressure stage file differs: {path}",
    )
    require(
        metadata.st_size <= MAX_STAGE_BYTES, f"pressure stage exceeds bound: {path}"
    )
    try:
        raw = path.read_bytes()
        value = json.loads(raw)
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise PressureError(f"cannot decode pressure stage: {path}: {error}") from error
    require(isinstance(value, dict), "pressure stage JSON root differs")
    require(raw == canonical_json(value), "pressure stage is not canonical")
    validate_stage(value)
    require(
        path.stem == value["stage"] and path.parent.name == value["arm"],
        "pressure stage path differs",
    )
    return value


def stage_map(root: Path) -> dict[str, dict[str, dict[str, Any]]]:
    result = {arm: {} for arm in ARMS}
    for path in expected_stage_paths(root):
        value = read_stage(path)
        result[value["arm"]][value["stage"]] = value
    return result


def file_records(root: Path) -> list[dict[str, Any]]:
    records = []
    for path in expected_stage_paths(root):
        size, digest = digest_file(path)
        records.append(
            {"path": path.relative_to(root).as_posix(), "size": size, "sha256": digest}
        )
    return records


def validate_closure(root: Path, *, manifest: bool) -> None:
    try:
        root_metadata = root.lstat()
    except OSError as error:
        raise PressureError(f"cannot stat pressure evidence root: {error}") from error
    require(
        stat.S_ISDIR(root_metadata.st_mode) and not stat.S_ISLNK(root_metadata.st_mode),
        "pressure evidence root differs",
    )
    expected_files = {
        path.relative_to(root).as_posix() for path in expected_stage_paths(root)
    }
    if manifest:
        expected_files.add("manifest.json")
    actual_files = set()
    actual_directories = set()
    for path in root.rglob("*"):
        try:
            metadata = path.lstat()
        except OSError as error:
            raise PressureError(
                f"cannot stat pressure evidence member: {error}"
            ) from error
        require(not stat.S_ISLNK(metadata.st_mode), "pressure evidence contains a link")
        relative = path.relative_to(root).as_posix()
        if stat.S_ISDIR(metadata.st_mode):
            actual_directories.add(relative)
        elif stat.S_ISREG(metadata.st_mode):
            require(metadata.st_nlink == 1, "pressure evidence file has multiple links")
            actual_files.add(relative)
        else:
            raise PressureError("pressure evidence contains unsupported file type")
    require(
        actual_directories == EXPECTED_DIRECTORIES,
        "pressure evidence directories differ",
    )
    require(actual_files == expected_files, "pressure evidence files differ")


def fsync_directory(path: Path) -> None:
    descriptor = -1
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
        os.fsync(descriptor)
    except OSError as error:
        raise PressureError(
            f"cannot sync pressure directory: {path}: {error}"
        ) from error
    finally:
        if descriptor >= 0:
            os.close(descriptor)


def rename_noreplace(source: Path, output: Path) -> None:
    try:
        library = ctypes.CDLL(None, use_errno=True)
        rename = library.renameat2
    except (OSError, AttributeError) as error:
        raise PressureError(
            "renameat2 is unavailable for atomic publication"
        ) from error
    rename.argtypes = [
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_char_p,
        ctypes.c_uint,
    ]
    rename.restype = ctypes.c_int
    result = rename(
        AT_FDCWD,
        os.fsencode(source),
        AT_FDCWD,
        os.fsencode(output),
        RENAME_NOREPLACE,
    )
    if result != 0:
        error_number = ctypes.get_errno()
        raise PressureError(
            f"cannot atomically publish pressure evidence: {os.strerror(error_number)}"
        )


def publish_readonly(staging: Path, output: Path) -> None:
    for path in sorted(
        staging.rglob("*"), key=lambda item: len(item.parts), reverse=True
    ):
        metadata = path.lstat()
        require(not stat.S_ISLNK(metadata.st_mode), "pressure staging contains a link")
        if stat.S_ISDIR(metadata.st_mode):
            os.chmod(path, 0o555)
            fsync_directory(path)
        elif stat.S_ISREG(metadata.st_mode):
            require(metadata.st_nlink == 1, "pressure staging file has multiple links")
            os.chmod(path, 0o444)
            descriptor = os.open(
                path, os.O_RDONLY | os.O_CLOEXEC | getattr(os, "O_NOFOLLOW", 0)
            )
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        else:
            raise PressureError("pressure staging contains unsupported file type")
    fsync_directory(staging)
    os.chmod(staging, 0o555)
    fsync_directory(staging)
    rename_noreplace(staging, output)
    fsync_directory(output.parent)


def finalize(
    *,
    system_root: str,
    mimalloc_root: str,
    source_tree: str,
    mode: str,
    staging: str,
    output: str,
    environment: dict[str, Any],
) -> dict[str, Any]:
    require(
        isinstance(source_tree, str)
        and allocator_correctness.TREE.fullmatch(source_tree),
        "pressure source tree differs",
    )
    require(mode in MODES, "pressure mode differs")
    staging_path = canonical_path(staging, exists=True)
    output_path = canonical_path(output, exists=False)
    require(
        not output_path.exists() and not output_path.is_symlink(),
        "pressure output already exists",
    )
    require(
        staging_path.parent == output_path.parent,
        "pressure staging and output parents differ",
    )
    validate_closure(staging_path, manifest=False)
    candidates = allocator_correctness.candidates(
        system_root, mimalloc_root, source_tree
    )
    stages = stage_map(staging_path)
    for arm in ARMS:
        for name in STAGES:
            value = stages[arm][name]
            daemon = candidates[arm]["artifacts"]["cogniviumd"]
            require(
                value["source_tree"] == source_tree,
                "pressure stage tree differs from candidate",
            )
            require(
                value["artifact_sha256"] == daemon["sha256"],
                "pressure stage daemon digest differs",
            )
            require(
                value["allocator_build_identity"] == daemon["allocator_build_identity"],
                "pressure stage daemon identity differs",
            )
    summary = summarize(mode, stages, environment)
    manifest = {
        "schema": SCHEMA,
        "mode": mode,
        "source_tree": source_tree,
        "environment": environment,
        "candidates": {arm: candidate_snapshot(candidates[arm]) for arm in ARMS},
        "summary": summary,
        "files": file_records(staging_path),
    }
    manifest_path = staging_path / "manifest.json"
    require(
        not manifest_path.exists() and not manifest_path.is_symlink(),
        "pressure manifest already exists",
    )
    with manifest_path.open("xb") as target:
        target.write(canonical_json(manifest))
        target.flush()
        os.fsync(target.fileno())
    require(
        {
            arm: candidate_snapshot(value)
            for arm, value in allocator_correctness.candidates(
                system_root, mimalloc_root, source_tree
            ).items()
        }
        == manifest["candidates"],
        "pressure candidates changed before publication",
    )
    validate_closure(staging_path, manifest=True)
    publish_readonly(staging_path, output_path)
    require(
        {
            arm: candidate_snapshot(value)
            for arm, value in allocator_correctness.candidates(
                system_root, mimalloc_root, source_tree
            ).items()
        }
        == manifest["candidates"],
        "pressure candidates changed during publication",
    )
    verify(str(output_path))
    return manifest


def validate_candidate_snapshots(value: Any, source_tree: str) -> None:
    require(
        isinstance(value, dict) and set(value) == set(ARMS),
        "pressure candidate snapshots differ",
    )
    roots = set()
    paths = set()
    for arm in ARMS:
        record = value[arm]
        require(isinstance(record, dict), "pressure candidate snapshot differs")
        exact_fields(
            record,
            {
                "root",
                "schema",
                "source_tree",
                "allocator_build_identity",
                "manifest_size",
                "manifest_sha256",
                "artifacts",
            },
            "pressure candidate snapshot",
        )
        require(record["source_tree"] == source_tree, "pressure candidate tree differs")
        require(
            record["schema"] == allocator_correctness.sealed.SCHEMA_V2,
            "pressure candidate schema differs",
        )
        expected_identity = (
            allocator_correctness.SYSTEM_IDENTITY
            if arm == "system"
            else allocator_correctness.MIMALLOC_IDENTITY
        )
        require(
            record["allocator_build_identity"] == expected_identity,
            "pressure candidate identity differs",
        )
        root = canonical_path(record["root"], exists=False)
        require(record["root"] not in roots, "pressure candidate roots alias")
        roots.add(record["root"])
        require(
            uint(record["manifest_size"], positive=True) <= MAX_MANIFEST_BYTES,
            "pressure candidate manifest exceeds bound",
        )
        require(
            isinstance(record["manifest_sha256"], str)
            and DIGEST.fullmatch(record["manifest_sha256"]),
            "pressure candidate manifest digest differs",
        )
        artifacts = record["artifacts"]
        require(
            isinstance(artifacts, dict)
            and set(artifacts) == {"cogniviumd", "cognivium-mcp"},
            "pressure candidate artifacts differ",
        )
        for name, artifact in artifacts.items():
            require(isinstance(artifact, dict), "pressure candidate artifact differs")
            exact_fields(
                artifact,
                {"path", "size", "sha256", "allocator_build_identity"},
                "pressure candidate artifact",
            )
            artifact_path = canonical_path(artifact["path"], exists=False)
            try:
                relative = artifact_path.relative_to(root)
            except ValueError as error:
                raise PressureError(
                    "pressure candidate artifact is outside bundle root"
                ) from error
            require(
                relative.parts
                and artifact_path.name == name
                and artifact["path"] not in paths,
                "pressure candidate artifact path differs",
            )
            paths.add(artifact["path"])
            uint(artifact["size"], positive=True)
            require(
                isinstance(artifact["sha256"], str)
                and DIGEST.fullmatch(artifact["sha256"]),
                "pressure candidate artifact digest differs",
            )
            require(
                artifact["allocator_build_identity"] == expected_identity,
                "pressure candidate artifact identity differs",
            )


def verify(root: str, *, live_candidates: bool = False) -> dict[str, Any]:
    evidence = canonical_path(root, exists=True)
    require(
        evidence.is_dir() and not evidence.is_symlink(),
        "pressure evidence root differs",
    )
    require(
        stat.S_IMODE(evidence.stat().st_mode) == 0o555,
        "pressure evidence root mode differs",
    )
    validate_closure(evidence, manifest=True)
    manifest_path = evidence / "manifest.json"
    require(
        manifest_path.is_file() and not manifest_path.is_symlink(),
        "pressure manifest differs",
    )
    require(
        stat.S_IMODE(manifest_path.stat().st_mode) == 0o444,
        "pressure manifest mode differs",
    )
    require(
        manifest_path.stat().st_size <= MAX_MANIFEST_BYTES,
        "pressure manifest exceeds bound",
    )
    try:
        manifest_raw = manifest_path.read_bytes()
        manifest = json.loads(manifest_raw)
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise PressureError(f"cannot decode pressure manifest: {error}") from error
    require(isinstance(manifest, dict), "pressure manifest root differs")
    require(
        manifest_raw == canonical_json(manifest),
        "pressure manifest is not canonical",
    )
    exact_fields(
        manifest,
        {
            "schema",
            "mode",
            "source_tree",
            "environment",
            "candidates",
            "summary",
            "files",
        },
        "pressure manifest",
    )
    require(
        manifest["schema"] == SCHEMA and manifest["mode"] in MODES,
        "pressure manifest identity differs",
    )
    source_tree = manifest["source_tree"]
    require(
        isinstance(source_tree, str)
        and allocator_correctness.TREE.fullmatch(source_tree),
        "pressure manifest tree differs",
    )
    validate_candidate_snapshots(manifest["candidates"], source_tree)
    expected_files = {
        "manifest.json",
        *(
            path.relative_to(evidence).as_posix()
            for path in expected_stage_paths(evidence)
        ),
    }
    actual_files = set()
    actual_directories = set()
    for path in evidence.rglob("*"):
        require(not path.is_symlink(), "pressure evidence contains a link")
        relative = path.relative_to(evidence).as_posix()
        if path.is_dir():
            actual_directories.add(relative)
            require(
                stat.S_IMODE(path.stat().st_mode) == 0o555,
                f"pressure evidence directory mode differs: {relative}",
            )
        else:
            actual_files.add(relative)
            require(
                stat.S_IMODE(path.stat().st_mode) == 0o444,
                f"pressure evidence file mode differs: {relative}",
            )
    require(
        actual_directories == {"stages", "stages/system", "stages/mimalloc"},
        "pressure evidence directories differ",
    )
    require(actual_files == expected_files, "pressure evidence files differ")
    require(
        manifest["files"] == file_records(evidence),
        "pressure evidence file records differ",
    )
    stages = stage_map(evidence)
    for arm in ARMS:
        daemon = manifest["candidates"][arm]["artifacts"]["cogniviumd"]
        for name in STAGES:
            value = stages[arm][name]
            require(
                value["source_tree"] == source_tree
                and value["artifact_sha256"] == daemon["sha256"]
                and value["allocator_build_identity"]
                == daemon["allocator_build_identity"],
                "pressure stage candidate binding differs",
            )
    summary = summarize(manifest["mode"], stages, manifest["environment"])
    require(summary == manifest["summary"], "pressure summary differs")
    if live_candidates:
        actual = allocator_correctness.candidates(
            manifest["candidates"]["system"]["root"],
            manifest["candidates"]["mimalloc"]["root"],
            source_tree,
        )
        require(
            {arm: candidate_snapshot(actual[arm]) for arm in ARMS}
            == manifest["candidates"],
            "live pressure candidates differ",
        )
    return {
        "schema": SCHEMA,
        "mode": manifest["mode"],
        "source_tree": source_tree,
        "system_safety_pass": summary["system_safety_pass"],
        "candidate_resource_pass": summary["candidate_resource_pass"],
        "certification_eligible": summary["certification_eligible"],
    }


def cli() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    verify_parser = commands.add_parser("verify", help="verify pressure evidence")
    verify_parser.add_argument("--root", required=True)
    verify_parser.add_argument("--live-candidates", action="store_true")
    return parser


def main() -> None:
    arguments = cli().parse_args()
    print(
        json.dumps(
            verify(arguments.root, live_candidates=arguments.live_candidates),
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
