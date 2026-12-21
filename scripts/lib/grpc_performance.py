#!/usr/bin/env python3
"""Strict paired statistics and sample contract for gRPC performance evidence."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
import tempfile
from pathlib import Path, PurePosixPath
from typing import Any

import allocator_cgroup
import allocator_pressure
import sealed_artifacts

SCHEMA = "cognivium.grpc-performance-evidence.v1"
SAMPLE_SCHEMA = "cognivium.grpc-performance-sample.v1"
MODES = ("local-characterization", "production-certification")
ARMS = ("http", "grpc")
WORKLOADS = (
    "small-three-page",
    "wide-sixty-four-page",
    "multiplex-sixteen",
)
MINIMUM_CERTIFICATION_PAIRS = 30
MAXIMUM_CERTIFICATION_PAIRS = 100
BOOTSTRAP_REPLICATES = 2000
BOOTSTRAP_SEED = 0x1F725C9D8AB403E7
MASK64 = (1 << 64) - 1
SERVER_MEMORY_MAX_BYTES = 2 * 1024**3
SERVER_MEMORY_HIGH_BYTES = 1536 * 1024**2
SERVER_PIDS_MAX = 128
LOAD_MEMORY_MAX_BYTES = 1024**3
LOAD_MEMORY_HIGH_BYTES = 768 * 1024**2
LOAD_PIDS_MAX = 64
MAXIMUM_SAMPLE_BYTES = 16 * 1024 * 1024
TREE = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"[0-9a-f]{64}")

WORKLOAD_SHAPES: dict[str, dict[str, int]] = {
    "small-three-page": {
        "completed_queries": 256,
        "rows": 768,
        "pages": 768,
        "payload_bytes": 768 * 32,
    },
    "wide-sixty-four-page": {
        "completed_queries": 16,
        "rows": 65_536,
        "pages": 1_024,
        "payload_bytes": 65_536 * 4_096,
    },
    "multiplex-sixteen": {
        "completed_queries": 512,
        "rows": 524_288,
        "pages": 8_192,
        "payload_bytes": 524_288 * 256,
    },
}

WORKLOAD_FIELDS = {
    "latencies_ns",
    "elapsed_ns",
    "completed_queries",
    "rows",
    "pages",
    "payload_bytes",
    "wire_bytes",
    "consumer",
    "daemon",
    "daemon_query",
    "errors",
    "deadline_misses",
    "retries",
    "reconnects",
    "ownership_clean",
    "fresh_query",
    "oracle_digest",
}
PROCESS_FIELDS = {
    "user_cpu_ns",
    "system_cpu_ns",
    "sched_runtime_ns",
    "run_delay_ns",
    "timeslices",
    "peak_rss_bytes",
    "hwm_bytes",
    "fd_start",
    "fd_peak",
    "fd_end",
    "threads_start",
    "threads_peak",
    "threads_end",
    "io_delta",
}
IO_FIELDS = {"rchar", "wchar", "syscr", "syscw", "read_bytes", "write_bytes"}
DAEMON_QUERY_FIELDS = {
    "encoded_responses",
    "encoded_bytes",
    "issued_sessions",
    "issued_tokens",
}


class GrpcPerformanceError(RuntimeError):
    """The gRPC performance evidence contract was not satisfied."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise GrpcPerformanceError(message)


def exact_fields(value: Any, expected: set[str], label: str) -> dict[str, Any]:
    require(isinstance(value, dict), f"{label} must be an object")
    require(set(value) == expected, f"{label} fields differ")
    return value


def uint(value: Any, *, positive: bool = False) -> int:
    require(
        isinstance(value, int) and not isinstance(value, bool),
        "expected unsigned integer",
    )
    require(value > 0 if positive else value >= 0, "unsigned integer is out of range")
    require(value <= MASK64, "unsigned integer exceeds u64")
    return value


def arm_order(ordinal: int) -> tuple[str, str]:
    require(
        isinstance(ordinal, int) and not isinstance(ordinal, bool) and ordinal >= -1,
        "pair ordinal differs",
    )
    return ARMS if ordinal == -1 or ordinal % 2 == 0 else tuple(reversed(ARMS))


def nearest_rank(ordered: list[int], percentile: int) -> int:
    require(ordered, "distribution is empty")
    require(1 <= percentile <= 100, "percentile is out of range")
    return ordered[(len(ordered) * percentile + 99) // 100 - 1]


def distribution(values: list[int]) -> dict[str, Any]:
    samples = [uint(value, positive=True) for value in values]
    require(samples, "distribution is empty")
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
    return {
        "mean_relative_change": sum(differences) / len(differences),
        "median_relative_change": sorted(differences)[(len(differences) - 1) // 2],
        "lower": draws[49],
        "upper": draws[1949],
        "replicates": BOOTSTRAP_REPLICATES,
        "seed": BOOTSTRAP_SEED,
    }


def _bundle(value: Any, fields: set[str], label: str) -> dict[str, str]:
    bundle = exact_fields(value, fields, label)
    require(
        all(
            isinstance(item, str) and DIGEST.fullmatch(item) for item in bundle.values()
        ),
        f"{label} digest differs",
    )
    return bundle


def _workload(name: str, value: Any) -> dict[str, Any]:
    workload = exact_fields(value, WORKLOAD_FIELDS, f"{name} workload")
    shape = WORKLOAD_SHAPES[name]
    for field, expected in shape.items():
        require(
            uint(workload[field], positive=True) == expected, f"{name} {field} differs"
        )
    latencies = workload["latencies_ns"]
    require(isinstance(latencies, list), f"{name} latencies differ")
    parsed_latencies = [uint(item, positive=True) for item in latencies]
    require(
        len(parsed_latencies) == shape["completed_queries"],
        f"{name} latency count differs",
    )
    elapsed = uint(workload["elapsed_ns"], positive=True)
    require(elapsed >= max(parsed_latencies), f"{name} elapsed time differs")
    wire = uint(workload["wire_bytes"], positive=True)
    require(wire >= shape["payload_bytes"], f"{name} wire bytes are below payload")
    _process_metrics(workload["consumer"], f"{name} consumer")
    _process_metrics(workload["daemon"], f"{name} daemon")
    daemon_query = exact_fields(
        workload["daemon_query"], DAEMON_QUERY_FIELDS, f"{name} daemon query"
    )
    for field in DAEMON_QUERY_FIELDS:
        uint(daemon_query[field])
    require(
        daemon_query["encoded_responses"] == shape["pages"]
        and daemon_query["issued_sessions"] == shape["completed_queries"]
        and daemon_query["issued_tokens"]
        == shape["pages"] - shape["completed_queries"],
        f"{name} daemon query counters differ",
    )
    require(
        shape["payload_bytes"] <= daemon_query["encoded_bytes"] <= wire,
        f"{name} daemon encoded bytes differ",
    )
    for field in ("errors", "deadline_misses", "retries", "reconnects"):
        require(uint(workload[field]) == 0, f"{name} {field} is non-zero")
    require(workload["ownership_clean"] is True, f"{name} ownership did not drain")
    require(workload["fresh_query"] is True, f"{name} fresh query failed")
    require(
        isinstance(workload["oracle_digest"], str)
        and DIGEST.fullmatch(workload["oracle_digest"]),
        f"{name} oracle digest differs",
    )
    return workload


def _process_metrics(value: Any, label: str) -> dict[str, Any]:
    process = exact_fields(value, PROCESS_FIELDS, label)
    for field in (
        "sched_runtime_ns",
        "timeslices",
        "peak_rss_bytes",
        "hwm_bytes",
    ):
        uint(process[field], positive=True)
    require(
        uint(process["user_cpu_ns"]) + uint(process["system_cpu_ns"]) > 0,
        f"{label} user/system CPU differs",
    )
    uint(process["run_delay_ns"])
    for field in (
        "fd_start",
        "fd_peak",
        "fd_end",
        "threads_start",
        "threads_peak",
        "threads_end",
    ):
        uint(process[field], positive=True)
    require(
        process["hwm_bytes"] >= process["peak_rss_bytes"],
        f"{label} high-water mark is below sampled RSS",
    )
    require(
        process["fd_peak"] >= max(process["fd_start"], process["fd_end"])
        and process["fd_end"] == process["fd_start"],
        f"{label} file descriptor ownership differs",
    )
    require(
        process["threads_peak"] >= max(process["threads_start"], process["threads_end"])
        and process["threads_end"] <= process["threads_start"] + 2,
        f"{label} thread ownership differs",
    )
    io_delta = exact_fields(process["io_delta"], IO_FIELDS, f"{label} I/O delta")
    for field in IO_FIELDS:
        uint(io_delta[field])
    return process


def _leaf_cgroup(
    value: Any, role: str
) -> tuple[allocator_cgroup.CgroupConfig, int, str]:
    leaf = exact_fields(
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
        f"{role} cgroup",
    )
    try:
        configuration = allocator_pressure.config(leaf["config"])
        before = allocator_pressure.snapshot(leaf["before"])
        after = allocator_pressure.snapshot(leaf["after"])
        delta = allocator_pressure.validate_delta(before, after, leaf["delta"])
        allocator_pressure.snapshot_matches(before, configuration, f"{role} before")
        allocator_pressure.snapshot_matches(after, configuration, f"{role} after")
    except (allocator_pressure.PressureError, allocator_cgroup.CgroupError) as error:
        raise GrpcPerformanceError(
            f"invalid {role} cgroup evidence: {error}"
        ) from error

    expected_limits = {
        "server": (
            SERVER_MEMORY_MAX_BYTES,
            SERVER_MEMORY_HIGH_BYTES,
            SERVER_PIDS_MAX,
        ),
        "load": (LOAD_MEMORY_MAX_BYTES, LOAD_MEMORY_HIGH_BYTES, LOAD_PIDS_MAX),
    }[role]
    require(
        (
            configuration.memory_max_bytes,
            configuration.memory_high_bytes,
            configuration.pids_max,
        )
        == expected_limits,
        f"{role} cgroup limits differ",
    )
    require(
        before.memory_current_bytes == 0
        and before.memory_peak_bytes == 0
        and before.pids_current == 0
        and before.cgroup_events["populated"] == 0
        and all(item == 0 for item in before.memory_events.values())
        and all(item == 0 for item in before.pids_events.values()),
        f"{role} cgroup initial state differs",
    )
    require(
        after.memory_peak_bytes > 0
        and after.pids_current == 0
        and after.cgroup_events["populated"] == 0,
        f"{role} cgroup final state differs",
    )
    require(
        allocator_pressure.quiet(delta) and delta.memory_events["high"] == 0,
        f"{role} cgroup reported a limit or OOM event",
    )

    occupancy = exact_fields(
        leaf["occupancy"],
        {"before_procs", "before_threads", "after_procs", "after_threads"},
        f"{role} cgroup occupancy",
    )
    require(
        all(occupancy[name] == [] for name in occupancy),
        f"{role} cgroup retained a process or thread",
    )
    memberships = exact_fields(
        leaf["memberships"],
        {"driver_before", "driver_after", "leaf", role},
        f"{role} cgroup memberships",
    )
    try:
        parsed = {
            name: allocator_pressure.cgroup_membership(item)
            for name, item in memberships.items()
        }
    except allocator_pressure.PressureError as error:
        raise GrpcPerformanceError(
            f"invalid {role} cgroup membership: {error}"
        ) from error
    require(
        parsed["driver_before"] == parsed["driver_after"],
        f"{role} driver membership changed",
    )
    require(
        parsed["driver_before"] != parsed["leaf"] and parsed[role] == parsed["leaf"],
        f"{role} process membership differs",
    )
    require(leaf["launch_roles"] == [role], f"{role} launch roles differ")
    return configuration, after.memory_peak_bytes, parsed["leaf"]


def validate_cgroups(value: Any) -> dict[str, Any]:
    cgroups = exact_fields(value, {"server", "load"}, "sample cgroups")
    server_config, server_peak, server_leaf = _leaf_cgroup(cgroups["server"], "server")
    load_config, load_peak, load_leaf = _leaf_cgroup(cgroups["load"], "load")
    try:
        server_cpus = set(allocator_cgroup.cpu_list(server_config.cpus))
        load_cpus = set(allocator_cgroup.cpu_list(load_config.cpus))
        server_mems = set(allocator_cgroup.cpu_list(server_config.mems))
        load_mems = set(allocator_cgroup.cpu_list(load_config.mems))
    except allocator_cgroup.CgroupError as error:
        raise GrpcPerformanceError(f"invalid dual-leaf cpuset: {error}") from error
    require(server_cpus.isdisjoint(load_cpus), "server and load CPU sets overlap")
    require(server_mems == load_mems, "server and load memory-node sets differ")
    require(server_leaf != load_leaf, "server and load reused one cgroup leaf")
    require(
        cgroups["server"]["memberships"]["driver_before"]
        == cgroups["load"]["memberships"]["driver_before"],
        "server and load driver memberships differ",
    )
    return {
        "server_peak_bytes": server_peak,
        "load_peak_bytes": load_peak,
        "server_cpus": server_cpus,
        "load_cpus": load_cpus,
        "mems": server_mems,
        "server_leaf": server_leaf,
        "load_leaf": load_leaf,
        "driver": cgroups["server"]["memberships"]["driver_before"],
    }


def sample_metrics(sample: Any) -> dict[str, dict[str, int]]:
    value = exact_fields(
        sample,
        {
            "schema",
            "arm",
            "ordinal",
            "warmup",
            "source_tree",
            "daemon_bundle",
            "consumer_bundle",
            "workloads",
            "cgroups",
        },
        "sample",
    )
    require(value["schema"] == SAMPLE_SCHEMA, "sample schema differs")
    require(value["arm"] in ARMS, "sample arm differs")
    ordinal = value["ordinal"]
    require(
        isinstance(ordinal, int) and not isinstance(ordinal, bool) and ordinal >= -1,
        "sample ordinal differs",
    )
    require(value["warmup"] is (ordinal == -1), "sample warmup differs")
    require(
        isinstance(value["source_tree"], str) and TREE.fullmatch(value["source_tree"]),
        "sample source tree differs",
    )
    _bundle(
        value["daemon_bundle"],
        {"manifest_sha256", "cogniviumd_sha256"},
        "daemon bundle",
    )
    _bundle(
        value["consumer_bundle"],
        {"manifest_sha256", "binary_sha256"},
        "consumer bundle",
    )
    workloads = exact_fields(value["workloads"], set(WORKLOADS), "sample workloads")
    require(
        value["cgroups"] is None or isinstance(value["cgroups"], dict),
        "sample cgroups differ",
    )
    metrics: dict[str, dict[str, int]] = {}
    for name in WORKLOADS:
        workload = _workload(name, workloads[name])
        completed = workload["completed_queries"]
        metrics[name] = {
            "throughput_milli": completed * 1_000_000_000_000 // workload["elapsed_ns"],
            "consumer_cpu_per_query_ns": max(
                1,
                (
                    workload["consumer"]["user_cpu_ns"]
                    + workload["consumer"]["system_cpu_ns"]
                )
                // completed,
            ),
            "daemon_cpu_per_query_ns": max(
                1,
                (
                    workload["daemon"]["user_cpu_ns"]
                    + workload["daemon"]["system_cpu_ns"]
                )
                // completed,
            ),
            "consumer_peak_rss_bytes": workload["consumer"]["peak_rss_bytes"],
            "consumer_hwm_bytes": workload["consumer"]["hwm_bytes"],
            "daemon_peak_rss_bytes": workload["daemon"]["peak_rss_bytes"],
            "daemon_hwm_bytes": workload["daemon"]["hwm_bytes"],
            "wire_per_query_milli_bytes": workload["wire_bytes"] * 1_000 // completed,
        }
    return metrics


def _threshold_interval(
    reference: list[int], candidate: list[int], *, direction: str, limit: float
) -> tuple[dict[str, Any], bool]:
    require(direction in {"higher", "lower"}, "metric direction differs")
    require(math.isfinite(limit) and 0.0 <= limit <= 1.0, "metric limit differs")
    interval = paired_interval(reference, candidate)
    passed = (
        interval["lower"] >= -limit
        if direction == "higher"
        else interval["upper"] <= limit
    )
    return interval, passed


def _workload_decision(
    name: str, pairs: list[dict[str, Any]], metrics: list[dict[str, Any]]
) -> dict[str, Any]:
    http_samples = [pair["http"]["workloads"][name] for pair in pairs]
    grpc_samples = [pair["grpc"]["workloads"][name] for pair in pairs]
    http_metrics = [item["http"][name] for item in metrics]
    grpc_metrics = [item["grpc"][name] for item in metrics]

    def vectors(field: str) -> tuple[list[int], list[int]]:
        return (
            [item[field] for item in http_metrics],
            [item[field] for item in grpc_metrics],
        )

    throughput, throughput_pass = _threshold_interval(
        *vectors("throughput_milli"), direction="higher", limit=0.03
    )
    result: dict[str, Any] = {
        "throughput": throughput,
        "throughput_pass": throughput_pass,
    }
    for label, field in (
        ("consumer_cpu", "consumer_cpu_per_query_ns"),
        ("daemon_cpu", "daemon_cpu_per_query_ns"),
        ("consumer_peak_rss", "consumer_peak_rss_bytes"),
        ("consumer_hwm", "consumer_hwm_bytes"),
        ("daemon_peak_rss", "daemon_peak_rss_bytes"),
        ("daemon_hwm", "daemon_hwm_bytes"),
    ):
        interval, passed = _threshold_interval(
            *vectors(field), direction="lower", limit=0.10
        )
        result[label] = interval
        result[f"{label}_pass"] = passed

    http_latencies = [
        latency for item in http_samples for latency in item["latencies_ns"]
    ]
    grpc_latencies = [
        latency for item in grpc_samples for latency in item["latencies_ns"]
    ]
    http_distribution = distribution(http_latencies)
    grpc_distribution = distribution(grpc_latencies)
    p95_ratio = grpc_distribution["p95"] / http_distribution["p95"]
    p99_ratio = grpc_distribution["p99"] / http_distribution["p99"]
    result.update(
        {
            "http_latency": http_distribution,
            "grpc_latency": grpc_distribution,
            "p95_ratio": p95_ratio,
            "p99_ratio": p99_ratio,
            "p95_pass": p95_ratio <= 1.05,
            "p99_pass": p99_ratio <= 1.10,
        }
    )
    http_wire = sum(item["wire_bytes"] for item in http_samples)
    grpc_wire = sum(item["wire_bytes"] for item in grpc_samples)
    wire_ratio = grpc_wire / http_wire
    result["wire_ratio"] = wire_ratio
    result["wire_pass"] = wire_ratio <= 1.05
    pass_fields = [value for key, value in result.items() if key.endswith("_pass")]
    result["passed"] = all(pass_fields)
    return result


def evaluate_pairs(pairs: Any, *, mode: str | None = None) -> dict[str, Any]:
    require(mode is None or mode in MODES, "performance mode differs")
    require(isinstance(pairs, list), "performance pairs differ")
    minimum = 1 if mode == "local-characterization" else MINIMUM_CERTIFICATION_PAIRS
    require(
        minimum <= len(pairs) <= MAXIMUM_CERTIFICATION_PAIRS,
        "performance pair count differs",
    )
    metrics: list[dict[str, Any]] = []
    cgroup_values: list[dict[str, dict[str, Any]]] = []
    leaves: set[str] = set()
    expected_tree: str | None = None
    expected_daemon: dict[str, str] | None = None
    expected_consumer: dict[str, str] | None = None
    for expected_ordinal, pair in enumerate(pairs):
        item = exact_fields(pair, {"ordinal", "http", "grpc"}, "performance pair")
        require(item["ordinal"] == expected_ordinal, "performance pair ordinal differs")
        arm_metrics: dict[str, Any] = {}
        for arm in ARMS:
            sample = item[arm]
            arm_metrics[arm] = sample_metrics(sample)
            require(sample["arm"] == arm, "performance sample arm differs")
            require(
                sample["ordinal"] == expected_ordinal,
                "performance sample ordinal differs",
            )
            require(sample["warmup"] is False, "measured pair contains warmup")
            if expected_tree is None:
                expected_tree = sample["source_tree"]
                expected_daemon = sample["daemon_bundle"]
                expected_consumer = sample["consumer_bundle"]
            require(sample["source_tree"] == expected_tree, "source tree drifted")
            require(sample["daemon_bundle"] == expected_daemon, "daemon bundle drifted")
            require(
                sample["consumer_bundle"] == expected_consumer,
                "consumer bundle drifted",
            )
            if mode == "production-certification":
                cgroup = validate_cgroups(sample["cgroups"])
                for role in ("server", "load"):
                    leaf = cgroup[f"{role}_leaf"]
                    require(
                        leaf not in leaves, "performance samples reused a cgroup leaf"
                    )
                    leaves.add(leaf)
                arm_metrics[f"{arm}_cgroup"] = cgroup
            elif mode == "local-characterization":
                require(
                    sample["cgroups"] is None,
                    "local sample contains a production cgroup claim",
                )
        for name in WORKLOADS:
            reference = item["http"]["workloads"][name]
            candidate = item["grpc"]["workloads"][name]
            for field in (
                "completed_queries",
                "rows",
                "pages",
                "payload_bytes",
                "oracle_digest",
            ):
                require(reference[field] == candidate[field], f"{name} oracle differs")
        metrics.append(arm_metrics)
        if mode == "production-certification":
            cgroup_values.append({arm: arm_metrics[f"{arm}_cgroup"] for arm in ARMS})
    workloads = {name: _workload_decision(name, pairs, metrics) for name in WORKLOADS}
    passed = all(item["passed"] for item in workloads.values())
    result = {
        "mode": mode,
        "pairs": len(pairs),
        "source_tree": expected_tree,
        "daemon_bundle": expected_daemon,
        "consumer_bundle": expected_consumer,
        "workloads": workloads,
        "passed": passed,
        "certification_eligible": mode == "production-certification",
        "certification_pass": mode == "production-certification" and passed,
    }
    if mode == "production-certification":
        observations = {}
        for role in ("server", "load"):
            reference = [item["http"][f"{role}_peak_bytes"] for item in cgroup_values]
            candidate = [item["grpc"][f"{role}_peak_bytes"] for item in cgroup_values]
            interval, peak_pass = _threshold_interval(
                reference, candidate, direction="lower", limit=0.10
            )
            observations[role] = {
                "http": distribution(reference),
                "grpc": distribution(candidate),
                "paired_relative_change": interval,
                "passed": peak_pass,
            }
        result["cgroup_memory_peak"] = observations
        cgroup_pass = all(item["passed"] for item in observations.values())
        result["passed"] = passed and cgroup_pass
        result["certification_pass"] = result["passed"]
    return result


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


def bundle_snapshot(root: str, source_tree: str, artifact_name: str) -> dict[str, Any]:
    require(TREE.fullmatch(source_tree) is not None, "bundle source tree differs")
    try:
        bundle = sealed_artifacts.verify(root, source_tree)
    except sealed_artifacts.ContractError as error:
        raise GrpcPerformanceError(f"invalid sealed bundle: {error}") from error
    artifacts = {record["name"]: dict(record) for record in bundle["artifacts"]}
    require(artifact_name in artifacts, f"sealed bundle lacks {artifact_name}")
    manifest = Path(root) / sealed_artifacts.MANIFEST
    return {
        "root": root,
        "schema": bundle["schema"],
        "source_tree": bundle["source_tree"],
        "manifest_size": manifest.stat().st_size,
        "manifest_sha256": sha256(manifest),
        "artifacts": {name: artifacts[name] for name in sorted(artifacts)},
    }


def _validate_bundle_snapshot(
    value: Any, source_tree: str, artifact_name: str
) -> dict[str, Any]:
    snapshot = exact_fields(
        value,
        {
            "root",
            "schema",
            "source_tree",
            "manifest_size",
            "manifest_sha256",
            "artifacts",
        },
        "bundle snapshot",
    )
    require(
        snapshot["schema"] in {sealed_artifacts.SCHEMA_V1, sealed_artifacts.SCHEMA_V2},
        "bundle snapshot schema differs",
    )
    require(snapshot["source_tree"] == source_tree, "bundle snapshot tree differs")
    require(
        isinstance(snapshot["root"], str)
        and Path(snapshot["root"]).is_absolute()
        and Path(snapshot["root"]).resolve(strict=False) == Path(snapshot["root"])
        and not any(item in snapshot["root"] for item in "\x00\n\r\t"),
        "bundle snapshot root differs",
    )
    uint(snapshot["manifest_size"], positive=True)
    require(
        isinstance(snapshot["manifest_sha256"], str)
        and DIGEST.fullmatch(snapshot["manifest_sha256"]),
        "bundle snapshot manifest digest differs",
    )
    artifacts = snapshot["artifacts"]
    require(
        isinstance(artifacts, dict) and artifact_name in artifacts,
        f"bundle snapshot lacks {artifact_name}",
    )
    record_fields = {"name", "path", "size", "mode", "sha256"}
    if snapshot["schema"] == sealed_artifacts.SCHEMA_V2:
        record_fields.add("allocator_build_identity")
    for name, raw in artifacts.items():
        record = exact_fields(raw, record_fields, "bundle artifact")
        require(
            isinstance(name, str)
            and sealed_artifacts.NAME_PATTERN.fullmatch(name)
            and record["name"] == name
            and record["path"] == name,
            "bundle artifact identity differs",
        )
        uint(record["size"])
        require(record["mode"] == "0555", "bundle artifact mode differs")
        require(
            isinstance(record["sha256"], str) and DIGEST.fullmatch(record["sha256"]),
            "bundle artifact digest differs",
        )
    return snapshot


def _bundle_claim(snapshot: dict[str, Any], artifact_name: str) -> dict[str, str]:
    if artifact_name == "cogniviumd":
        return {
            "manifest_sha256": snapshot["manifest_sha256"],
            "cogniviumd_sha256": snapshot["artifacts"][artifact_name]["sha256"],
        }
    require(
        artifact_name == "grpc_performance_live",
        "performance consumer artifact differs",
    )
    return {
        "manifest_sha256": snapshot["manifest_sha256"],
        "binary_sha256": snapshot["artifacts"][artifact_name]["sha256"],
    }


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for name, value in pairs:
        require(name not in result, f"duplicate JSON field: {name}")
        result[name] = value
    return result


def read_sample(path: Path) -> dict[str, Any]:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise GrpcPerformanceError(f"cannot stat sample {path}: {error}") from error
    require(
        stat.S_ISREG(metadata.st_mode)
        and not stat.S_ISLNK(metadata.st_mode)
        and metadata.st_nlink == 1
        and metadata.st_size <= MAXIMUM_SAMPLE_BYTES,
        f"sample metadata differs: {path}",
    )
    try:
        raw = path.read_bytes()
        value = json.loads(raw, object_pairs_hook=_strict_object)
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise GrpcPerformanceError(f"cannot decode sample {path}: {error}") from error
    require(isinstance(value, dict), "sample root differs")
    require(raw == canonical_json(value), f"sample is not canonical: {path}")
    sample_metrics(value)
    return value


def write_sample(path: Path, value: dict[str, Any]) -> None:
    require(not os.path.lexists(path), f"sample output already exists: {path}")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    raw = canonical_json(value)
    require(len(raw) <= MAXIMUM_SAMPLE_BYTES, "sample exceeds size bound")
    with path.open("xb") as output:
        output.write(raw)
        output.flush()
        os.fsync(output.fileno())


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
    require(root.is_dir() and not root.is_symlink(), "evidence root differs")
    expected_files = {
        path.relative_to(root).as_posix() for path in expected_sample_paths(root, pairs)
    }
    if manifest:
        expected_files.add("manifest.json")
    actual_files: set[str] = set()
    actual_directories: set[str] = set()
    for path in root.rglob("*"):
        metadata = path.lstat()
        require(not stat.S_ISLNK(metadata.st_mode), "evidence contains a link")
        relative = path.relative_to(root).as_posix()
        if stat.S_ISDIR(metadata.st_mode):
            actual_directories.add(relative)
        elif stat.S_ISREG(metadata.st_mode):
            require(metadata.st_nlink == 1, "evidence file has multiple links")
            actual_files.add(relative)
        else:
            raise GrpcPerformanceError("evidence contains an unsupported file type")
    require(actual_files == expected_files, "evidence files differ")
    require(
        actual_directories == expected_directories(pairs), "evidence directories differ"
    )


def file_inventory(root: Path, paths: list[Path]) -> list[dict[str, Any]]:
    result = []
    for path in sorted(paths):
        require(path.is_file() and not path.is_symlink(), "evidence file differs")
        result.append(
            {
                "path": path.relative_to(root).as_posix(),
                "size": path.stat().st_size,
                "sha256": sha256(path),
            }
        )
    return result


def new_staging(output: Path) -> Path:
    require(output.is_absolute(), "evidence output must be absolute")
    parent = output.parent.resolve(strict=True)
    require(parent.is_dir() and not parent.is_symlink(), "output parent differs")
    require(not os.path.lexists(output), "output already exists")
    return Path(
        tempfile.mkdtemp(prefix=f".{output.name}.staging.", dir=parent)
    ).resolve()


def _finite(value: Any) -> float:
    require(
        isinstance(value, (int, float)) and not isinstance(value, bool),
        "expected finite number",
    )
    parsed = float(value)
    require(math.isfinite(parsed), "number is not finite")
    return parsed


def _load_average(value: Any, label: str) -> None:
    require(
        isinstance(value, list) and len(value) == 3, f"{label} load average differs"
    )
    require(
        all(_finite(item) >= 0.0 for item in value), f"{label} load average differs"
    )


def _pressure_class(text: str, name: str) -> dict[str, float]:
    records: dict[str, dict[str, float]] = {}
    for line in text.splitlines():
        fields = line.split()
        require(
            len(fields) == 5 and fields[0] in {"some", "full"},
            "pressure record differs",
        )
        require(fields[0] not in records, "duplicate pressure class")
        values: dict[str, float] = {}
        for field in fields[1:]:
            key, separator, raw = field.partition("=")
            require(
                separator == "="
                and key in {"avg10", "avg60", "avg300", "total"}
                and key not in values,
                "pressure field differs",
            )
            try:
                number = float(raw)
            except ValueError as error:
                raise GrpcPerformanceError("pressure value differs") from error
            require(math.isfinite(number) and number >= 0.0, "pressure value differs")
            values[key] = number
        require(
            set(values) == {"avg10", "avg60", "avg300", "total"},
            "pressure fields differ",
        )
        records[fields[0]] = values
    require(name in records, f"pressure {name} class is absent")
    return records[name]


def _pressure_capture(value: Any, label: str) -> bool:
    capture = exact_fields(value, {"cpu", "io", "memory"}, f"{label} pressure")
    selected = {}
    for resource, class_name in (("cpu", "some"), ("io", "full"), ("memory", "full")):
        text = capture[resource]
        require(
            isinstance(text, str)
            and text
            and len(text.encode()) <= 64 * 1024
            and "\x00" not in text,
            f"{label} {resource} pressure differs",
        )
        selected[resource] = _pressure_class(text, class_name)
    return all(
        values[window] <= 5.0
        for values in selected.values()
        for window in ("avg10", "avg60")
    )


def _production_environment(value: Any, pairs: int) -> tuple[dict[str, Any], bool]:
    environment = exact_fields(
        value,
        {
            "cgroup_authority",
            "load_average_start",
            "load_average_end",
            "pressure_start",
            "pressure_end",
            "pair_admission",
        },
        "production environment",
    )
    authority = environment["cgroup_authority"]
    try:
        eligible = allocator_pressure.environment_preconditions(authority)
    except allocator_pressure.PressureError as error:
        raise GrpcPerformanceError(f"invalid cgroup authority: {error}") from error
    require(eligible, "production cgroup authority is not eligible")
    require(
        authority["architecture"] == "x86_64", "native x86-64 authority is required"
    )
    _load_average(environment["load_average_start"], "start")
    _load_average(environment["load_average_end"], "end")
    start_admissible = _pressure_capture(environment["pressure_start"], "start")
    end_admissible = _pressure_capture(environment["pressure_end"], "end")
    accepted = start_admissible and end_admissible
    admissions = environment["pair_admission"]
    require(
        isinstance(admissions, list) and len(admissions) == pairs,
        "pair pressure admission count differs",
    )
    for ordinal, raw in enumerate(admissions):
        record = exact_fields(
            raw, {"ordinal", "before", "after", "admissible"}, "pair admission"
        )
        require(record["ordinal"] == ordinal, "pair admission ordinal differs")
        before_admissible = _pressure_capture(record["before"], "pair before")
        after_admissible = _pressure_capture(record["after"], "pair after")
        observed = before_admissible and after_admissible
        require(record["admissible"] is observed, "pair admission decision differs")
        accepted = accepted and observed
    return authority, accepted


def _local_environment(value: Any) -> None:
    environment = exact_fields(
        value,
        {"host_exclusive", "cgroup_sample_available"},
        "local environment",
    )
    require(
        environment["host_exclusive"] is False
        and environment["cgroup_sample_available"] is False,
        "local environment claimed certification authority",
    )


def _bind_production_samples(
    samples: list[dict[str, Any]], authority: dict[str, Any]
) -> None:
    try:
        mount = allocator_pressure.canonical_path(
            authority["cgroup_mount"], exists=False
        )
        parent = allocator_pressure.canonical_path(
            authority["delegated_parent"], exists=False
        )
        relative_parent = parent.relative_to(mount)
        delegated = allocator_cgroup.mounted_membership(
            authority["cgroup_filesystem_root"], relative_parent
        )
        parent_cpus = set(allocator_cgroup.cpu_list(authority["parent_cpus_effective"]))
        parent_mems = set(allocator_cgroup.cpu_list(authority["parent_mems_effective"]))
    except (
        ValueError,
        allocator_cgroup.CgroupError,
        allocator_pressure.PressureError,
    ) as error:
        raise GrpcPerformanceError(
            f"invalid delegated cgroup authority: {error}"
        ) from error
    leaves: set[str] = set()
    for sample in samples:
        parsed = validate_cgroups(sample["cgroups"])
        require(
            parsed["driver"] == authority["driver_cgroup"], "driver membership differs"
        )
        require(
            parsed["server_cpus"] | parsed["load_cpus"] == parent_cpus,
            "dual-leaf CPU sets do not cover the exclusive parent",
        )
        require(
            parsed["mems"] == parent_mems, "dual-leaf memory nodes differ from parent"
        )
        for role in ("server", "load"):
            leaf = parsed[f"{role}_leaf"]
            require(
                str(PurePosixPath(leaf).parent) == delegated,
                f"{role} leaf is not a direct delegated child",
            )
            require(leaf not in leaves, "performance samples reused a cgroup leaf")
            leaves.add(leaf)


def _load_evidence_samples(
    root: Path, pairs: int
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    warmups = {arm: read_sample(root / "warmup" / f"{arm}.json") for arm in ARMS}
    measured = []
    for ordinal in range(pairs):
        measured.append(
            {
                "ordinal": ordinal,
                **{
                    arm: read_sample(root / "samples" / f"{ordinal:02}" / f"{arm}.json")
                    for arm in ARMS
                },
            }
        )
    return warmups, measured


def _oracle_equal(left: dict[str, Any], right: dict[str, Any]) -> bool:
    return all(
        all(
            left["workloads"][name][field] == right["workloads"][name][field]
            for field in (
                "completed_queries",
                "rows",
                "pages",
                "payload_bytes",
                "oracle_digest",
            )
        )
        for name in WORKLOADS
    )


def _bind_samples_to_inputs(
    warmups: dict[str, dict[str, Any]],
    measured: list[dict[str, Any]],
    source_tree: str,
    daemon: dict[str, Any],
    consumer: dict[str, Any],
) -> list[dict[str, Any]]:
    require(
        all(
            sample["arm"] == arm and sample["ordinal"] == -1 and sample["warmup"]
            for arm, sample in warmups.items()
        ),
        "warmup identity differs",
    )
    require(_oracle_equal(warmups["http"], warmups["grpc"]), "warmup oracle differs")
    all_samples = [
        *warmups.values(),
        *(sample for pair in measured for sample in (pair["http"], pair["grpc"])),
    ]
    daemon_claim = _bundle_claim(daemon, "cogniviumd")
    consumer_claim = _bundle_claim(consumer, "grpc_performance_live")
    for sample in all_samples:
        require(sample["source_tree"] == source_tree, "sample source tree differs")
        require(sample["daemon_bundle"] == daemon_claim, "sample daemon bundle differs")
        require(
            sample["consumer_bundle"] == consumer_claim,
            "sample consumer bundle differs",
        )
    return all_samples


def _decision(
    mode: str,
    measured: list[dict[str, Any]],
    all_samples: list[dict[str, Any]],
    environment: dict[str, Any],
) -> dict[str, Any]:
    decision = evaluate_pairs(measured, mode=mode)
    if mode == "local-characterization":
        _local_environment(environment)
        require(
            all(sample["cgroups"] is None for sample in all_samples),
            "local evidence contains cgroup claims",
        )
        decision["admission_pass"] = False
        return decision
    authority, admission = _production_environment(environment, len(measured))
    _bind_production_samples(all_samples, authority)
    decision["admission_pass"] = admission
    decision["certification_eligible"] = (
        decision["certification_eligible"] and admission
    )
    decision["certification_pass"] = (
        decision["certification_eligible"] and decision["passed"]
    )
    return decision


def finalize(
    *,
    daemon_root: str,
    consumer_root: str,
    source_tree: str,
    mode: str,
    staging: str,
    output: str,
    pairs: int,
    environment: dict[str, Any],
) -> dict[str, Any]:
    require(mode in MODES, "performance mode differs")
    uint(pairs, positive=True)
    minimum = 1 if mode == "local-characterization" else MINIMUM_CERTIFICATION_PAIRS
    require(minimum <= pairs <= MAXIMUM_CERTIFICATION_PAIRS, "pair count differs")
    require(TREE.fullmatch(source_tree) is not None, "source tree differs")
    staging_path = Path(staging).resolve(strict=True)
    output_path = Path(output).resolve(strict=False)
    require(Path(staging) == staging_path, "staging path is not canonical")
    require(
        Path(output) == output_path and output_path.is_absolute(), "output path differs"
    )
    require(staging_path.is_dir() and not staging_path.is_symlink(), "staging differs")
    require(not os.path.lexists(output_path), "output already exists")
    require(
        staging_path.parent == output_path.parent,
        "staging and output filesystems differ",
    )

    daemon = bundle_snapshot(daemon_root, source_tree, "cogniviumd")
    consumer = bundle_snapshot(consumer_root, source_tree, "grpc_performance_live")
    validate_staging_closure(staging_path, pairs, manifest=False)
    sample_paths = expected_sample_paths(staging_path, pairs)
    warmups, measured = _load_evidence_samples(staging_path, pairs)
    all_samples = _bind_samples_to_inputs(
        warmups, measured, source_tree, daemon, consumer
    )
    decision = _decision(mode, measured, all_samples, environment)
    manifest = {
        "schema": SCHEMA,
        "mode": mode,
        "source_tree": source_tree,
        "order": "warmup=http,grpc;even=http,grpc;odd=grpc,http",
        "warmup_pairs": 1,
        "measured_pairs": pairs,
        "bundles": {"daemon": daemon, "consumer": consumer},
        "environment": environment,
        "decision": decision,
        "files": file_inventory(staging_path, sample_paths),
    }
    manifest_path = staging_path / "manifest.json"
    with manifest_path.open("xb") as target:
        target.write(canonical_json(manifest))
        target.flush()
        os.fsync(target.fileno())
    validate_staging_closure(staging_path, pairs, manifest=True)
    require(
        bundle_snapshot(daemon_root, source_tree, "cogniviumd") == daemon,
        "daemon bundle changed during finalization",
    )
    require(
        bundle_snapshot(consumer_root, source_tree, "grpc_performance_live")
        == consumer,
        "consumer bundle changed during finalization",
    )
    try:
        allocator_pressure.publish_readonly(staging_path, output_path)
    except allocator_pressure.PressureError as error:
        raise GrpcPerformanceError(f"cannot publish evidence: {error}") from error
    verify(str(output_path), live_bundles=True)
    return manifest


def _read_manifest(path: Path) -> dict[str, Any]:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise GrpcPerformanceError(f"cannot stat evidence manifest: {error}") from error
    require(
        stat.S_ISREG(metadata.st_mode)
        and not stat.S_ISLNK(metadata.st_mode)
        and metadata.st_nlink == 1
        and metadata.st_size <= MAXIMUM_SAMPLE_BYTES,
        "evidence manifest metadata differs",
    )
    try:
        raw = path.read_bytes()
        value = json.loads(raw, object_pairs_hook=_strict_object)
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise GrpcPerformanceError(
            f"cannot decode evidence manifest: {error}"
        ) from error
    require(isinstance(value, dict), "evidence manifest root differs")
    require(raw == canonical_json(value), "evidence manifest is not canonical")
    return value


def verify(root: str, *, live_bundles: bool = False) -> dict[str, Any]:
    evidence = Path(root).resolve(strict=True)
    require(Path(root) == evidence, "evidence path is not canonical")
    require(evidence.is_dir() and not evidence.is_symlink(), "evidence root differs")
    require(
        stat.S_IMODE(evidence.stat().st_mode) == 0o555, "evidence root is not readonly"
    )
    manifest_path = evidence / "manifest.json"
    manifest = exact_fields(
        _read_manifest(manifest_path),
        {
            "schema",
            "mode",
            "source_tree",
            "order",
            "warmup_pairs",
            "measured_pairs",
            "bundles",
            "environment",
            "decision",
            "files",
        },
        "evidence manifest",
    )
    require(
        stat.S_IMODE(manifest_path.stat().st_mode) == 0o444, "manifest is not readonly"
    )
    require(manifest["schema"] == SCHEMA, "evidence schema differs")
    require(manifest["mode"] in MODES, "evidence mode differs")
    require(
        isinstance(manifest["source_tree"], str)
        and TREE.fullmatch(manifest["source_tree"]),
        "evidence source tree differs",
    )
    require(
        manifest["order"] == "warmup=http,grpc;even=http,grpc;odd=grpc,http"
        and manifest["warmup_pairs"] == 1,
        "evidence execution order differs",
    )
    pairs = uint(manifest["measured_pairs"], positive=True)
    minimum = (
        1
        if manifest["mode"] == "local-characterization"
        else MINIMUM_CERTIFICATION_PAIRS
    )
    require(
        minimum <= pairs <= MAXIMUM_CERTIFICATION_PAIRS, "evidence pair count differs"
    )
    bundles = exact_fields(
        manifest["bundles"], {"daemon", "consumer"}, "evidence bundles"
    )
    daemon = _validate_bundle_snapshot(
        bundles["daemon"], manifest["source_tree"], "cogniviumd"
    )
    consumer = _validate_bundle_snapshot(
        bundles["consumer"], manifest["source_tree"], "grpc_performance_live"
    )

    expected_paths = {
        path.relative_to(evidence).as_posix()
        for path in expected_sample_paths(evidence, pairs)
    }
    inventory = manifest["files"]
    require(isinstance(inventory, list), "evidence inventory differs")
    seen: set[str] = set()
    for raw in inventory:
        item = exact_fields(raw, {"path", "size", "sha256"}, "inventory entry")
        relative = item["path"]
        require(
            isinstance(relative, str)
            and relative in expected_paths
            and relative not in seen,
            "inventory path differs",
        )
        seen.add(relative)
        path = evidence / relative
        require(path.is_file() and not path.is_symlink(), "inventory file differs")
        metadata = path.stat()
        require(
            metadata.st_nlink == 1
            and stat.S_IMODE(metadata.st_mode) == 0o444
            and metadata.st_size == uint(item["size"])
            and isinstance(item["sha256"], str)
            and DIGEST.fullmatch(item["sha256"])
            and sha256(path) == item["sha256"],
            f"inventory digest or mode differs: {relative}",
        )
    require(seen == expected_paths, "evidence inventory is incomplete")
    validate_staging_closure(evidence, pairs, manifest=True)
    for path in evidence.rglob("*"):
        if path.is_dir():
            require(
                stat.S_IMODE(path.stat().st_mode) == 0o555,
                "evidence directory is writable",
            )
    warmups, measured = _load_evidence_samples(evidence, pairs)
    all_samples = _bind_samples_to_inputs(
        warmups, measured, manifest["source_tree"], daemon, consumer
    )
    require(
        _decision(manifest["mode"], measured, all_samples, manifest["environment"])
        == manifest["decision"],
        "evidence decision differs",
    )
    if live_bundles:
        require(
            bundle_snapshot(daemon["root"], manifest["source_tree"], "cogniviumd")
            == daemon,
            "live daemon bundle differs",
        )
        require(
            bundle_snapshot(
                consumer["root"], manifest["source_tree"], "grpc_performance_live"
            )
            == consumer,
            "live consumer bundle differs",
        )
    return {
        "schema": SCHEMA,
        "mode": manifest["mode"],
        "source_tree": manifest["source_tree"],
        "pairs": pairs,
        "certification_eligible": manifest["decision"]["certification_eligible"],
        "certification_pass": manifest["decision"]["certification_pass"],
    }
