"""Bounded offline validation of real Engine Retention paired evidence."""
import argparse
import hashlib
import json
from pathlib import Path
import re

import cargo_artifact

CASES = ["empty", "linked-resident", "linked-external"]
REQUEST = {"deadline_ms", "maximum_workspace_bytes", "maximum_external_scratch_bytes",
           "maximum_combined_device_bytes", "maximum_operation_memory_bytes", "maximum_candidates",
           "maximum_logical_io_bytes", "maximum_device_io_bytes", "maximum_metadata_operations"}
IO = {"admitted_data_bytes", "data_operations", "completed_data_bytes", "completed_read_bytes",
      "completed_write_bytes", "completed_unclassified_bytes", "metadata_operations",
      "bootstrap_metadata_operations", "failed_operations", "cancelled_operations"}
HEADER = {"kind", "schema", "mode", "pairs", "cases", "candidate_participants", "parent_pid",
          "environment", "topology", "default_eligible", "opt_level", "debug_assertions",
          "source_revision", "source_dirty", "request", "actor_timeout_seconds"}
ARM = {"kind", "schema", "case", "pair", "arm", "pid", "copy_ns", "success", "child_status", "report", "report_error"}
REPORT = {"schema", "case", "arm", "pid", "success", "elapsed_ns", "input_head", "request",
          "memory_before", "memory_after", "parent_memory", "process_io", "operation_io", "ready", "manifest", "failure",
          "configuration", "query_witness"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def fields(value, expected):
    require(isinstance(value, dict) and set(value) == expected, "closed evidence fields differ")
    if "schema" in expected:
        require(type(value["schema"]) is int and value["schema"] == 1, "invalid schema")


def uint(value, positive=False):
    require(type(value) is int and (1 if positive else 0) <= value <= 2**64 - 1, "invalid u64")
    return value


def distribution(samples):
    ordered = sorted(samples)
    def percentile(n):
        return ordered[(len(samples) * n + 99) // 100 - 1]
    return {"samples_ns": samples, "p50_ns": percentile(50), "p95_ns": percentile(95), "p99_ns": percentile(99)}


def interval(old, new):
    differences = [b / a - 1.0 for a, b in zip(old, new)]
    seed, draws, mask = 0x752EADE3AE79ABC1, [], 2**64 - 1
    for _ in range(2000):
        total = 0.0
        for _ in old:
            seed ^= (seed << 13) & mask
            seed ^= seed >> 7
            seed ^= (seed << 17) & mask
            total += differences[seed % len(old)]
        draws.append(total / len(old))
    draws.sort()
    return {"mean_relative_change": sum(differences) / len(old), "lower": draws[49], "upper": draws[1949], "replicates": 2000}


def load(path):
    result, total = [], 0
    with Path(path).open("rb") as source:
        while line := source.readline(256 * 1024 + 1):
            total += len(line)
            require(len(line) <= 256 * 1024 and total <= 16 * 1024 * 1024
                    and line.endswith(b"\n") and len(result) < 185, "truncated or oversized series")
            result.append(json.loads(line, object_pairs_hook=cargo_artifact.unique_object))
    return result


def validate_report(frame, header, seen):
    fields(frame, ARM)
    require(frame["kind"] == "arm" and frame["schema"] == 1 and frame["success"] is True
            and frame["child_status"] == "exit status: 0" and frame["report_error"] is None, "failed actor")
    pid = uint(frame["pid"], True)
    require(pid not in seen and pid != header["parent_pid"], "non-independent actor PID")
    seen.add(pid)
    uint(frame["copy_ns"], True)
    report = frame["report"]
    fields(report, REPORT)
    for name in ["case", "arm", "pid", "schema", "success"]:
        require(report[name] == frame[name] and type(report[name]) is type(frame[name]), "actor identity drift")
    uint(report["elapsed_ns"], True)
    uint(report["input_head"], True)
    require(report["request"] == header["request"] and report["failure"] is None, "request drift or failed report")
    fields(report["configuration"], {"sort_policy", "build_sync_participants"})
    config = report["configuration"]
    require(config["build_sync_participants"] == (None if frame["arm"] == "immediate" else 4), "publication configuration differs")
    require(isinstance(config["sort_policy"], dict) and config["sort_policy"].get("maximum_records_per_run")
            == (2 if frame["case"] == "linked-external" else 65536), "sort configuration differs")
    fields(report["query_witness"], {"due_artifacts", "chunks", "claims"})
    groups = {"empty": 0, "linked-resident": 8, "linked-external": 32}[frame["case"]]
    require(all(uint(value) == groups for value in report["query_witness"].values()), "independent query witness differs")
    for key in ["memory_before", "memory_after"]:
        value = report[key]
        fields(value, {"rss_bytes", "high_water_bytes"})
        require(uint(value["high_water_bytes"], True) >= uint(value["rss_bytes"], True), "invalid RSS observation")
    require(report["memory_after"]["high_water_bytes"] >= report["memory_before"]["high_water_bytes"], "RSS high water regressed")
    memory = report["parent_memory"]
    fields(memory, {"used", "peak", "limit"})
    require(uint(memory["used"]) <= uint(memory["peak"]) <= uint(memory["limit"], True), "parent budget exceeded")
    fields(report["process_io"], {"storage_bytes", "read_write_calls"})
    for values in report["process_io"].values():
        require(isinstance(values, list) and len(values) == 2, "invalid process I/O pair")
        for value in values:
            uint(value)
    io = report["operation_io"]
    fields(io, IO)
    for value in io.values():
        uint(value)
    require(io["failed_operations"] == io["cancelled_operations"] == io["completed_unclassified_bytes"] == 0, "failed or unclassified operation")
    require(io["completed_data_bytes"] == io["completed_read_bytes"] + io["completed_write_bytes"]
            <= io["admitted_data_bytes"] <= header["request"]["maximum_device_io_bytes"], "byte account violated")
    require(io["metadata_operations"] <= header["request"]["maximum_metadata_operations"], "metadata cap violated")
    require(isinstance(report["manifest"], dict) and isinstance(report["ready"], dict), "missing output proof")
    require(len(report["manifest"].get("body", {}).get("files", {})) == 8, "not eight final files")
    ready, manifest = report["ready"], report["manifest"]
    binding = ready.get("artifact")
    require(ready.get("state") == "ready" and isinstance(binding, dict)
            and binding.get("manifest_digest") == manifest.get("manifest_digest")
            and binding.get("total_bytes") == manifest["body"].get("total_bytes")
            and binding.get("verification", {}).get("full_artifact") is True, "Ready proof differs")
    uint(binding["total_bytes"], True)
    return report


def validate(frames):
    require(bool(frames), "missing provenance")
    header = frames[0]
    fields(header, HEADER)
    require(header["kind"] == "provenance" and header["schema"] == 1
            and header["mode"] in {"smoke", "formal"}, "invalid provenance")
    count = 30 if header["mode"] == "formal" else 1
    require(type(header["pairs"]) is int and header["pairs"] == count and header["cases"] == CASES
            and header["candidate_participants"] == 4 and header["default_eligible"] is False
            and header["actor_timeout_seconds"] == 120, "frozen matrix differs")
    uint(header["parent_pid"], True)
    fields(header["environment"], {"architecture", "timestamp", "kernel", "cpu", "compiler", "devices",
                                   "mount", "cache_state", "host_exclusive", "hardware_counters"})
    require(header["environment"]["architecture"] in {"x86_64", "aarch64"}
            and header["environment"]["host_exclusive"] is False, "unproven environment")
    for key, value in header["environment"].items():
        if key != "host_exclusive":
            require(isinstance(value, str) and 0 < len(value) <= 128 * 1024, "missing environment observation")
    require(not {"tmpfs", "ramfs"}.intersection(header["environment"]["mount"].split()), "volatile mount")
    fields(header["topology"], {"mount_major_minor", "devices"})
    require(isinstance(header["topology"]["devices"], list) and 1 <= len(header["topology"]["devices"]) <= 64, "missing block topology")
    fields(header["request"], REQUEST)
    for value in header["request"].values():
        uint(value, True)
    require(header["request"]["deadline_ms"] == 30_000, "original deadline changed")
    if header["mode"] == "formal":
        require(header["opt_level"] == "3" and header["debug_assertions"] is False
                and header["source_dirty"] == "false" and isinstance(header["source_revision"], str)
                and re.fullmatch(r"[0-9a-f]{40}", header["source_revision"]), "formal profile/source missing")
    require(len(frames) == 2 + 3 * (count * 2 + 1), "incomplete or surplus matrix")
    cursor, seen, reports = 1, set(), []
    for case in CASES:
        samples = {"immediate": [], "batched4": []}
        peaks = {"immediate": [], "batched4": []}
        for pair in range(count):
            previous = None
            for arm in (["immediate", "batched4"] if pair % 2 == 0 else ["batched4", "immediate"]):
                frame = frames[cursor]
                cursor += 1
                require(frame.get("case") == case and type(frame.get("pair")) is int
                        and frame["pair"] == pair and frame.get("arm") == arm, "paired order differs")
                value = validate_report(frame, header, seen)
                if previous is not None:
                    for key in ["input_head", "request", "ready", "manifest", "operation_io"]:
                        require(previous[key] == value[key], "paired input/output/account drift")
                    require(previous["configuration"]["sort_policy"] == value["configuration"]["sort_policy"], "paired sort policy drift")
                previous = value
                samples[arm].append(value["elapsed_ns"])
                peaks[arm].append(value["memory_after"]["high_water_bytes"])
        summary = frames[cursor]
        cursor += 1
        fields(summary, {"kind", "schema", "case", "samples", "immediate", "batched4", "relative_ci95"})
        ci = interval(samples["immediate"], samples["batched4"])
        require(summary["kind"] == "case_summary" and summary["schema"] == 1 and summary["case"] == case
                and uint(summary["samples"], True) == count, "case summary differs")
        for arm in samples:
            require(summary[arm] == distribution(samples[arm]), "case distribution differs")
        fields(summary["relative_ci95"], set(ci))
        require(all(abs(summary["relative_ci95"][key] - value) <= 1e-12 for key, value in ci.items()), "paired interval differs")
        wall_pass = ci["upper"] < 0 and summary["batched4"]["p95_ns"] <= summary["immediate"]["p95_ns"]
        reports.append({"case": case, "samples": count, "immediate": summary["immediate"], "batched4": summary["batched4"],
                        "relative_ci95": ci, "numeric_wall_pass": wall_pass, "process_high_water_bytes": peaks})
    final = frames[cursor]
    fields(final, {"kind", "schema", "complete", "expected_arms", "recorded_arms", "failure", "default_eligible"})
    require(final["kind"] == "summary" and final["schema"] == 1 and final["complete"] is True
            and uint(final["expected_arms"], True) == uint(final["recorded_arms"], True) == 6 * count
            and final["failure"] is None and final["default_eligible"] is False, "series failed or incomplete")
    return {"schema": 1, "mode": header["mode"], "source_revision": header["source_revision"],
            "independent_actors": len(seen), "cases": reports,
            "numeric_wall_pass": count == 30 and all(case["numeric_wall_pass"] for case in reports),
            "default_eligible": False,
            "remaining": ["physical HDD", "exclusive host", "native x64 and ARM64", "scale/RSS/tails", "all L3/N gates"]}


def validate_artifact(artifact, executable):
    require(artifact["executable"] == str(Path(executable).resolve()) and artifact["opt_level"] == "3"
            and artifact["debug_assertions"] is False and artifact["overflow_checks"] is True
            and artifact["test"] is True and artifact["features"] == ["default"], "production artifact differs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("series")
    parser.add_argument("--cargo-json")
    parser.add_argument("--executable")
    args = parser.parse_args()
    frames = load(args.series)
    result = validate(frames)
    if result["mode"] == "formal":
        require(args.cargo_json and args.executable, "formal actual artifact evidence required")
        with open(args.cargo_json) as stream:
            artifact = cargo_artifact.select(stream, "cogniviumdb", "lib-test", detailed=True)
        validate_artifact(artifact, args.executable)
        with open(args.executable, "rb") as stream:
            result["executable_sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 2 if result["mode"] == "formal" and not result["numeric_wall_pass"] else 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, OSError, TypeError, KeyError) as failure:
        print(f"Retention pair rejected: {failure}")
        raise SystemExit(1)
