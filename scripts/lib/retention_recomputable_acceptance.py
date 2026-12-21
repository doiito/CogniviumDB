"""Strict offline validation for ADR-0481 recomputable-run Engine evidence."""
import argparse
import copy
import json
from pathlib import Path
import re

import cargo_artifact
import retention_pair_acceptance as common

from file_sha256 import sha256_stream

CASES = ["empty", "linked-resident", "linked-external"]
ARMS = ["durable", "recomputable"]
IO = common.IO
PHYSICAL = {"scratch_runs_created", "scratch_runs_verified", "scratch_runs_removed",
            "scratch_file_sync_calls", "scratch_directory_sync_calls",
            "recomputable_run_sync_skips", "scratch_workspaces_created",
            "scratch_workspaces_removed", "scratch_workspace_parent_syncs_completed",
            "scratch_owner_markers_installed", "scratch_peak_live_run_files",
            "scratch_peak_live_run_bytes"}
PRESSURE_LINE = {"avg10", "avg60", "avg300", "total_micros"}
PRESSURE = {"some", "full"}
BLOCK_STAT = {"reads_completed", "sectors_read", "read_millis", "writes_completed",
              "sectors_written", "write_millis", "io_millis", "weighted_io_millis"}
HEADER = {"kind", "schema", "mode", "pairs", "cases", "parent_pid", "environment",
          "topology", "default_eligible", "opt_level", "debug_assertions",
          "source_revision", "source_dirty", "request", "actor_timeout_seconds",
          "pressure_limit_percent", "preflight_io_pressure"}
ARM = {"kind", "schema", "case", "pair", "arm", "pid", "copy_ns", "success",
       "child_status", "report", "report_error", "io_pressure_before", "io_pressure_after"}
REPORT = {"schema", "case", "arm", "pid", "success", "elapsed_ns", "input_head",
          "request", "configuration", "query_witness", "memory_before", "memory_after",
          "parent_memory", "process_io", "block_io", "operation_io",
          "physical_observation", "ready", "manifest", "failure"}

require = common.require
fields = common.fields
uint = common.uint
distribution = common.distribution
interval = common.interval
load = common.load
validate_artifact = common.validate_artifact


def pressure(value):
    fields(value, PRESSURE)
    for line in value.values():
        fields(line, PRESSURE_LINE)
        for key in ["avg10", "avg60", "avg300"]:
            require(type(line[key]) in {int, float} and 0 <= line[key] <= 100,
                    "invalid I/O pressure percentage")
        uint(line["total_micros"])
    return value["full"]["avg60"]


def physical(value, case, arm):
    fields(value, PHYSICAL)
    for item in value.values():
        uint(item)
    if case != "linked-external":
        require(all(item == 0 for item in value.values()),
                "resident workload reported scratch work")
        return
    expected_syncs, expected_skips = ((72, 0) if arm == "durable" else (4, 68))
    require(value["scratch_runs_created"] == value["scratch_runs_verified"] == 68
            and value["scratch_runs_removed"] == 64
            and value["scratch_file_sync_calls"] == expected_syncs
            and value["recomputable_run_sync_skips"] == expected_skips
            and value["scratch_workspaces_created"] == 4
            and value["scratch_workspaces_removed"] == 4
            and value["scratch_workspace_parent_syncs_completed"] == 4
            and value["scratch_owner_markers_installed"] == 4
            and value["scratch_directory_sync_calls"] == 8
            and value["scratch_peak_live_run_files"] > 0
            and value["scratch_peak_live_run_bytes"] > 0,
            "external physical observation violates frozen oracle")


def operation_io(value, request):
    fields(value, IO)
    for item in value.values():
        uint(item)
    require(value["failed_operations"] == value["cancelled_operations"]
            == value["completed_unclassified_bytes"] == 0,
            "failed or unclassified operation")
    require(value["completed_data_bytes"]
            == value["completed_read_bytes"] + value["completed_write_bytes"]
            <= value["admitted_data_bytes"] <= request["maximum_device_io_bytes"],
            "device byte account violated")
    require(value["metadata_operations"] <= request["maximum_metadata_operations"],
            "metadata cap violated")


def block_io(value):
    fields(value, {"stats"})
    require(isinstance(value["stats"], list) and 1 <= len(value["stats"]) <= 64,
            "missing bounded block-device deltas")
    names = []
    for entry in value["stats"]:
        require(isinstance(entry, list) and len(entry) == 2
                and isinstance(entry[0], str) and entry[0], "invalid block delta identity")
        names.append(entry[0])
        fields(entry[1], BLOCK_STAT)
        for item in entry[1].values():
            uint(item)
    require(names == sorted(set(names)), "block deltas are duplicated or unordered")


def validate_report(frame, header, seen):
    fields(frame, ARM)
    require(frame["kind"] == "arm" and frame["success"] is True
            and frame["child_status"] == "exit status: 0" and frame["report_error"] is None,
            "failed actor")
    pid = uint(frame["pid"], True)
    require(pid not in seen and pid != header["parent_pid"], "non-independent actor PID")
    seen.add(pid)
    uint(frame["copy_ns"], True)
    before_pressure = pressure(frame["io_pressure_before"])
    after_pressure = pressure(frame["io_pressure_after"])
    report = frame["report"]
    fields(report, REPORT)
    for name in ["case", "arm", "pid", "schema", "success"]:
        require(report[name] == frame[name] and type(report[name]) is type(frame[name]),
                "actor identity drift")
    uint(report["elapsed_ns"], True)
    uint(report["input_head"], True)
    require(report["request"] == header["request"] and report["failure"] is None,
            "request drift or failed report")
    config = report["configuration"]
    fields(config, {"sort_policy", "build_sync_participants", "build_recomputable_sort_runs"})
    require(config["build_sync_participants"] is None
            and config["build_recomputable_sort_runs"] is (frame["arm"] == "recomputable"),
            "durability controls are not independent")
    require(isinstance(config["sort_policy"], dict)
            and config["sort_policy"].get("maximum_records_per_run")
            == (2 if frame["case"] == "linked-external" else 65536)
            and config["sort_policy"].get("scratch_run_durability", "durable") == frame["arm"],
            "effective sort policy differs")
    fields(report["query_witness"], {"due_artifacts", "chunks", "claims"})
    groups = {"empty": 0, "linked-resident": 8, "linked-external": 32}[frame["case"]]
    require(all(uint(value) == groups for value in report["query_witness"].values()),
            "independent query witness differs")
    for key in ["memory_before", "memory_after"]:
        value = report[key]
        fields(value, {"rss_bytes", "high_water_bytes"})
        require(uint(value["high_water_bytes"], True) >= uint(value["rss_bytes"], True),
                "invalid RSS observation")
    require(report["memory_after"]["high_water_bytes"]
            >= report["memory_before"]["high_water_bytes"], "RSS high water regressed")
    memory = report["parent_memory"]
    fields(memory, {"used", "peak", "limit"})
    require(uint(memory["used"]) == 0 and memory["used"] <= uint(memory["peak"])
            <= uint(memory["limit"], True), "parent memory receipt violated")
    fields(report["process_io"], {"storage_bytes", "read_write_calls"})
    for pair in report["process_io"].values():
        require(isinstance(pair, list) and len(pair) == 2, "invalid process I/O pair")
        for item in pair:
            uint(item)
    block_io(report["block_io"])
    operation_io(report["operation_io"], header["request"])
    physical(report["physical_observation"], frame["case"], frame["arm"])
    manifest, ready = report["manifest"], report["ready"]
    require(isinstance(manifest, dict) and isinstance(ready, dict)
            and len(manifest.get("body", {}).get("files", {})) == 8,
            "final eight-file proof missing")
    binding = ready.get("artifact")
    require(ready.get("state") == "ready" and isinstance(binding, dict)
            and binding.get("manifest_digest") == manifest.get("manifest_digest")
            and binding.get("total_bytes") == manifest["body"].get("total_bytes")
            and binding.get("verification", {}).get("full_artifact") is True
            and isinstance(binding.get("publication_digest"), dict), "Ready proof differs")
    uint(binding["total_bytes"], True)
    return report, max(before_pressure, after_pressure)


def without_publication_digest(ready):
    value = copy.deepcopy(ready)
    require(isinstance(value.get("artifact"), dict)
            and value["artifact"].pop("publication_digest", None) is not None,
            "Ready publication digest missing")
    return value


def paired_equivalent(durable, recomputable, case):
    for key in ["input_head", "request", "manifest", "query_witness", "parent_memory"]:
        require(durable[key] == recomputable[key], f"paired {key} differs")
    require(without_publication_digest(durable["ready"])
            == without_publication_digest(recomputable["ready"]),
            "Ready differs outside strategy digest")
    require(durable["ready"]["artifact"]["publication_digest"]
            != recomputable["ready"]["artifact"]["publication_digest"],
            "strategy-bound publication digest did not differ")
    durable_policy = dict(durable["configuration"]["sort_policy"])
    candidate_policy = dict(recomputable["configuration"]["sort_policy"])
    durable_policy.pop("scratch_run_durability", None)
    candidate_policy.pop("scratch_run_durability", None)
    require(durable_policy == candidate_policy, "sort policy differs outside durability")
    for key in IO - {"metadata_operations"}:
        require(durable["operation_io"][key] == recomputable["operation_io"][key],
                f"paired operation I/O {key} differs")
    expected = 68 if case == "linked-external" else 0
    require(durable["operation_io"]["metadata_operations"]
            == recomputable["operation_io"]["metadata_operations"] + expected,
            "metadata operation delta violates frozen oracle")
    for key in PHYSICAL - {"scratch_file_sync_calls", "recomputable_run_sync_skips"}:
        require(durable["physical_observation"][key]
                == recomputable["physical_observation"][key],
                f"paired physical {key} differs")


def p95(values):
    return sorted(values)[(len(values) * 95 + 99) // 100 - 1]


def validate(frames):
    require(bool(frames), "missing provenance")
    header = frames[0]
    fields(header, HEADER)
    require(header["kind"] == "provenance" and header["mode"] in {"smoke", "formal"},
            "invalid provenance")
    count = 30 if header["mode"] == "formal" else 1
    require(type(header["pairs"]) is int and header["pairs"] == count
            and header["cases"] == CASES and header["default_eligible"] is False
            and header["actor_timeout_seconds"] == 120
            and header["pressure_limit_percent"] == 5.0, "frozen matrix differs")
    uint(header["parent_pid"], True)
    fields(header["environment"], {"architecture", "timestamp", "kernel", "cpu", "compiler",
                                   "devices", "mount", "cache_state", "host_exclusive",
                                   "hardware_counters"})
    require(header["environment"]["architecture"] in {"x86_64", "aarch64"}
            and header["environment"]["host_exclusive"] is False, "unproven environment")
    require(not {"tmpfs", "ramfs"}.intersection(header["environment"]["mount"].split()),
            "volatile mount")
    fields(header["topology"], {"mount_major_minor", "devices"})
    require(isinstance(header["topology"]["devices"], list)
            and 1 <= len(header["topology"]["devices"]) <= 64, "missing block topology")
    fields(header["request"], common.REQUEST)
    for item in header["request"].values():
        uint(item, True)
    require(header["request"]["deadline_ms"] == 30_000, "original deadline changed")
    preflight = pressure(header["preflight_io_pressure"])
    if header["mode"] == "formal":
        require(header["opt_level"] == "3" and header["debug_assertions"] is False
                and header["source_dirty"] == "false"
                and re.fullmatch(r"[0-9a-f]{40}", header["source_revision"]),
                "formal profile/source missing")
    require(len(frames) == 2 + 3 * (count * 2 + 1), "incomplete or surplus matrix")
    cursor, seen, cases, observed_pressure = 1, set(), [], preflight
    for case in CASES:
        samples = {arm: [] for arm in ARMS}
        peaks = {arm: [] for arm in ARMS}
        for pair_index in range(count):
            values = {}
            expected_order = ARMS if pair_index % 2 == 0 else list(reversed(ARMS))
            for arm in expected_order:
                frame = frames[cursor]
                cursor += 1
                require(frame.get("case") == case and type(frame.get("pair")) is int
                        and frame["pair"] == pair_index and frame.get("arm") == arm,
                        "paired order differs")
                report, current_pressure = validate_report(frame, header, seen)
                observed_pressure = max(observed_pressure, current_pressure)
                values[arm] = report
                samples[arm].append(report["elapsed_ns"])
                peaks[arm].append(report["memory_after"]["high_water_bytes"])
            paired_equivalent(values["durable"], values["recomputable"], case)
        summary = frames[cursor]
        cursor += 1
        fields(summary, {"kind", "schema", "case", "samples", "durable", "recomputable",
                         "relative_ci95"})
        ci = interval(samples["durable"], samples["recomputable"])
        require(summary["kind"] == "case_summary" and summary["case"] == case
                and uint(summary["samples"], True) == count, "case summary differs")
        for arm in ARMS:
            require(summary[arm] == distribution(samples[arm]), "case distribution differs")
        fields(summary["relative_ci95"], set(ci))
        require(all(abs(summary["relative_ci95"][key] - value) <= 1e-12
                    for key, value in ci.items()), "paired interval differs")
        wall_pass = (ci["upper"] < 0 and summary["recomputable"]["p95_ns"]
                     <= summary["durable"]["p95_ns"]) if case == "linked-external" else (
                         ci["upper"] <= 0.03 and summary["recomputable"]["p95_ns"]
                         <= summary["durable"]["p95_ns"] * 1.05)
        memory_pass = p95(peaks["recomputable"]) <= p95(peaks["durable"]) + 4 * 1024 * 1024
        cases.append({"case": case, "samples": count, "durable": summary["durable"],
                      "recomputable": summary["recomputable"], "relative_ci95": ci,
                      "numeric_wall_pass": wall_pass, "memory_pass": memory_pass,
                      "process_high_water_bytes": peaks})
    final = frames[cursor]
    fields(final, {"kind", "schema", "complete", "expected_arms", "recorded_arms", "failure",
                   "io_pressure_eligible", "default_eligible"})
    pressure_eligible = observed_pressure <= header["pressure_limit_percent"]
    require(final["kind"] == "summary" and final["complete"] is True
            and uint(final["expected_arms"], True) == uint(final["recorded_arms"], True) == 6 * count
            and final["failure"] is None and final["default_eligible"] is False
            and final["io_pressure_eligible"] is pressure_eligible,
            "series failed, incomplete, or pressure summary drifted")
    numeric = count == 30 and pressure_eligible and all(
        case["numeric_wall_pass"] and case["memory_pass"] for case in cases)
    return {"schema": 1, "mode": header["mode"], "source_revision": header["source_revision"],
            "independent_actors": len(seen), "cases": cases,
            "io_pressure_eligible": pressure_eligible, "numeric_candidate_pass": numeric,
            "default_eligible": False,
            "remaining": ["physical HDD", "exclusive host", "native x64 and ARM64",
                          "scale/RSS/tails", "all L3/N gates"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("series")
    parser.add_argument("--cargo-json")
    parser.add_argument("--executable")
    args = parser.parse_args()
    result = validate(load(args.series))
    if result["mode"] == "formal":
        require(args.cargo_json and args.executable, "formal actual artifact evidence required")
        with open(args.cargo_json) as stream:
            artifact = cargo_artifact.select(stream, "cogniviumdb", "lib-test", detailed=True)
        validate_artifact(artifact, args.executable)
        with open(args.executable, "rb") as stream:
            result["executable_sha256"] = sha256_stream(stream).hexdigest()
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 2 if result["mode"] == "formal" and not result["numeric_candidate_pass"] else 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, OSError, TypeError, KeyError) as failure:
        print(f"Retention recomputable pair rejected: {failure}")
        raise SystemExit(1)
