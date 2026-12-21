#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import json
import os
import shutil
import stat
import sys
import tempfile
import time
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
LIB = ROOT / "scripts" / "lib"
sys.path.insert(0, str(LIB))
SPEC = importlib.util.spec_from_file_location(
    "allocator_performance_test", LIB / "allocator_performance.py"
)
assert SPEC is not None and SPEC.loader is not None
PERFORMANCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PERFORMANCE)
WORKLOAD_SPEC = importlib.util.spec_from_file_location(
    "musl_allocator_workload_test", LIB / "musl_allocator_workload.py"
)
assert WORKLOAD_SPEC is not None and WORKLOAD_SPEC.loader is not None
WORKLOAD = importlib.util.module_from_spec(WORKLOAD_SPEC)
WORKLOAD_SPEC.loader.exec_module(WORKLOAD)


class AllocatorPerformanceTest(unittest.TestCase):
    tree = "a" * 40

    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools"
        parent.mkdir(parents=True, exist_ok=True)
        self.temporary = Path(
            tempfile.mkdtemp(prefix="allocator-performance.", dir=parent)
        ).resolve()
        self.candidates = {
            arm: self.candidate(arm, index)
            for index, arm in enumerate(PERFORMANCE.ARMS)
        }

    def tearDown(self) -> None:
        if self.temporary.exists():
            for path in [self.temporary, *self.temporary.rglob("*")]:
                if path.exists() and not path.is_symlink():
                    try:
                        os.chmod(path, 0o700 if path.is_dir() else 0o600)
                    except OSError:
                        pass
            shutil.rmtree(self.temporary)

    def candidate(self, arm: str, index: int) -> dict:
        identity = (
            PERFORMANCE.allocator_correctness.SYSTEM_IDENTITY
            if arm == "system"
            else PERFORMANCE.allocator_correctness.MIMALLOC_IDENTITY
        )
        artifacts = {}
        root = self.temporary / f"{arm}-sealed"
        for offset, name in enumerate(("cogniviumd", "cognivium-mcp"), 1):
            digest = f"{index * 2 + offset:064x}"
            artifacts[name] = {
                "path": str(root / name),
                "size": 100 + offset,
                "sha256": digest,
                "allocator_build_identity": identity,
            }
        return {
            "root": str(root),
            "schema": "cognivium.sealed-production-artifacts.v2",
            "source_tree": self.tree,
            "allocator_build_identity": identity,
            "manifest_size": 512,
            "manifest_sha256": f"{index + 10:064x}",
            "artifacts": artifacts,
        }

    @staticmethod
    def resources(peak: int = 10_000) -> dict:
        return {
            "samples": 2,
            "peak_rss_bytes": peak,
            "high_water_bytes": peak + 1_000,
            "user_ticks": 10,
            "system_ticks": 5,
            "voluntary_context_switches": 3,
            "nonvoluntary_context_switches": 1,
            "minor_faults": 8,
            "major_faults": 0,
            "read_bytes": 0,
            "write_bytes": 4096,
            "read_calls": 12,
            "write_calls": 6,
        }

    @staticmethod
    def cgroup(arm: str, ordinal: int, peak: int = 20_000) -> dict:
        events = {
            name: 0 for name in PERFORMANCE.allocator_cgroup.REQUIRED_MEMORY_EVENTS
        }
        pids_events = {"max": 0}
        pressure = {
            name: {"avg10": 0.0, "avg60": 0.0, "avg300": 0.0, "total": 0}
            for name in ("some", "full")
        }
        leaf = (
            "/delegated/"
            f"cognivium-0123456789abcdef-{arm}-"
            f"{'perf-warmup' if ordinal == -1 else f'perf-{ordinal:02}'}"
        )
        base = {
            "memory_max_bytes": PERFORMANCE.PRODUCTION_MEMORY_MAX_BYTES,
            "memory_high_bytes": PERFORMANCE.PRODUCTION_MEMORY_HIGH_BYTES,
            "memory_swap_max_bytes": 0,
            "memory_stat": {"anon": 0, "file": 0, "kernel": 0, "slab": 0},
            "memory_events": events,
            "memory_pressure": pressure,
            "pids_current": 0,
            "pids_max": PERFORMANCE.PRODUCTION_PIDS_MAX,
            "pids_events": pids_events,
            "cgroup_events": {"populated": 0, "frozen": 0},
            "cpus_effective": "0-1",
            "mems_effective": "0",
        }
        return {
            "config": {
                "cpus": "0-1",
                "mems": "0",
                "memory_max_bytes": PERFORMANCE.PRODUCTION_MEMORY_MAX_BYTES,
                "memory_high_bytes": PERFORMANCE.PRODUCTION_MEMORY_HIGH_BYTES,
                "pids_max": PERFORMANCE.PRODUCTION_PIDS_MAX,
                "swap_max_bytes": 0,
                "oom_group": 1,
            },
            "before": {
                **base,
                "monotonic_ns": 1,
                "memory_current_bytes": 0,
                "memory_peak_bytes": 0,
            },
            "after": {
                **base,
                "monotonic_ns": 2,
                "memory_current_bytes": 0,
                "memory_peak_bytes": peak,
            },
            "delta": {
                "memory_events": events,
                "pids_events": pids_events,
                "memory_pressure_total": {"some": 0, "full": 0},
            },
            "occupancy": {
                "before_procs": [],
                "before_threads": [],
                "after_procs": [],
                "after_threads": [],
            },
            "memberships": {
                "driver_before": "/driver",
                "driver_after": "/driver",
                "leaf": leaf,
                "daemon": leaf,
                "mcp": leaf,
                "reopen-daemon": leaf,
            },
            "launch_roles": list(PERFORMANCE.PRODUCT_LAUNCH_ROLES),
        }

    def sample(
        self,
        arm: str,
        ordinal: int,
        *,
        throughput: int = 1_000,
        latency: int = 1_000,
        rss: int = 10_000,
        cgroup: bool = False,
    ) -> dict:
        candidate = self.candidates[arm]
        return {
            "schema": PERFORMANCE.SAMPLE_SCHEMA,
            "arm": arm,
            "ordinal": ordinal,
            "warmup": ordinal == -1,
            "source_tree": self.tree,
            "artifact_sha256": {
                name: artifact["sha256"]
                for name, artifact in candidate["artifacts"].items()
            },
            "oracle": {"writes": 128, "reads": 128, "head": 192},
            "metrics": {
                "mixed_throughput_milli": throughput,
                "mixed_p95_ns": latency,
                "mixed_p99_ns": latency,
                "mcp_throughput_milli": throughput,
                "mcp_p95_ns": latency,
                "mcp_p99_ns": latency,
                "checkpoint_ns": latency,
                "reopen_ready_ns": latency,
                "daemon_peak_rss_bytes": rss,
                "mcp_peak_rss_bytes": rss,
            },
            "resources": {
                "daemon": self.resources(rss),
                "mcp": self.resources(rss),
            },
            "cgroup": self.cgroup(arm, ordinal) if cgroup else None,
        }

    @staticmethod
    def production_environment() -> dict:
        pressure = {
            "cpu": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0",
            "io": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            "full avg10=0.00 avg60=0.00 avg300=0.00 total=0",
            "memory": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            "full avg10=0.00 avg60=0.00 avg300=0.00 total=0",
        }
        return {
            "cgroup_authority": {
                "architecture": "x86_64",
                "kernel": "6.12.1-production",
                "virtualization": "none",
                "host_exclusive": True,
                "cpuset_exclusive": True,
                "cgroup_v2": True,
                "delegated_parent_valid": True,
                "swap_disabled": True,
                "cgroup_mount": "/sys/fs/cgroup",
                "cgroup_filesystem_root": "/",
                "cgroup_mount_read_write": True,
                "cgroup_type": "domain",
                "cgroup_controllers": ["cpuset", "memory", "pids"],
                "cgroup_subtree_control": ["cpuset", "memory", "pids"],
                "delegated_parent": "/sys/fs/cgroup/delegated",
                "parent_cpus_effective": "0-1",
                "parent_mems_effective": "0",
                "driver_cgroup": "/driver",
            },
            "load_average_start": [0.0, 0.0, 0.0],
            "load_average_end": [0.0, 0.0, 0.0],
            "pressure_start": pressure,
            "pressure_end": pressure,
        }

    def test_distribution_and_bootstrap_are_exact_and_deterministic(self) -> None:
        self.assertEqual(
            {
                "samples": [3, 1, 2],
                "minimum": 1,
                "p50": 2,
                "p95": 3,
                "p99": 3,
                "maximum": 3,
            },
            PERFORMANCE.distribution([3, 1, 2]),
        )
        first = PERFORMANCE.paired_interval([100] * 30, [110] * 30)
        second = PERFORMANCE.paired_interval([100] * 30, [110] * 30)
        self.assertEqual(first, second)
        self.assertAlmostEqual(0.1, first["mean_relative_change"])
        self.assertAlmostEqual(0.1, first["lower"])
        self.assertAlmostEqual(0.1, first["upper"])

    def test_local_observation_never_becomes_activation_eligible(self) -> None:
        pairs = []
        for ordinal in range(30):
            pairs.append(
                {
                    "system": self.sample("system", ordinal),
                    "mimalloc": self.sample(
                        "mimalloc", ordinal, throughput=1_200, latency=800
                    ),
                }
            )
        summary = PERFORMANCE.summarize("local-characterization", pairs)
        self.assertTrue(summary["threshold_observation"]["target_improvement"])
        self.assertTrue(
            summary["threshold_observation"]["all_regressions_within_limits"]
        )
        self.assertFalse(summary["activation_eligible"])
        self.assertFalse(summary["activation_pass"])

    def test_certification_requires_thirty_pairs_cgroup_and_thresholds(self) -> None:
        pairs = []
        for ordinal in range(30):
            pairs.append(
                {
                    "system": self.sample("system", ordinal, cgroup=True),
                    "mimalloc": self.sample(
                        "mimalloc",
                        ordinal,
                        throughput=1_200,
                        latency=800,
                        cgroup=True,
                    ),
                }
            )
        summary = PERFORMANCE.summarize("production-certification", pairs)
        self.assertTrue(summary["certification_preconditions"])
        self.assertTrue(summary["activation_eligible"])
        self.assertTrue(summary["activation_pass"])

        pairs[0]["mimalloc"]["cgroup"] = None
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "cgroup"):
            PERFORMANCE.summarize("production-certification", pairs)

    def test_production_cgroup_peak_and_environment_binding_fail_closed(self) -> None:
        samples = [self.sample(arm, -1, cgroup=True) for arm in PERFORMANCE.ARMS]
        pairs = []
        for ordinal in range(30):
            pair = {
                "system": self.sample("system", ordinal, cgroup=True),
                "mimalloc": self.sample(
                    "mimalloc",
                    ordinal,
                    throughput=1_200,
                    latency=800,
                    cgroup=True,
                ),
            }
            pairs.append(pair)
            samples.extend(pair.values())
        PERFORMANCE.bind_production_samples(samples, self.production_environment())
        summary = PERFORMANCE.summarize("production-certification", pairs)
        self.assertIn("cgroup_memory_peak", summary)
        self.assertTrue(summary["cgroup_memory_peak"]["regression_threshold_observed"])

        for pair in pairs:
            pair["mimalloc"]["cgroup"]["after"]["memory_peak_bytes"] = 30_000
        summary = PERFORMANCE.summarize("production-certification", pairs)
        self.assertFalse(summary["activation_pass"])

        duplicate = samples[-1]["cgroup"]["memberships"]
        duplicate["leaf"] = samples[-2]["cgroup"]["memberships"]["leaf"]
        for role in PERFORMANCE.LIVE_PRODUCT_ROLES:
            duplicate[role] = duplicate["leaf"]
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "reused"):
            PERFORMANCE.bind_production_samples(samples, self.production_environment())

    def test_cgroup_rejects_oom_membership_and_launch_role_tamper(self) -> None:
        value = self.cgroup("system", 0)
        value["after"]["memory_events"] = dict(value["after"]["memory_events"])
        value["after"]["memory_events"]["oom"] = 1
        value["delta"]["memory_events"] = dict(value["delta"]["memory_events"])
        value["delta"]["memory_events"]["oom"] = 1
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "OOM"):
            PERFORMANCE.validate_cgroup(value)

        value = self.cgroup("system", 0)
        value["memberships"]["mcp"] = "/driver"
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "membership"):
            PERFORMANCE.validate_cgroup(value)

        value = self.cgroup("system", 0)
        value["launch_roles"].remove("verify")
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "launch roles"):
            PERFORMANCE.validate_cgroup(value)

    def test_regression_or_oracle_and_order_drift_are_rejected(self) -> None:
        pairs = [
            {
                "system": self.sample("system", ordinal),
                "mimalloc": self.sample("mimalloc", ordinal, throughput=850),
            }
            for ordinal in range(30)
        ]
        summary = PERFORMANCE.summarize("local-characterization", pairs)
        self.assertFalse(
            summary["threshold_observation"]["all_regressions_within_limits"]
        )

        pairs[0]["mimalloc"]["oracle"]["head"] += 1
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "oracle"):
            PERFORMANCE.summarize("local-characterization", pairs)
        pairs[0]["mimalloc"]["oracle"]["head"] -= 1
        pairs[0]["mimalloc"]["ordinal"] = 2
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "ordinal"):
            PERFORMANCE.summarize("local-characterization", pairs)

    def populate_staging(self, pairs: int, *, cgroup: bool = False) -> Path:
        staging = Path(
            tempfile.mkdtemp(prefix=".evidence.staging.", dir=self.temporary)
        ).resolve()
        warmup = staging / "warmup"
        warmup.mkdir()
        for arm in PERFORMANCE.ARMS:
            (warmup / f"{arm}.json").write_bytes(
                PERFORMANCE.canonical_json(self.sample(arm, -1, cgroup=cgroup))
            )
        for ordinal in range(pairs):
            pair = staging / "samples" / f"{ordinal:02}"
            pair.mkdir(parents=True)
            for arm in PERFORMANCE.ARMS:
                (pair / f"{arm}.json").write_bytes(
                    PERFORMANCE.canonical_json(self.sample(arm, ordinal, cgroup=cgroup))
                )
        return staging

    def test_finalize_verify_tamper_and_extra_file_fail_closed(self) -> None:
        staging = self.populate_staging(2)
        output = self.temporary / "evidence"
        environment = {"host_exclusive": False, "cgroup_sample_available": False}
        with mock.patch.object(
            PERFORMANCE.allocator_correctness,
            "candidates",
            return_value=self.candidates,
        ):
            PERFORMANCE.finalize(
                system_root="/system",
                mimalloc_root="/mimalloc",
                source_tree=self.tree,
                mode="local-characterization",
                staging=str(staging),
                output=str(output),
                pairs=2,
                environment=environment,
            )
        result = PERFORMANCE.verify(str(output))
        self.assertEqual(2, result["pairs"])
        self.assertFalse(result["activation_eligible"])
        self.assertEqual(0o555, stat.S_IMODE(output.stat().st_mode))

        output.chmod(0o755)
        target = output / "samples/00/system.json"
        target.chmod(0o644)
        value = json.loads(target.read_text(encoding="utf-8"))
        value["metrics"]["mixed_p95_ns"] += 1
        target.write_bytes(PERFORMANCE.canonical_json(value))
        target.chmod(0o444)
        output.chmod(0o555)
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "digest differs"):
            PERFORMANCE.verify(str(output))

    def test_production_finalize_binds_all_62_readonly_samples(self) -> None:
        staging = self.populate_staging(30, cgroup=True)
        output = self.temporary / "production-evidence"
        with mock.patch.object(
            PERFORMANCE.allocator_correctness,
            "candidates",
            return_value=self.candidates,
        ):
            manifest = PERFORMANCE.finalize(
                system_root="/system",
                mimalloc_root="/mimalloc",
                source_tree=self.tree,
                mode="production-certification",
                staging=str(staging),
                output=str(output),
                pairs=30,
                environment=self.production_environment(),
            )
        result = PERFORMANCE.verify(str(output))
        self.assertTrue(result["activation_eligible"])
        self.assertEqual(30, result["pairs"])
        self.assertIn("cgroup_memory_peak", manifest["summary"])
        self.assertEqual(
            62,
            len(
                [
                    path
                    for path in output.rglob("*.json")
                    if path.name != "manifest.json"
                ]
            ),
        )
        self.assertTrue(
            all(
                stat.S_IMODE(path.stat().st_mode) == 0o444
                for path in output.rglob("*.json")
            )
        )

    def test_finalize_rejects_extra_directory_before_publication(self) -> None:
        staging = self.populate_staging(1)
        (staging / "extra").mkdir()
        output = self.temporary / "must-not-publish"
        with (
            mock.patch.object(
                PERFORMANCE.allocator_correctness,
                "candidates",
                return_value=self.candidates,
            ),
            self.assertRaisesRegex(PERFORMANCE.PerformanceError, "directories"),
        ):
            PERFORMANCE.finalize(
                system_root="/system",
                mimalloc_root="/mimalloc",
                source_tree=self.tree,
                mode="local-characterization",
                staging=str(staging),
                output=str(output),
                pairs=1,
                environment={
                    "host_exclusive": False,
                    "cgroup_sample_available": False,
                },
            )
        self.assertFalse(output.exists())

    def test_sample_rejects_missing_metrics_bad_resources_and_nan(self) -> None:
        sample = self.sample("system", 0)
        del sample["metrics"]["mcp_p99_ns"]
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "metrics fields"):
            PERFORMANCE.sample_metrics(sample)
        with self.assertRaises(PERFORMANCE.PerformanceError):
            PERFORMANCE.finite(float("nan"))
        sample = self.sample("system", 0)
        sample["resources"]["daemon"]["high_water_bytes"] = 1
        with self.assertRaisesRegex(PERFORMANCE.PerformanceError, "high-water"):
            PERFORMANCE.sample_metrics(sample)

    def test_process_parsers_merge_and_mcp_request_are_bounded(self) -> None:
        status = "VmRSS:\t8 kB\nVmHWM:\t12 kB\n"
        self.assertEqual(8192, WORKLOAD.named_kib(status, "VmRSS:"))
        self.assertEqual(7, WORKLOAD.named_integer("syscr: 7\n", "syscr:"))
        self.assertEqual(
            "Z", WORKLOAD.process_state("Name:\ttest\nState:\tZ (zombie)\n")
        )
        with mock.patch.object(Path, "read_text", return_value="State:\tX (dead)\n"):
            with self.assertRaises(ProcessLookupError):
                WORKLOAD.proc_snapshot(123)
        merged = WORKLOAD.merge_resources(
            [self.resources(10_000), self.resources(20_000)]
        )
        self.assertEqual(4, merged["samples"])
        self.assertEqual(20_000, merged["peak_rss_bytes"])
        self.assertEqual(20, merged["user_ticks"])
        listed = WORKLOAD.mcp_request(1, False)
        queried = WORKLOAD.mcp_request(2, True)
        self.assertEqual("tools/list", listed["method"])
        self.assertEqual("cognivium_query", queried["params"]["name"])
        with self.assertRaises(WORKLOAD.WorkloadError):
            WORKLOAD.named_kib("VmRSS: 8 MB\n", "VmRSS:")

    def test_http_helper_preserves_endpoint_specific_json_roots(self) -> None:
        class Response:
            status = 200

            @staticmethod
            def getheader(name):
                return "1" if name == "x-cognivium-protocol-version" else None

            @staticmethod
            def read(_maximum):
                return b"[]"

        class Connection:
            def request(self, *_arguments, **_keywords):
                pass

            @staticmethod
            def getresponse():
                return Response()

        self.assertEqual(
            [],
            WORKLOAD.json_request(
                Connection(), "POST", "/v1/resources/search", body={"limit": 1}
            ),
        )

    def test_sampler_accepts_status_disappearance_only_after_process_exit(self) -> None:
        raw = {
            "rss_bytes": 10_000,
            "high_water_bytes": 11_000,
            "user_ticks": 1,
            "system_ticks": 1,
            "voluntary_context_switches": 1,
            "nonvoluntary_context_switches": 0,
            "minor_faults": 1,
            "major_faults": 0,
            "read_bytes": 0,
            "write_bytes": 0,
            "read_calls": 1,
            "write_calls": 1,
        }
        process = types.SimpleNamespace(pid=123, poll=lambda: 0)
        with mock.patch.object(
            WORKLOAD,
            "proc_snapshot",
            side_effect=[raw, ProcessLookupError("process exited")],
        ):
            sampler = WORKLOAD.ProcessSampler(process)
            time.sleep(0.02)
            result = sampler.finish()
        self.assertEqual(1, result["samples"])
        self.assertEqual(10_000, result["peak_rss_bytes"])

    def test_sampler_allows_one_exit_grace_but_rejects_live_corruption(self) -> None:
        raw = self.resources()
        raw.pop("samples")
        raw["rss_bytes"] = raw.pop("peak_rss_bytes")
        polls = iter((None, 0))
        exiting = types.SimpleNamespace(pid=123, poll=lambda: next(polls, 0))
        with mock.patch.object(
            WORKLOAD,
            "proc_snapshot",
            side_effect=[raw, WORKLOAD.WorkloadError("VmRSS missing")],
        ):
            sampler = WORKLOAD.ProcessSampler(exiting)
            time.sleep(0.02)
            self.assertEqual(1, sampler.finish()["samples"])

        live = types.SimpleNamespace(pid=124, poll=lambda: None)
        with mock.patch.object(
            WORKLOAD,
            "proc_snapshot",
            side_effect=[raw, WORKLOAD.WorkloadError("VmRSS missing")],
        ):
            sampler = WORKLOAD.ProcessSampler(live)
            time.sleep(0.02)
            with self.assertRaisesRegex(WORKLOAD.WorkloadError, "VmRSS missing"):
                sampler.finish()

    def test_spawn_membership_failure_force_stops_unreturned_process(self) -> None:
        class Execution:
            @staticmethod
            def command(_role, _binary, _arguments):
                return ["launcher"]

            @staticmethod
            def started(_role, _process):
                raise WORKLOAD.WorkloadError("membership rejected")

        process = types.SimpleNamespace(
            pid=321,
            poll=lambda: None,
            wait=mock.Mock(return_value=-9),
        )
        with (
            mock.patch.object(WORKLOAD.subprocess, "Popen", return_value=process),
            mock.patch.object(WORKLOAD.os, "killpg") as killpg,
            self.assertRaisesRegex(WORKLOAD.WorkloadError, "membership rejected"),
        ):
            WORKLOAD.start_daemon(
                self.temporary / "daemon",
                self.temporary / "data",
                18_000,
                self.temporary / "failed-daemon.log",
                execution=Execution(),
            )
        killpg.assert_called_once_with(321, WORKLOAD.signal.SIGKILL)
        process.wait.assert_called_once_with(timeout=5)

    def test_runner_creates_sample_parents_and_removes_success_scratch(self) -> None:
        output = self.temporary / "runner-evidence"
        calls = []

        def fake_sample(**arguments):
            root = arguments["root"]
            self.assertTrue(root.parent.is_dir())
            self.assertFalse(root.exists())
            calls.append((arguments["ordinal"], arguments["arm"]))
            return self.sample(arguments["arm"], arguments["ordinal"])

        fake_workload = types.SimpleNamespace(run_sample=fake_sample)
        environment = {
            "host_exclusive": False,
            "cgroup_sample_available": False,
            "pressure_start": {
                "io": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
                "full avg10=0.00 avg60=0.00 avg300=0.00 total=0"
            },
        }
        with (
            mock.patch.object(PERFORMANCE.allocator_correctness, "clean_tree"),
            mock.patch.object(
                PERFORMANCE.allocator_correctness,
                "candidates",
                return_value=self.candidates,
            ),
            mock.patch.object(
                PERFORMANCE, "host_environment", return_value=environment
            ),
            mock.patch.dict(sys.modules, {"musl_allocator_workload": fake_workload}),
        ):
            result = PERFORMANCE.run(
                system_root="/system",
                mimalloc_root="/mimalloc",
                source_tree=self.tree,
                output=str(output),
                scratch_parent=str(self.temporary),
                pairs=1,
                base_port=18000,
                mode="local-characterization",
            )
        self.assertEqual(1, result["measured_pairs"])
        self.assertEqual(
            [(-1, "system"), (-1, "mimalloc"), (0, "system"), (0, "mimalloc")],
            calls,
        )
        self.assertEqual(
            [], list(self.temporary.glob(".allocator-performance-scratch.*"))
        )

    def test_pressure_parser_and_local_preflight_bound_are_strict(self) -> None:
        healthy = (
            "some avg10=1.00 avg60=2.00 avg300=3.00 total=4\n"
            "full avg10=9.99 avg60=2.00 avg300=3.00 total=4"
        )
        self.assertEqual(9.99, PERFORMANCE.pressure_full_avg10(healthy))
        malformed = healthy.replace("avg10=9.99", "avg10=nan")
        with self.assertRaises(PERFORMANCE.PerformanceError):
            PERFORMANCE.pressure_full_avg10(malformed)

    def test_pressure_preflight_rejection_leaves_no_runtime_directories(self) -> None:
        output = self.temporary / "rejected-evidence"
        environment = {
            "cgroup_sample_available": False,
            "pressure_start": {
                "io": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
                "full avg10=10.01 avg60=0.00 avg300=0.00 total=0"
            },
        }
        with (
            mock.patch.object(PERFORMANCE.allocator_correctness, "clean_tree"),
            mock.patch.object(
                PERFORMANCE.allocator_correctness,
                "candidates",
                return_value=self.candidates,
            ),
            mock.patch.object(
                PERFORMANCE, "host_environment", return_value=environment
            ),
            self.assertRaisesRegex(PERFORMANCE.PerformanceError, "pressure exceeds"),
        ):
            PERFORMANCE.run(
                system_root="/system",
                mimalloc_root="/mimalloc",
                source_tree=self.tree,
                output=str(output),
                scratch_parent=str(self.temporary),
                pairs=1,
                base_port=18000,
                mode="local-characterization",
            )
        self.assertFalse(output.exists())
        self.assertEqual([], list(self.temporary.glob(".*.staging.*")))
        self.assertEqual(
            [], list(self.temporary.glob(".allocator-performance-scratch.*"))
        )


if __name__ == "__main__":
    unittest.main()
