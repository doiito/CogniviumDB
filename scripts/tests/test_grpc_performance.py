#!/usr/bin/env python3
from __future__ import annotations

import copy
import importlib.util
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LIB = ROOT / "scripts" / "lib"
sys.path.insert(0, str(LIB))
SPEC = importlib.util.spec_from_file_location(
    "grpc_performance_test", LIB / "grpc_performance.py"
)
assert SPEC is not None and SPEC.loader is not None
PERFORMANCE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PERFORMANCE)


class GrpcPerformanceTest(unittest.TestCase):
    tree = "a" * 40

    def setUp(self) -> None:
        self.temporary = Path(tempfile.mkdtemp(prefix="grpc-performance."))

    def tearDown(self) -> None:
        if not self.temporary.exists():
            return
        for path in [self.temporary, *self.temporary.rglob("*")]:
            if path.exists() and not path.is_symlink():
                try:
                    os.chmod(path, 0o700 if path.is_dir() else 0o600)
                except OSError:
                    pass
        shutil.rmtree(self.temporary)

    @staticmethod
    def workload(name: str, arm: str, scale: float = 1.0) -> dict:
        completed, rows, pages, latency = {
            "small-three-page": (256, 768, 768, 1_000_000),
            "wide-sixty-four-page": (16, 65_536, 1_024, 20_000_000),
            "multiplex-sixteen": (512, 524_288, 8_192, 8_000_000),
        }[name]
        latency = int(latency * scale)
        elapsed = completed * latency
        payload = rows * (
            32
            if name == "small-three-page"
            else 4096
            if name == "wide-sixty-four-page"
            else 256
        )
        wire = payload + completed * (800 if arm == "http" else 600)

        def process(cpu_ns: int, rss_bytes: int) -> dict:
            return {
                "user_cpu_ns": cpu_ns * 3 // 4,
                "system_cpu_ns": cpu_ns // 4,
                "sched_runtime_ns": cpu_ns,
                "run_delay_ns": cpu_ns // 20,
                "timeslices": completed,
                "peak_rss_bytes": rss_bytes,
                "hwm_bytes": rss_bytes + 1024 * 1024,
                "fd_start": 10,
                "fd_peak": 12,
                "fd_end": 10,
                "threads_start": 4,
                "threads_peak": 6,
                "threads_end": 4,
                "io_delta": {
                    "rchar": payload,
                    "wchar": 0,
                    "syscr": pages,
                    "syscw": 0,
                    "read_bytes": 0,
                    "write_bytes": 0,
                },
            }

        return {
            "latencies_ns": [latency] * completed,
            "elapsed_ns": elapsed,
            "completed_queries": completed,
            "rows": rows,
            "pages": pages,
            "payload_bytes": payload,
            "wire_bytes": wire,
            "consumer": process(elapsed // 5, 64 * 1024 * 1024),
            "daemon": process(elapsed // 2, 256 * 1024 * 1024),
            "daemon_query": {
                "encoded_responses": pages,
                "encoded_bytes": payload + completed * 500,
                "issued_sessions": completed,
                "issued_tokens": pages - completed,
            },
            "errors": 0,
            "deadline_misses": 0,
            "retries": 0,
            "reconnects": 0,
            "ownership_clean": True,
            "fresh_query": True,
            "oracle_digest": (
                "1"
                if name == "small-three-page"
                else "2"
                if name == "wide-sixty-four-page"
                else "3"
            )
            * 64,
        }

    @staticmethod
    def leaf_cgroup(
        arm: str,
        ordinal: int,
        role: str,
        cpus: str,
        peak: int,
    ) -> dict:
        memory_events = {
            name: 0 for name in PERFORMANCE.allocator_cgroup.REQUIRED_MEMORY_EVENTS
        }
        pids_events = {"max": 0}
        pressure = {
            name: {"avg10": 0.0, "avg60": 0.0, "avg300": 0.0, "total": 0}
            for name in ("some", "full")
        }
        limits = {
            "server": (
                PERFORMANCE.SERVER_MEMORY_MAX_BYTES,
                PERFORMANCE.SERVER_MEMORY_HIGH_BYTES,
                PERFORMANCE.SERVER_PIDS_MAX,
            ),
            "load": (
                PERFORMANCE.LOAD_MEMORY_MAX_BYTES,
                PERFORMANCE.LOAD_MEMORY_HIGH_BYTES,
                PERFORMANCE.LOAD_PIDS_MAX,
            ),
        }[role]
        leaf = (
            f"/delegated/cognivium-0123456789abcdef-{arm}-"
            f"{role}{'warmup' if ordinal == -1 else f'{ordinal:02}'}"
        )
        base = {
            "memory_max_bytes": limits[0],
            "memory_high_bytes": limits[1],
            "memory_swap_max_bytes": 0,
            "memory_stat": {"anon": 0, "file": 0, "kernel": 0, "slab": 0},
            "memory_events": memory_events,
            "memory_pressure": pressure,
            "pids_current": 0,
            "pids_max": limits[2],
            "pids_events": pids_events,
            "cgroup_events": {"populated": 0, "frozen": 0},
            "cpus_effective": cpus,
            "mems_effective": "0",
        }
        return {
            "config": {
                "cpus": cpus,
                "mems": "0",
                "memory_max_bytes": limits[0],
                "memory_high_bytes": limits[1],
                "pids_max": limits[2],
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
                "memory_events": memory_events,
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
                role: leaf,
            },
            "launch_roles": [role],
        }

    def sample(
        self,
        arm: str,
        ordinal: int,
        scale: float = 1.0,
        *,
        cgroups: bool = False,
    ) -> dict:
        return {
            "schema": PERFORMANCE.SAMPLE_SCHEMA,
            "arm": arm,
            "ordinal": ordinal,
            "warmup": ordinal == -1,
            "source_tree": self.tree,
            "daemon_bundle": {
                "manifest_sha256": "4" * 64,
                "cogniviumd_sha256": "5" * 64,
            },
            "consumer_bundle": {
                "manifest_sha256": "6" * 64,
                "binary_sha256": "7" * 64,
            },
            "workloads": {
                name: self.workload(name, arm, scale) for name in PERFORMANCE.WORKLOADS
            },
            "cgroups": (
                {
                    "server": self.leaf_cgroup(
                        arm, ordinal, "server", "0-1", 256 * 1024 * 1024
                    ),
                    "load": self.leaf_cgroup(
                        arm, ordinal, "load", "2-3", 64 * 1024 * 1024
                    ),
                }
                if cgroups
                else None
            ),
        }

    def pairs(self, scale: float = 1.0, *, cgroups: bool = False) -> list[dict]:
        return [
            {
                "ordinal": ordinal,
                "http": self.sample("http", ordinal, cgroups=cgroups),
                "grpc": self.sample("grpc", ordinal, scale, cgroups=cgroups),
            }
            for ordinal in range(30)
        ]

    def sealed_bundle(self, name: str) -> Path:
        binary = self.temporary / f"{name}.bin"
        binary.write_bytes(b"#!/bin/sh\nexit 0\n")
        binary.chmod(0o755)
        root = self.temporary / f"{name}.sealed"
        PERFORMANCE.sealed_artifacts.seal(str(root), self.tree, [f"{name}={binary}"])
        return root

    def evidence_staging(
        self,
        daemon_root: Path,
        consumer_root: Path,
        output: Path,
        *,
        malformed: bool = False,
    ) -> Path:
        daemon = PERFORMANCE.bundle_snapshot(str(daemon_root), self.tree, "cogniviumd")
        consumer = PERFORMANCE.bundle_snapshot(
            str(consumer_root), self.tree, "grpc_performance_live"
        )
        staging = PERFORMANCE.new_staging(output)

        def bind(sample: dict) -> dict:
            sample["daemon_bundle"] = {
                "manifest_sha256": daemon["manifest_sha256"],
                "cogniviumd_sha256": daemon["artifacts"]["cogniviumd"]["sha256"],
            }
            sample["consumer_bundle"] = {
                "manifest_sha256": consumer["manifest_sha256"],
                "binary_sha256": consumer["artifacts"]["grpc_performance_live"][
                    "sha256"
                ],
            }
            return sample

        for arm in PERFORMANCE.ARMS:
            PERFORMANCE.write_sample(
                staging / "warmup" / f"{arm}.json",
                bind(self.sample(arm, -1)),
            )
            sample = bind(self.sample(arm, 0))
            if malformed and arm == "grpc":
                sample["workloads"]["small-three-page"]["errors"] = 1
            PERFORMANCE.write_sample(staging / "samples" / "00" / f"{arm}.json", sample)
        return staging

    @staticmethod
    def pressure(value: str = "0.00") -> dict[str, str]:
        some = f"some avg10={value} avg60={value} avg300=0.00 total=0"
        full = f"full avg10={value} avg60={value} avg300=0.00 total=0"
        return {
            "cpu": some,
            "io": f"{some}\n{full}",
            "memory": f"{some}\n{full}",
        }

    def production_environment(self, pairs: int = 30) -> dict:
        pressure = self.pressure()
        return {
            "cgroup_authority": {
                "architecture": "x86_64",
                "kernel": "test-kernel",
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
                "parent_cpus_effective": "0-3",
                "parent_mems_effective": "0",
                "driver_cgroup": "/driver",
            },
            "load_average_start": [0.0, 0.0, 0.0],
            "load_average_end": [0.0, 0.0, 0.0],
            "pressure_start": pressure,
            "pressure_end": pressure,
            "pair_admission": [
                {
                    "ordinal": ordinal,
                    "before": pressure,
                    "after": pressure,
                    "admissible": True,
                }
                for ordinal in range(pairs)
            ],
        }

    def test_abba_order_and_minimum_count_are_fixed(self) -> None:
        self.assertEqual(PERFORMANCE.arm_order(-1), ("http", "grpc"))
        self.assertEqual(PERFORMANCE.arm_order(0), ("http", "grpc"))
        self.assertEqual(PERFORMANCE.arm_order(1), ("grpc", "http"))
        self.assertEqual(PERFORMANCE.MINIMUM_CERTIFICATION_PAIRS, 30)

    def test_distribution_and_paired_bootstrap_are_deterministic(self) -> None:
        self.assertEqual(PERFORMANCE.distribution([3, 1, 2])["p95"], 3)
        first = PERFORMANCE.paired_interval([100] * 30, [90] * 30)
        second = PERFORMANCE.paired_interval([100] * 30, [90] * 30)
        self.assertEqual(first, second)
        self.assertAlmostEqual(first["lower"], -0.1)
        self.assertAlmostEqual(first["upper"], -0.1)

    def test_equal_or_faster_candidate_passes_all_thresholds(self) -> None:
        decision = PERFORMANCE.evaluate_pairs(self.pairs(scale=0.95))
        self.assertTrue(decision["passed"])
        self.assertEqual(set(decision["workloads"]), set(PERFORMANCE.WORKLOADS))
        self.assertTrue(all(item["passed"] for item in decision["workloads"].values()))

    def test_throughput_p95_and_p99_regressions_fail(self) -> None:
        decision = PERFORMANCE.evaluate_pairs(self.pairs(scale=1.06))
        self.assertFalse(decision["passed"])
        for workload in decision["workloads"].values():
            self.assertFalse(workload["throughput_pass"])
            self.assertFalse(workload["p95_pass"])

        tail = self.pairs()
        for pair in tail:
            values = pair["grpc"]["workloads"]["small-three-page"]["latencies_ns"]
            values[-8:] = [2_000_000] * 8
        decision = PERFORMANCE.evaluate_pairs(tail)
        self.assertFalse(decision["workloads"]["small-three-page"]["p99_pass"])

    def test_cpu_memory_and_wire_regressions_fail_independently(self) -> None:
        pairs = self.pairs()
        for pair in pairs:
            for workload in pair["grpc"]["workloads"].values():
                workload["consumer"]["user_cpu_ns"] *= 2
                workload["consumer"]["system_cpu_ns"] *= 2
                workload["daemon"]["peak_rss_bytes"] *= 2
                workload["daemon"]["hwm_bytes"] *= 2
                workload["wire_bytes"] *= 2
        decision = PERFORMANCE.evaluate_pairs(pairs)
        self.assertFalse(decision["passed"])
        for workload in decision["workloads"].values():
            self.assertFalse(workload["consumer_cpu_pass"])
            self.assertFalse(workload["daemon_peak_rss_pass"])
            self.assertFalse(workload["wire_pass"])

    def test_oracle_errors_retry_reconnect_and_ownership_fail_closed(self) -> None:
        mutations = (
            lambda workload: workload.__setitem__("oracle_digest", "f" * 64),
            lambda workload: workload.__setitem__("errors", 1),
            lambda workload: workload.__setitem__("deadline_misses", 1),
            lambda workload: workload.__setitem__("retries", 1),
            lambda workload: workload.__setitem__("reconnects", 1),
            lambda workload: workload.__setitem__("ownership_clean", False),
            lambda workload: workload.__setitem__("fresh_query", False),
            lambda workload: workload["consumer"].__setitem__("fd_end", 11),
            lambda workload: workload["daemon_query"].__setitem__(
                "encoded_responses", workload["pages"] - 1
            ),
        )
        for mutate in mutations:
            with self.subTest(mutate=mutate):
                pairs = self.pairs()
                mutate(pairs[0]["grpc"]["workloads"]["small-three-page"])
                with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
                    PERFORMANCE.evaluate_pairs(pairs)

    def test_missing_duplicate_and_underfilled_pairs_are_rejected(self) -> None:
        with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
            PERFORMANCE.evaluate_pairs(self.pairs()[:29])
        duplicated = self.pairs()
        duplicated[-1]["ordinal"] = 0
        with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
            PERFORMANCE.evaluate_pairs(duplicated)
        malformed = self.pairs()
        del malformed[0]["grpc"]["workloads"]["small-three-page"]["wire_bytes"]
        with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
            PERFORMANCE.evaluate_pairs(malformed)

    def test_production_dual_leaf_contract_is_fail_closed(self) -> None:
        decision = PERFORMANCE.evaluate_pairs(
            self.pairs(cgroups=True), mode="production-certification"
        )
        self.assertTrue(decision["certification_eligible"])
        self.assertTrue(decision["certification_pass"])
        self.assertIn("cgroup_memory_peak", decision)

        mutations = (
            lambda sample: sample["cgroups"]["load"]["config"].__setitem__(
                "cpus", "0-1"
            ),
            lambda sample: sample["cgroups"]["server"]["after"][
                "memory_events"
            ].__setitem__("oom", 1),
            lambda sample: sample["cgroups"]["load"]["memberships"].__setitem__(
                "driver_after",
                sample["cgroups"]["load"]["memberships"]["leaf"],
            ),
        )
        for mutate in mutations:
            with self.subTest(mutate=mutate):
                pairs = self.pairs(cgroups=True)
                mutate(pairs[0]["grpc"])
                with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
                    PERFORMANCE.evaluate_pairs(pairs, mode="production-certification")

    def test_production_authority_and_pressure_admission_are_bound(self) -> None:
        pairs = self.pairs(cgroups=True)
        samples = [sample for pair in pairs for sample in (pair["http"], pair["grpc"])]
        environment = self.production_environment()
        authority, admitted = PERFORMANCE._production_environment(environment, 30)
        self.assertTrue(admitted)
        PERFORMANCE._bind_production_samples(samples, authority)
        decision = PERFORMANCE._decision(
            "production-certification", pairs, samples, environment
        )
        self.assertTrue(decision["certification_pass"])

        high_pressure = copy.deepcopy(environment)
        high_pressure["pair_admission"][0]["after"] = self.pressure("6.00")
        high_pressure["pair_admission"][0]["admissible"] = False
        decision = PERFORMANCE._decision(
            "production-certification", pairs, samples, high_pressure
        )
        self.assertFalse(decision["admission_pass"])
        self.assertFalse(decision["certification_eligible"])

        dishonest = copy.deepcopy(high_pressure)
        dishonest["pair_admission"][0]["admissible"] = True
        with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
            PERFORMANCE._decision("production-certification", pairs, samples, dishonest)

        uncovered = copy.deepcopy(environment)
        uncovered["cgroup_authority"]["parent_cpus_effective"] = "0-4"
        authority, _ = PERFORMANCE._production_environment(uncovered, 30)
        with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
            PERFORMANCE._bind_production_samples(samples, authority)

    def test_evidence_publication_verification_and_failure_preservation(self) -> None:
        daemon = self.sealed_bundle("cogniviumd")
        consumer = self.sealed_bundle("grpc_performance_live")
        output = self.temporary / "evidence"
        staging = self.evidence_staging(daemon, consumer, output)
        manifest = PERFORMANCE.finalize(
            daemon_root=str(daemon),
            consumer_root=str(consumer),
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
        self.assertFalse(manifest["decision"]["certification_eligible"])
        self.assertEqual(PERFORMANCE.verify(str(output))["pairs"], 1)

        with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
            PERFORMANCE.finalize(
                daemon_root=str(daemon),
                consumer_root=str(consumer),
                source_tree=self.tree,
                mode="local-characterization",
                staging=str(output),
                output=str(output),
                pairs=1,
                environment={
                    "host_exclusive": False,
                    "cgroup_sample_available": False,
                },
            )

        sample_path = output / "samples" / "00" / "grpc.json"
        sample_path.chmod(0o600)
        sample_path.write_bytes(sample_path.read_bytes() + b" ")
        with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
            PERFORMANCE.verify(str(output))

        failed_output = self.temporary / "failed-evidence"
        failed_staging = self.evidence_staging(
            daemon, consumer, failed_output, malformed=True
        )
        with self.assertRaises(PERFORMANCE.GrpcPerformanceError):
            PERFORMANCE.finalize(
                daemon_root=str(daemon),
                consumer_root=str(consumer),
                source_tree=self.tree,
                mode="local-characterization",
                staging=str(failed_staging),
                output=str(failed_output),
                pairs=1,
                environment={
                    "host_exclusive": False,
                    "cgroup_sample_available": False,
                },
            )
        self.assertTrue(failed_staging.is_dir())
        self.assertFalse(failed_output.exists())


if __name__ == "__main__":
    unittest.main()
