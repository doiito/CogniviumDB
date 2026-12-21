#!/usr/bin/env python3
from __future__ import annotations

import copy
import dataclasses
import importlib.util
import json
import os
import shutil
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
LIB = ROOT / "scripts" / "lib"
sys.path.insert(0, str(LIB))


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


CGROUP = load("allocator_cgroup", LIB / "allocator_cgroup.py")
PRESSURE = load("allocator_pressure_test", LIB / "allocator_pressure.py")


class AllocatorPressureTest(unittest.TestCase):
    tree = "a" * 40
    mib = 1024 * 1024

    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools"
        parent.mkdir(parents=True, exist_ok=True)
        self.temporary = Path(
            tempfile.mkdtemp(prefix="allocator-pressure.", dir=parent)
        ).resolve()
        self.candidates = {
            arm: self.candidate(arm, index) for index, arm in enumerate(PRESSURE.ARMS)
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
            PRESSURE.allocator_correctness.SYSTEM_IDENTITY
            if arm == "system"
            else PRESSURE.allocator_correctness.MIMALLOC_IDENTITY
        )
        root = self.temporary / f"{arm}-sealed"
        artifacts = {}
        for offset, name in enumerate(("cogniviumd", "cognivium-mcp"), 1):
            artifacts[name] = {
                "path": str(root / name),
                "size": 100 + offset,
                "sha256": f"{index * 2 + offset:064x}",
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
    def environment(*, production: bool = False) -> dict:
        return {
            "architecture": "x86_64",
            "kernel": "Linux test",
            "virtualization": "none" if production else "wsl2",
            "host_exclusive": production,
            "cpuset_exclusive": production,
            "cgroup_v2": True,
            "delegated_parent_valid": True,
            "swap_disabled": True,
            "cgroup_mount": "/sys/fs/cgroup",
            "cgroup_filesystem_root": "/",
            "cgroup_mount_read_write": True,
            "cgroup_type": "domain",
            "cgroup_controllers": ["cpuset", "memory", "pids"],
            "cgroup_subtree_control": ["cpuset", "memory", "pids"],
            "delegated_parent": "/sys/fs/cgroup/test",
            "parent_cpus_effective": "0-1",
            "parent_mems_effective": "0",
            "driver_cgroup": "/driver",
        }

    @staticmethod
    def memberships(arm: str, stage: str, *, helper: bool = False) -> dict:
        value = {
            "driver_before": "/driver",
            "driver_after": "/driver",
            "daemon": f"/test/{arm}-{stage}",
        }
        if helper:
            value["helper"] = value["daemon"]
            value["recovery_daemon"] = f"/test/{arm}-{stage}-recovery"
        return value

    def workload(self, stage: str) -> dict:
        parameters = {
            "admission": {
                "query_result_hard_limit_bytes": 256 * self.mib,
                "query_wire_hard_limit_bytes": 64 * self.mib,
                "payload_bytes": 256 * 1024,
                "preload_resources": 16,
                "concurrency": 4,
                "request_timeout_millis": 10_000,
                "stage_timeout_millis": 120_000,
            },
            "idle-reclaim": {
                "connections": 16,
                "payload_bytes": 1 * self.mib,
                "preload_resources": 8,
                "query_result_hard_limit_bytes": 2 * 1024 * self.mib,
                "query_wire_hard_limit_bytes": 2 * 1024 * self.mib,
                "idle_millis": 300_000,
                "sample_interval_millis": 1_000,
                "ready_probe_interval_millis": 10_000,
                "request_timeout_millis": 10_000,
                "stage_timeout_millis": 360_001,
                "malloc_trim": False,
                "memory_reclaim": False,
            },
            "oom-recovery": {
                "pressure_kind": "anonymous",
                "pressure_chunk_bytes": 4 * self.mib,
                "pressure_timeout_millis": 30_000,
                "recovery_timeout_millis": 120_000,
                "query_result_hard_limit_bytes": 256 * self.mib,
                "query_wire_hard_limit_bytes": 64 * self.mib,
                "request_timeout_millis": 10_000,
                "stage_timeout_millis": 200_000,
                "checkpoint_after_recovery": True,
            },
        }[stage]
        return {
            "schema": PRESSURE.WORKLOAD_SCHEMA,
            "profile": PRESSURE.WORKLOAD_PROFILE,
            "stage": stage,
            "parameters": parameters,
        }

    def config(self, *, pressure: bool = False) -> dict:
        maximum = (256 if pressure else 512) * self.mib
        return {
            "cpus": "0-1",
            "mems": "0",
            "memory_max_bytes": maximum,
            "memory_high_bytes": maximum * 3 // 4,
            "pids_max": 64,
            "swap_max_bytes": 0,
            "oom_group": 1,
        }

    def snapshot(
        self,
        clock: int,
        current: int,
        peak: int,
        *,
        configuration: dict | None = None,
        events: dict[str, int] | None = None,
        pressure_total: int = 0,
        pids: int = 1,
        populated: int = 1,
    ) -> dict:
        config = configuration or self.config()
        memory_events = {
            "low": 0,
            "high": 0,
            "max": 0,
            "oom": 0,
            "oom_kill": 0,
            "oom_group_kill": 0,
        }
        memory_events.update(events or {})
        return {
            "monotonic_ns": clock,
            "memory_current_bytes": current,
            "memory_peak_bytes": peak,
            "memory_max_bytes": config["memory_max_bytes"],
            "memory_high_bytes": config["memory_high_bytes"],
            "memory_swap_max_bytes": 0,
            "memory_stat": {"anon": current, "file": 0, "kernel": 0, "slab": 0},
            "memory_events": memory_events,
            "memory_pressure": {
                "some": {
                    "avg10": 0.0,
                    "avg60": 0.0,
                    "avg300": 0.0,
                    "total": pressure_total,
                },
                "full": {
                    "avg10": 0.0,
                    "avg60": 0.0,
                    "avg300": 0.0,
                    "total": pressure_total // 2,
                },
            },
            "pids_current": pids,
            "pids_max": config["pids_max"],
            "pids_events": {"max": 0},
            "cgroup_events": {"populated": populated, "frozen": 0},
            "cpus_effective": config["cpus"],
            "mems_effective": config["mems"],
        }

    @staticmethod
    def delta(before: dict, after: dict) -> dict:
        left = CGROUP.CgroupSnapshot(**before)
        right = CGROUP.CgroupSnapshot(**after)
        return dataclasses.asdict(CGROUP.snapshot_delta(left, right))

    def common(self, arm: str, stage: str) -> dict:
        return {
            "schema": PRESSURE.STAGE_SCHEMA,
            "arm": arm,
            "stage": stage,
            "source_tree": self.tree,
            "artifact_sha256": self.candidates[arm]["artifacts"]["cogniviumd"][
                "sha256"
            ],
            "allocator_build_identity": self.candidates[arm][
                "allocator_build_identity"
            ],
            "workload": self.workload(stage),
            "logs": [{"name": "daemon.log", "size": 0, "sha256": "f" * 64}],
        }

    def admission(self, arm: str) -> dict:
        before = self.snapshot(1, 50 * self.mib, 50 * self.mib)
        after = self.snapshot(
            2,
            50 * self.mib,
            80 * self.mib,
            pressure_total=10,
            pids=0,
            populated=0,
        )
        return {
            **self.common(arm, "admission"),
            "cgroup_config": self.config(),
            "oracle": {
                "head_before": 5,
                "head_after_rejection": 5,
                "head_after_followup": 6,
                "verify_head": 6,
                "reopen_head": 6,
                "rejected_requests": 4,
                "rejection_code": "QUERY_RESULT_MEMORY",
                "logical_rejections_delta": 4,
                "logical_admissions_delta": 1,
                "logical_used_before": 0,
                "logical_used_after": 0,
            },
            "measurement": {
                "before": before,
                "after": after,
                "delta": self.delta(before, after),
                "memberships": self.memberships(arm, "admission"),
            },
        }

    def idle(self, arm: str, *, peak_mib: int, stable_mib: int) -> dict:
        before = self.snapshot(10, 100 * self.mib, 100 * self.mib)
        burst = self.snapshot(20, peak_mib * self.mib, peak_mib * self.mib)
        after = self.snapshot(
            40,
            stable_mib * self.mib,
            peak_mib * self.mib,
            pressure_total=20,
        )
        cleanup = self.snapshot(
            50,
            50 * self.mib,
            peak_mib * self.mib,
            pressure_total=20,
            pids=0,
            populated=0,
        )
        samples = []
        for ordinal in range(301):
            current = peak_mib if ordinal == 0 else stable_mib
            samples.append(
                {
                    "elapsed_millis": ordinal * 1000,
                    "memory_current_bytes": current * self.mib,
                    "rss_bytes": max(1, current - 5) * self.mib,
                    "high_water_bytes": peak_mib * self.mib,
                    "threads": 8,
                    "voluntary_context_switches": ordinal,
                    "nonvoluntary_context_switches": ordinal,
                    "minor_faults": ordinal,
                    "major_faults": 0,
                    "ready": True,
                    "logical_result_used_bytes": 0,
                    "logical_wire_used_bytes": 0,
                }
            )
        return {
            **self.common(arm, "idle-reclaim"),
            "cgroup_config": self.config(),
            "oracle": {
                "head_before": 6,
                "head_after": 6,
                "ready_probes": 30,
                "logical_result_used_after": 0,
                "logical_wire_used_after": 0,
            },
            "measurement": {
                "before": before,
                "burst": burst,
                "after": after,
                "cleanup": cleanup,
                "delta": self.delta(before, cleanup),
                "idle_samples": samples,
                "memberships": self.memberships(arm, "idle-reclaim"),
            },
        }

    def oom(self, arm: str) -> dict:
        pressure_config = self.config(pressure=True)
        recovery_config = self.config()
        pressure_before = self.snapshot(
            100,
            50 * self.mib,
            50 * self.mib,
            configuration=pressure_config,
        )
        pressure_after = self.snapshot(
            110,
            0,
            250 * self.mib,
            configuration=pressure_config,
            events={"max": 2, "oom": 1, "oom_kill": 1, "oom_group_kill": 1},
            pressure_total=100,
            pids=0,
            populated=0,
        )
        recovery_before = self.snapshot(
            120,
            50 * self.mib,
            50 * self.mib,
            configuration=recovery_config,
        )
        recovery_after = self.snapshot(
            130,
            50 * self.mib,
            80 * self.mib,
            configuration=recovery_config,
            pressure_total=5,
            pids=0,
            populated=0,
        )
        return {
            **self.common(arm, "oom-recovery"),
            "cgroup_config": {
                "pressure": pressure_config,
                "recovery": recovery_config,
            },
            "oracle": {
                "head_before": 6,
                "offline_verify_head": 6,
                "reopen_head": 6,
                "replay_head": 6,
                "followup_head": 7,
                "checkpoint_head": 7,
                "final_verify_head": 7,
                "daemon_returncode": -9,
                "helper_returncode": -9,
            },
            "measurement": {
                "pressure_before": pressure_before,
                "pressure_after": pressure_after,
                "pressure_delta": self.delta(pressure_before, pressure_after),
                "recovery_before": recovery_before,
                "recovery_after": recovery_after,
                "recovery_delta": self.delta(recovery_before, recovery_after),
                "memberships": self.memberships(arm, "oom-recovery", helper=True),
            },
        }

    def stages(self) -> dict:
        return {
            "system": {
                "admission": self.admission("system"),
                "idle-reclaim": self.idle("system", peak_mib=200, stable_mib=120),
                "oom-recovery": self.oom("system"),
            },
            "mimalloc": {
                "admission": self.admission("mimalloc"),
                "idle-reclaim": self.idle("mimalloc", peak_mib=210, stable_mib=126),
                "oom-recovery": self.oom("mimalloc"),
            },
        }

    def test_local_summary_separates_system_and_candidate_safety(self) -> None:
        summary = PRESSURE.summarize(
            "local-characterization", self.stages(), self.environment()
        )
        self.assertTrue(summary["system_safety_pass"])
        self.assertTrue(summary["mimalloc_safety_pass"])
        self.assertTrue(summary["candidate_peak_within_ten_percent"])
        self.assertTrue(summary["candidate_idle_within_ten_percent"])
        self.assertTrue(summary["candidate_resource_pass"])
        self.assertFalse(summary["certification_eligible"])
        self.assertFalse(summary["system_certification_pass"])

    def test_idle_failure_does_not_erase_independent_system_result(self) -> None:
        stages = self.stages()
        stages["mimalloc"]["idle-reclaim"] = self.idle(
            "mimalloc", peak_mib=240, stable_mib=160
        )
        summary = PRESSURE.summarize(
            "local-characterization", stages, self.environment()
        )
        self.assertTrue(summary["system_safety_pass"])
        self.assertFalse(summary["mimalloc_safety_pass"])
        self.assertFalse(summary["candidate_resource_pass"])

    def test_production_mode_requires_every_environment_precondition(self) -> None:
        with self.assertRaisesRegex(PRESSURE.PressureError, "preconditions"):
            PRESSURE.summarize(
                "production-certification", self.stages(), self.environment()
            )
        environment = self.environment(production=True)
        summary = PRESSURE.summarize(
            "production-certification", self.stages(), environment
        )
        self.assertTrue(summary["certification_eligible"])
        self.assertTrue(summary["system_certification_pass"])
        self.assertTrue(summary["candidate_certification_pass"])

        malformed = self.environment()
        malformed["cgroup_controllers"] = [{}]
        with self.assertRaisesRegex(PRESSURE.PressureError, "controllers"):
            PRESSURE.summarize("local-characterization", self.stages(), malformed)

    def test_workload_configuration_and_oracle_must_match_between_arms(self) -> None:
        stages = self.stages()
        stages["mimalloc"]["admission"]["workload"]["parameters"][
            "request_timeout_millis"
        ] = 11_000
        with self.assertRaisesRegex(PRESSURE.PressureError, "workloads differ"):
            PRESSURE.summarize("local-characterization", stages, self.environment())
        stages = self.stages()
        stages["mimalloc"]["oom-recovery"]["oracle"]["head_before"] = 7
        with self.assertRaises(PRESSURE.PressureError):
            PRESSURE.summarize("local-characterization", stages, self.environment())

        stage = self.idle("system", peak_mib=200, stable_mib=120)
        stage["workload"]["parameters"]["memory_reclaim"] = True
        with self.assertRaisesRegex(PRESSURE.PressureError, "artificial reclaim"):
            PRESSURE.validate_stage(stage)

    def test_unexpected_oom_and_wrong_exit_are_valid_failing_observations(self) -> None:
        stages = self.stages()
        admission = stages["system"]["admission"]
        admission["measurement"]["after"]["memory_events"]["oom"] = 1
        admission["measurement"]["delta"] = self.delta(
            admission["measurement"]["before"], admission["measurement"]["after"]
        )
        stages["mimalloc"]["admission"] = copy.deepcopy(admission)
        stages["mimalloc"]["admission"]["arm"] = "mimalloc"
        stages["mimalloc"]["admission"]["artifact_sha256"] = self.candidates[
            "mimalloc"
        ]["artifacts"]["cogniviumd"]["sha256"]
        stages["mimalloc"]["admission"]["allocator_build_identity"] = self.candidates[
            "mimalloc"
        ]["allocator_build_identity"]
        stages["mimalloc"]["admission"]["measurement"]["memberships"] = (
            self.memberships("mimalloc", "admission")
        )
        summary = PRESSURE.summarize(
            "local-characterization", stages, self.environment()
        )
        self.assertFalse(summary["system_safety_pass"])

        stages = self.stages()
        stages["system"]["oom-recovery"]["oracle"]["daemon_returncode"] = 1
        summary = PRESSURE.summarize(
            "local-characterization", stages, self.environment()
        )
        self.assertFalse(summary["system_safety_pass"])

    def test_idle_requires_duration_cadence_burst_and_zero_logical_use(self) -> None:
        stage = self.idle("system", peak_mib=200, stable_mib=120)
        stage["measurement"]["idle_samples"] = stage["measurement"]["idle_samples"][:-1]
        with self.assertRaisesRegex(PRESSURE.PressureError, "sample count"):
            PRESSURE.validate_stage(stage)
        stage = self.idle("system", peak_mib=150, stable_mib=110)
        with self.assertRaisesRegex(PRESSURE.PressureError, "required burst"):
            PRESSURE.validate_stage(stage)
        stage = self.idle("system", peak_mib=200, stable_mib=120)
        stage["measurement"]["idle_samples"][5]["logical_wire_used_bytes"] = 1
        with self.assertRaisesRegex(PRESSURE.PressureError, "logical memory"):
            PRESSURE.validate_stage(stage)
        stage = self.idle("system", peak_mib=200, stable_mib=120)
        stage["measurement"]["cleanup"]["cgroup_events"]["populated"] = 1
        with self.assertRaisesRegex(PRESSURE.PressureError, "cleanup cgroup"):
            PRESSURE.validate_stage(stage)
        stage = self.idle("system", peak_mib=200, stable_mib=120)
        stage["measurement"]["idle_samples"][-1]["memory_current_bytes"] += 1
        with self.assertRaisesRegex(PRESSURE.PressureError, "final idle sample"):
            PRESSURE.validate_stage(stage)

    def populate_staging(self) -> Path:
        staging = Path(
            tempfile.mkdtemp(prefix=".pressure.staging.", dir=self.temporary)
        ).resolve()
        for arm, values in self.stages().items():
            directory = staging / "stages" / arm
            directory.mkdir(parents=True)
            for name, value in values.items():
                (directory / f"{name}.json").write_bytes(PRESSURE.canonical_json(value))
        return staging

    def test_finalize_offline_live_verify_and_tamper_detection(self) -> None:
        staging = self.populate_staging()
        output = self.temporary / "evidence"
        with mock.patch.object(
            PRESSURE.allocator_correctness,
            "candidates",
            return_value=self.candidates,
        ):
            manifest = PRESSURE.finalize(
                system_root="/system",
                mimalloc_root="/mimalloc",
                source_tree=self.tree,
                mode="local-characterization",
                staging=str(staging),
                output=str(output),
                environment=self.environment(),
            )
            result = PRESSURE.verify(str(output), live_candidates=True)
        self.assertTrue(manifest["summary"]["system_safety_pass"])
        self.assertTrue(result["candidate_resource_pass"])
        self.assertEqual(0o555, stat.S_IMODE(output.stat().st_mode))
        self.assertEqual(0o444, stat.S_IMODE((output / "manifest.json").stat().st_mode))

        output.chmod(0o755)
        target = output / "stages/system/admission.json"
        target.chmod(0o644)
        value = json.loads(target.read_bytes())
        value["oracle"]["rejected_requests"] += 1
        target.write_bytes(PRESSURE.canonical_json(value))
        target.chmod(0o444)
        output.chmod(0o555)
        with self.assertRaises(PRESSURE.PressureError):
            PRESSURE.verify(str(output))

    def test_finalize_rejects_missing_stage_and_unknown_file(self) -> None:
        staging = self.populate_staging()
        (staging / "stages/system/admission.json").unlink()
        with mock.patch.object(
            PRESSURE.allocator_correctness,
            "candidates",
            return_value=self.candidates,
        ):
            with self.assertRaises(PRESSURE.PressureError):
                PRESSURE.finalize(
                    system_root="/system",
                    mimalloc_root="/mimalloc",
                    source_tree=self.tree,
                    mode="local-characterization",
                    staging=str(staging),
                    output=str(self.temporary / "missing"),
                    environment=self.environment(),
                )

        staging = self.populate_staging()
        (staging / "extra.json").write_text("{}\n", encoding="utf-8")
        output = self.temporary / "extra-evidence"
        with mock.patch.object(
            PRESSURE.allocator_correctness,
            "candidates",
            return_value=self.candidates,
        ):
            with self.assertRaisesRegex(PRESSURE.PressureError, "files differ"):
                PRESSURE.finalize(
                    system_root="/system",
                    mimalloc_root="/mimalloc",
                    source_tree=self.tree,
                    mode="local-characterization",
                    staging=str(staging),
                    output=str(output),
                    environment=self.environment(),
                )
        self.assertFalse(output.exists())

        staging = self.populate_staging()
        target = staging / "stages/system/admission.json"
        target.write_text(
            json.dumps(json.loads(target.read_bytes()), indent=2) + "\n",
            encoding="utf-8",
        )
        with mock.patch.object(
            PRESSURE.allocator_correctness,
            "candidates",
            return_value=self.candidates,
        ):
            with self.assertRaisesRegex(PRESSURE.PressureError, "not canonical"):
                PRESSURE.finalize(
                    system_root="/system",
                    mimalloc_root="/mimalloc",
                    source_tree=self.tree,
                    mode="local-characterization",
                    staging=str(staging),
                    output=str(self.temporary / "noncanonical"),
                    environment=self.environment(),
                )

    def test_reported_delta_and_candidate_binding_are_recomputed(self) -> None:
        stage = self.admission("system")
        stage["measurement"]["delta"]["memory_events"]["oom"] = 1
        with self.assertRaisesRegex(PRESSURE.PressureError, "delta differs"):
            PRESSURE.validate_stage(stage)
        stage = self.admission("system")
        stage["allocator_build_identity"] = (
            PRESSURE.allocator_correctness.MIMALLOC_IDENTITY
        )
        with self.assertRaisesRegex(PRESSURE.PressureError, "identity"):
            PRESSURE.validate_stage(stage)

    def test_malformed_pressure_and_driver_membership_fail_closed(self) -> None:
        stage = self.admission("system")
        stage["measurement"]["before"]["memory_pressure"]["some"]["avg10"] = True
        with self.assertRaisesRegex(PRESSURE.PressureError, "pressure average"):
            PRESSURE.validate_stage(stage)

        stage = self.oom("system")
        stage["measurement"]["memberships"]["driver_after"] = stage["measurement"][
            "memberships"
        ]["daemon"]
        with self.assertRaisesRegex(PRESSURE.PressureError, "driver cgroup"):
            PRESSURE.validate_stage(stage)

    def test_atomic_publication_never_replaces_existing_output(self) -> None:
        source = self.temporary / "rename-source"
        output = self.temporary / "rename-output"
        source.mkdir()
        output.mkdir()
        (source / "source-marker").write_text("source\n", encoding="utf-8")
        (output / "output-marker").write_text("output\n", encoding="utf-8")
        with self.assertRaisesRegex(PRESSURE.PressureError, "atomically publish"):
            PRESSURE.rename_noreplace(source, output)
        self.assertTrue((source / "source-marker").is_file())
        self.assertTrue((output / "output-marker").is_file())


if __name__ == "__main__":
    unittest.main()
