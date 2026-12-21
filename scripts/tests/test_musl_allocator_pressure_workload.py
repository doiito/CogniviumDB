#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import os
import signal
import shutil
import subprocess
import sys
import tempfile
import types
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
PRESSURE = load("allocator_pressure", LIB / "allocator_pressure.py")
WORKLOAD = load(
    "musl_allocator_pressure_workload_test",
    LIB / "musl_allocator_pressure_workload.py",
)


class FakeLeaf:
    def __init__(
        self,
        snapshots: list,
        *,
        config: CGROUP.CgroupConfig | None = None,
        membership: str = "/test/leaf",
    ) -> None:
        self.config = config or CGROUP.CgroupConfig(
            cpus="0-1",
            mems="0",
            memory_max_bytes=1024 * 1024 * 1024,
            memory_high_bytes=768 * 1024 * 1024,
            pids_max=64,
        )
        self.snapshots = iter(snapshots)
        self.membership = membership

    def snapshot(self):
        return next(self.snapshots)

    def membership_path(self) -> str:
        return self.membership


class AllocatorPressureWorkloadTest(unittest.TestCase):
    tree = "a" * 40
    digest = "b" * 64
    mib = 1024 * 1024

    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools"
        parent.mkdir(parents=True, exist_ok=True)
        self.temporary = Path(
            tempfile.mkdtemp(prefix="allocator-pressure-workload.", dir=parent)
        ).resolve()

    def tearDown(self) -> None:
        shutil.rmtree(self.temporary, ignore_errors=True)

    def workload(self) -> dict:
        return {
            "schema": PRESSURE.WORKLOAD_SCHEMA,
            "profile": PRESSURE.WORKLOAD_PROFILE,
            "stage": "admission",
            "parameters": {
                "query_result_hard_limit_bytes": 256 * self.mib,
                "query_wire_hard_limit_bytes": 64 * self.mib,
                "payload_bytes": 256 * 1024,
                "preload_resources": 16,
                "concurrency": 4,
                "request_timeout_millis": 10_000,
                "stage_timeout_millis": 120_000,
            },
        }

    def idle_workload(self) -> dict:
        return {
            "schema": PRESSURE.WORKLOAD_SCHEMA,
            "profile": PRESSURE.WORKLOAD_PROFILE,
            "stage": "idle-reclaim",
            "parameters": {
                "connections": 16,
                "payload_bytes": self.mib,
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
        }

    def oom_workload(self) -> dict:
        return {
            "schema": PRESSURE.WORKLOAD_SCHEMA,
            "profile": PRESSURE.WORKLOAD_PROFILE,
            "stage": "oom-recovery",
            "parameters": {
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
        }

    def snapshot(
        self,
        clock: int,
        current: int,
        peak: int,
        *,
        pids: int,
        populated: int,
        configuration: CGROUP.CgroupConfig | None = None,
        events: dict[str, int] | None = None,
    ):
        config = configuration or CGROUP.CgroupConfig(
            cpus="0-1",
            mems="0",
            memory_max_bytes=1024 * self.mib,
            memory_high_bytes=768 * self.mib,
            pids_max=64,
        )
        memory_events = {
            "low": 0,
            "high": 0,
            "max": 0,
            "oom": 0,
            "oom_kill": 0,
            "oom_group_kill": 0,
        }
        memory_events.update(events or {})
        return CGROUP.CgroupSnapshot(
            monotonic_ns=clock,
            memory_current_bytes=current,
            memory_peak_bytes=peak,
            memory_max_bytes=config.memory_max_bytes,
            memory_high_bytes=config.memory_high_bytes,
            memory_swap_max_bytes=0,
            memory_stat={"anon": current, "file": 0, "kernel": 0, "slab": 0},
            memory_events=memory_events,
            memory_pressure={
                "some": {"avg10": 0.0, "avg60": 0.0, "avg300": 0.0, "total": 0},
                "full": {"avg10": 0.0, "avg60": 0.0, "avg300": 0.0, "total": 0},
            },
            pids_current=pids,
            pids_max=config.pids_max,
            pids_events={"max": 0},
            cgroup_events={"populated": populated, "frozen": 0},
            cpus_effective=config.cpus,
            mems_effective=config.mems,
        )

    @staticmethod
    def metrics(head: int, admissions: int, rejections: int) -> dict:
        return {
            "commit_seq": head,
            "query_result_memory": {"used": 0, "peak": 100, "limit": 1000},
            "query_wire_memory": {"used": 0, "peak": 100, "limit": 1000},
            "query_result_memory_admissions_total": admissions,
            "query_result_memory_rejections": rejections,
            "query_wire_memory_admissions_total": 0,
            "query_wire_memory_rejections": 0,
        }

    def candidate(self) -> dict:
        identity = WORKLOAD.allocator_correctness.SYSTEM_IDENTITY
        return {
            "source_tree": self.tree,
            "artifacts": {
                "cogniviumd": {
                    "path": str(self.temporary / "cogniviumd"),
                    "sha256": self.digest,
                    "allocator_build_identity": identity,
                }
            },
        }

    def test_admission_orchestrates_rejection_survival_verify_and_reopen(self) -> None:
        before = self.snapshot(1, 80 * self.mib, 100 * self.mib, pids=1, populated=1)
        after = self.snapshot(2, 0, 180 * self.mib, pids=0, populated=0)
        leaf = FakeLeaf([before, after])
        handles = []

        def start(*_args, **kwargs):
            kwargs["log"].write_text("daemon\n", encoding="utf-8")
            handle = types.SimpleNamespace(membership="/test/admission")
            handles.append(handle)
            return handle

        def cli(*_args, **kwargs):
            kwargs["stdout_path"].write_text(
                '{"valid":true,"commit_seq":18}\n', encoding="utf-8"
            )
            kwargs["stderr_path"].write_text("verify\n", encoding="utf-8")
            return {"valid": True, "commit_seq": 18}

        metric_values = [
            self.metrics(17, 100, 3),
            self.metrics(17, 104, 7),
            self.metrics(18, 106, 7),
            self.metrics(18, 107, 7),
        ]
        with (
            mock.patch.object(
                WORKLOAD.product,
                "verify_artifact",
                return_value=Path(self.candidate()["artifacts"]["cogniviumd"]["path"]),
            ),
            mock.patch.object(WORKLOAD, "digest", return_value=self.digest),
            mock.patch.object(
                WORKLOAD.allocator_cgroup,
                "process_membership",
                side_effect=["/driver", "/driver"],
            ),
            mock.patch.object(WORKLOAD, "start_daemon", side_effect=start),
            mock.patch.object(WORKLOAD, "stop_daemon"),
            mock.patch.object(WORKLOAD, "preload_chunks", return_value=["chunk-0"]),
            mock.patch.object(WORKLOAD, "logical_metrics", side_effect=metric_values),
            mock.patch.object(
                WORKLOAD, "run_rejections", return_value=["QUERY_RESULT_MEMORY"] * 4
            ),
            mock.patch.object(
                WORKLOAD, "point_resource", return_value={"id": "chunk-0", "version": 1}
            ),
            mock.patch.object(
                WORKLOAD, "create_resource", return_value={"commit_seq": 18}
            ),
            mock.patch.object(WORKLOAD, "run_leaf_cli", side_effect=cli),
        ):
            stage = WORKLOAD.run_admission(
                arm="system",
                candidate=self.candidate(),
                source_tree=self.tree,
                leaf=leaf,
                root=self.temporary / "stage",
                port=39001,
                workload=self.workload(),
            )
        self.assertEqual(2, len(handles))
        self.assertEqual("QUERY_RESULT_MEMORY", stage["oracle"]["rejection_code"])
        self.assertEqual(4, stage["oracle"]["logical_rejections_delta"])
        self.assertEqual(18, stage["oracle"]["reopen_head"])
        self.assertTrue(PRESSURE.validate_stage(stage)["pass"])

    def test_admission_failure_force_stops_and_preserves_stage_root(self) -> None:
        before = self.snapshot(1, 80 * self.mib, 100 * self.mib, pids=1, populated=1)
        handle = types.SimpleNamespace(
            process=object(), capture=mock.Mock(), membership="/test/admission"
        )
        with (
            mock.patch.object(
                WORKLOAD.product,
                "verify_artifact",
                return_value=self.temporary / "cogniviumd",
            ),
            mock.patch.object(
                WORKLOAD.allocator_cgroup, "process_membership", return_value="/driver"
            ),
            mock.patch.object(WORKLOAD, "start_daemon", return_value=handle),
            mock.patch.object(
                WORKLOAD,
                "preload_chunks",
                side_effect=WORKLOAD.WorkloadError("injected"),
            ),
            mock.patch.object(WORKLOAD, "force_stop") as force,
        ):
            with self.assertRaisesRegex(WORKLOAD.WorkloadError, "injected"):
                WORKLOAD.run_admission(
                    arm="system",
                    candidate=self.candidate(),
                    source_tree=self.tree,
                    leaf=FakeLeaf([before]),
                    root=self.temporary / "failed-stage",
                    port=39001,
                    workload=self.workload(),
                )
        force.assert_called_once_with(handle.process)
        handle.capture.finish.assert_called_once_with()
        self.assertTrue((self.temporary / "failed-stage").is_dir())

    def test_idle_orchestrates_burst_live_samples_and_cleanup(self) -> None:
        before = self.snapshot(10, 100 * self.mib, 100 * self.mib, pids=1, populated=1)
        burst = self.snapshot(20, 220 * self.mib, 220 * self.mib, pids=1, populated=1)
        after = self.snapshot(30, 120 * self.mib, 220 * self.mib, pids=1, populated=1)
        cleanup = self.snapshot(40, 50 * self.mib, 220 * self.mib, pids=0, populated=0)
        leaf = FakeLeaf([before, cleanup])
        samples = []
        for ordinal in range(301):
            current = 220 if ordinal == 0 else 120
            samples.append(
                {
                    "elapsed_millis": ordinal * 1000,
                    "memory_current_bytes": current * self.mib,
                    "rss_bytes": (current - 5) * self.mib,
                    "high_water_bytes": 220 * self.mib,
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
        before_metrics = self.metrics(9, 10, 0)
        burst_metrics = self.metrics(9, 26, 0)
        after_metrics = self.metrics(9, 327, 0)

        def start(*_args, **kwargs):
            kwargs["log"].write_text("idle daemon\n", encoding="utf-8")
            return types.SimpleNamespace(membership="/test/idle")

        with (
            mock.patch.object(
                WORKLOAD.product,
                "verify_artifact",
                return_value=self.temporary / "cogniviumd",
            ),
            mock.patch.object(WORKLOAD, "digest", return_value=self.digest),
            mock.patch.object(
                WORKLOAD.allocator_cgroup,
                "process_membership",
                side_effect=["/driver", "/driver"],
            ),
            mock.patch.object(WORKLOAD, "start_daemon", side_effect=start),
            mock.patch.object(WORKLOAD, "stop_daemon"),
            mock.patch.object(WORKLOAD, "preload_chunks"),
            mock.patch.object(
                WORKLOAD, "logical_metrics", side_effect=[before_metrics, burst_metrics]
            ),
            mock.patch.object(WORKLOAD, "run_burst", return_value=(128, burst)),
            mock.patch.object(
                WORKLOAD,
                "collect_idle_samples",
                return_value=(samples, after, after_metrics, 301),
            ),
        ):
            stage = WORKLOAD.run_idle_reclaim(
                arm="system",
                candidate=self.candidate(),
                source_tree=self.tree,
                leaf=leaf,
                root=self.temporary / "idle-stage",
                port=39002,
                workload=self.idle_workload(),
            )
        observation = PRESSURE.validate_stage(stage)
        self.assertTrue(observation["pass"])
        self.assertEqual(301, stage["oracle"]["ready_probes"])
        self.assertEqual(120 * self.mib, observation["stable_idle_current_bytes"])

    def test_idle_burst_observes_while_all_responses_are_held(self) -> None:
        held = 0
        held_lock = WORKLOAD.threading.Lock()

        def query(
            _port,
            resources,
            *,
            deadline,
            headers_ready,
            release,
        ):
            nonlocal held
            del deadline
            with held_lock:
                held += 1
            headers_ready.wait(timeout=5)
            self.assertTrue(release.wait(timeout=5))
            with held_lock:
                held -= 1
            return resources

        def observe():
            with held_lock:
                self.assertEqual(4, held)
            return "held-snapshot"

        with mock.patch.object(WORKLOAD, "held_burst_query", side_effect=query):
            completed, observed = WORKLOAD.run_burst(
                39002,
                4,
                8,
                deadline=WORKLOAD.Deadline.from_millis(5_000),
                observe=observe,
            )
        self.assertEqual(32, completed)
        self.assertEqual("held-snapshot", observed)
        self.assertEqual(0, held)

    def test_oom_orchestrates_group_kill_and_durable_recovery(self) -> None:
        pressure_config = CGROUP.CgroupConfig(
            cpus="0-1",
            mems="0",
            memory_max_bytes=256 * self.mib,
            memory_high_bytes=192 * self.mib,
            pids_max=64,
        )
        recovery_config = CGROUP.CgroupConfig(
            cpus="0-1",
            mems="0",
            memory_max_bytes=512 * self.mib,
            memory_high_bytes=384 * self.mib,
            pids_max=64,
        )
        pressure_before = self.snapshot(
            100,
            50 * self.mib,
            50 * self.mib,
            pids=0,
            populated=0,
            configuration=pressure_config,
        )
        pressure_after = self.snapshot(
            110,
            0,
            250 * self.mib,
            pids=0,
            populated=0,
            configuration=pressure_config,
            events={"max": 2, "oom": 1, "oom_kill": 1, "oom_group_kill": 1},
        )
        recovery_before = self.snapshot(
            120,
            50 * self.mib,
            50 * self.mib,
            pids=0,
            populated=0,
            configuration=recovery_config,
        )
        recovery_after = self.snapshot(
            130,
            50 * self.mib,
            80 * self.mib,
            pids=0,
            populated=0,
            configuration=recovery_config,
        )
        pressure_leaf = FakeLeaf(
            [pressure_before],
            config=pressure_config,
            membership="/test/pressure",
        )
        recovery_leaf = FakeLeaf(
            [recovery_before, recovery_after],
            config=recovery_config,
            membership="/test/recovery",
        )

        def start(*_args, **kwargs):
            kwargs["log"].write_text("daemon\n", encoding="utf-8")
            return types.SimpleNamespace(membership=kwargs["leaf"].membership_path())

        def helper(*args, **_kwargs):
            args[2].write_text("helper\n", encoding="utf-8")
            return types.SimpleNamespace(membership="/test/pressure")

        def cli(*_args, **kwargs):
            command = kwargs["arguments"][0]
            value = (
                {"commit_seq": 2}
                if command == "checkpoint"
                else {
                    "valid": True,
                    "commit_seq": 1 if "offline" in kwargs["stdout_path"].name else 2,
                }
            )
            kwargs["stdout_path"].write_text(
                f"{value!r}\n".replace("'", '"'), encoding="utf-8"
            )
            kwargs["stderr_path"].write_text("sealed cli\n", encoding="utf-8")
            return value

        metrics = self.metrics(1, 1, 0)
        with (
            mock.patch.object(
                WORKLOAD.product,
                "verify_artifact",
                return_value=self.temporary / "cogniviumd",
            ),
            mock.patch.object(WORKLOAD, "digest", return_value=self.digest),
            mock.patch.object(
                WORKLOAD.allocator_cgroup,
                "process_membership",
                side_effect=["/driver", "/driver"],
            ),
            mock.patch.object(WORKLOAD, "start_daemon", side_effect=start),
            mock.patch.object(WORKLOAD, "stop_daemon"),
            mock.patch.object(
                WORKLOAD,
                "create_resource",
                side_effect=[{"commit_seq": 1}, {"commit_seq": 2}],
            ),
            mock.patch.object(
                WORKLOAD, "logical_metrics", side_effect=[metrics, metrics, metrics]
            ),
            mock.patch.object(WORKLOAD, "point_resource"),
            mock.patch.object(WORKLOAD, "start_pressure_helper", side_effect=helper),
            mock.patch.object(
                WORKLOAD,
                "wait_pressure_outcome",
                return_value=(pressure_after, -9, -9),
            ),
            mock.patch.object(WORKLOAD, "run_leaf_cli", side_effect=cli),
            mock.patch.object(
                WORKLOAD, "replay_resource", return_value={"commit_seq": 1}
            ),
        ):
            stage = WORKLOAD.run_oom_recovery(
                arm="system",
                candidate=self.candidate(),
                source_tree=self.tree,
                pressure_leaf=pressure_leaf,
                recovery_leaf=recovery_leaf,
                root=self.temporary / "oom-stage",
                port=39003,
                workload=self.oom_workload(),
            )
        observation = PRESSURE.validate_stage(stage)
        self.assertTrue(observation["pass"])
        self.assertEqual(-9, stage["oracle"]["daemon_returncode"])
        self.assertEqual(2, stage["oracle"]["final_verify_head"])
        self.assertEqual(
            "/test/recovery", stage["measurement"]["memberships"]["recovery_daemon"]
        )

    def test_pressure_helper_stops_before_allocating(self) -> None:
        process = subprocess.Popen(
            [
                sys.executable,
                str(LIB / "musl_allocator_pressure_workload.py"),
                "pressure-helper",
                "--chunk-bytes",
                str(self.mib),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        try:
            WORKLOAD.wait_stopped(process, WORKLOAD.Deadline.from_millis(5_000))
            status = (Path("/proc") / str(process.pid) / "status").read_text(
                encoding="utf-8"
            )
            self.assertEqual("T", WORKLOAD.product.process_state(status))
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=5)
            if process.stdout is not None:
                process.stdout.close()

    def test_oom_timeout_cleanup_cannot_be_mistaken_for_group_kill(self) -> None:
        class Process:
            def __init__(self, pid: int) -> None:
                self.pid = pid
                self.returncode = None

            def poll(self):
                return self.returncode

            def wait(self, timeout=None):
                del timeout
                return self.returncode

        daemon_process = Process(101)
        helper_process = Process(102)
        daemon_capture = mock.Mock()
        helper_capture = mock.Mock()
        daemon = types.SimpleNamespace(process=daemon_process, capture=daemon_capture)
        helper = types.SimpleNamespace(process=helper_process, capture=helper_capture)

        def kill(process):
            process.returncode = -9

        with mock.patch.object(WORKLOAD, "force_stop", side_effect=kill) as force:
            with self.assertRaisesRegex(
                WORKLOAD.WorkloadError, "survived the OOM deadline"
            ):
                WORKLOAD.wait_pressure_outcome(
                    daemon,
                    helper,
                    mock.Mock(),
                    1,
                    deadline=WORKLOAD.Deadline.from_millis(5_000),
                )
        self.assertEqual(2, force.call_count)
        daemon_capture.finish.assert_called_once_with()
        helper_capture.finish.assert_called_once_with()

    def test_log_records_reject_credentials_and_multiple_links(self) -> None:
        path = self.temporary / "daemon.log"
        path.write_text(f"credential={WORKLOAD.TOKEN}\n", encoding="utf-8")
        with self.assertRaisesRegex(WORKLOAD.WorkloadError, "leaked credential"):
            WORKLOAD.log_records([path])

        path.write_text("safe\n", encoding="utf-8")
        alias = self.temporary / "alias.log"
        os.link(path, alias)
        with self.assertRaisesRegex(WORKLOAD.WorkloadError, "log differs"):
            WORKLOAD.log_records([path])

    def test_logical_metrics_rejects_malformed_memory_usage(self) -> None:
        value = self.metrics(1, 2, 3)
        with mock.patch.object(WORKLOAD, "request_json", return_value=(200, value)):
            self.assertEqual(value, WORKLOAD.logical_metrics(39001))
        value["query_result_memory"]["used"] = True
        with mock.patch.object(WORKLOAD, "request_json", return_value=(200, value)):
            with self.assertRaises(WORKLOAD.WorkloadError):
                WORKLOAD.logical_metrics(39001)


if __name__ == "__main__":
    unittest.main()
