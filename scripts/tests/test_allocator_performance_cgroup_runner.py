#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import io
import os
import shutil
import subprocess
import sys
import tempfile
import types
import unittest
from contextlib import ExitStack, redirect_stderr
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
PERFORMANCE = load("allocator_performance", LIB / "allocator_performance.py")
RUNNER = load(
    "allocator_performance_cgroup_runner_test",
    LIB / "allocator_performance_cgroup_runner.py",
)


class FakeLeaf:
    def __init__(self, parent, path: Path, config) -> None:
        self.parent = parent
        self.path = path
        self.name = path.name
        self.config = config
        self.removed = False
        self.verified: list[int] = []
        self.snapshots = []
        path.mkdir()

    def membership_path(self) -> str:
        return "/" + self.path.relative_to(self.parent.mount_root).as_posix()

    def verify_pid(self, pid: int) -> None:
        self.verified.append(pid)

    def snapshot(self):
        return self.snapshots.pop(0)

    def remove_empty(self) -> None:
        self.path.rmdir()
        self.removed = True


class FakeParent:
    def __init__(self, mount_root: Path, path: Path) -> None:
        self.mount_root = mount_root
        self.membership_root = "/"
        self.path = path
        self.cpus_effective = (2, 3)
        self.mems_effective = (0,)
        self.created: list[tuple[str, str, str, object, FakeLeaf]] = []

    def create_leaf(self, nonce, arm, stage, config):
        leaf = FakeLeaf(
            self,
            self.path / f"cognivium-{nonce}-{arm}-{stage}",
            config,
        )
        self.created.append((nonce, arm, stage, config, leaf))
        return leaf


class AllocatorPerformanceCgroupRunnerTest(unittest.TestCase):
    tree = "a" * 40

    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools"
        parent.mkdir(parents=True, exist_ok=True)
        self.temporary = Path(
            tempfile.mkdtemp(prefix="allocator-performance-cgroup-runner.", dir=parent)
        ).resolve()
        self.system = self.temporary / "system"
        self.mimalloc = self.temporary / "mimalloc"
        self.scratch_parent = self.temporary / "scratch"
        self.mount = self.temporary / "cgroup"
        self.delegated = self.mount / "delegated"
        for path in (
            self.system,
            self.mimalloc,
            self.scratch_parent,
            self.delegated,
        ):
            path.mkdir(parents=True)

    def tearDown(self) -> None:
        shutil.rmtree(self.temporary, ignore_errors=True)

    def candidates(self) -> dict:
        return {
            arm: {"root": str(root), "source_tree": self.tree, "arm": arm}
            for arm, root in (
                ("system", self.system),
                ("mimalloc", self.mimalloc),
            )
        }

    def arguments(self) -> dict:
        return {
            "system_root": str(self.system),
            "mimalloc_root": str(self.mimalloc),
            "source_tree": self.tree,
            "output": str(self.temporary / "evidence"),
            "scratch_parent": str(self.scratch_parent),
            "cgroup_mount": str(self.mount),
            "delegated_parent": str(self.delegated),
            "cpus": "2-3",
            "mems": "0",
            "pairs": 30,
            "base_port": 20_000,
        }

    @staticmethod
    def pressure() -> dict[str, str]:
        return {
            "cpu": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0",
            "io": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            "full avg10=0.00 avg60=0.00 avg300=0.00 total=0",
            "memory": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            "full avg10=0.00 avg60=0.00 avg300=0.00 total=0",
        }

    def patches(self, fake_parent, candidates, *, execute):
        def finalize(**arguments):
            os.rename(arguments["staging"], arguments["output"])
            return {
                "schema": PERFORMANCE.SCHEMA,
                "mode": "production-certification",
                "source_tree": self.tree,
            }

        return (
            mock.patch.object(RUNNER.common, "filesystem_type", return_value="ext4"),
            mock.patch.object(RUNNER.allocator_correctness, "clean_tree"),
            mock.patch.object(
                RUNNER.common, "stable_candidates", return_value=candidates
            ),
            mock.patch.object(
                RUNNER.allocator_cgroup.DelegatedParent,
                "open",
                return_value=fake_parent,
            ),
            mock.patch.object(
                RUNNER.common,
                "capture_environment",
                return_value={"architecture": "x86_64"},
            ),
            mock.patch.object(RUNNER.common, "stable_environment"),
            mock.patch.object(RUNNER.common, "verify_parent"),
            mock.patch.object(
                RUNNER.allocator_pressure,
                "environment_preconditions",
                return_value=True,
            ),
            mock.patch.object(
                RUNNER.allocator_performance,
                "pressure",
                side_effect=lambda: self.pressure(),
            ),
            mock.patch.object(
                RUNNER.allocator_performance,
                "available_bytes",
                return_value=16 * RUNNER.GIB,
            ),
            mock.patch.object(RUNNER, "execute_sample", side_effect=execute),
            mock.patch.object(
                RUNNER, "complete_environment", side_effect=lambda value: value
            ),
            mock.patch.object(
                RUNNER.allocator_performance, "finalize", side_effect=finalize
            ),
            mock.patch.object(
                RUNNER.allocator_performance,
                "verify",
                return_value={
                    "schema": PERFORMANCE.SCHEMA,
                    "mode": "production-certification",
                    "source_tree": self.tree,
                    "pairs": 30,
                },
            ),
            mock.patch.object(RUNNER.secrets, "token_hex", return_value="1" * 16),
        )

    def test_execution_authority_uses_one_launcher_and_exact_roles(self) -> None:
        parent = FakeParent(self.mount, self.delegated)
        leaf = parent.create_leaf(
            "1" * 16,
            "system",
            "perf-00",
            RUNNER.cgroup_config("2-3", "0"),
        )
        binary = self.system / "cogniviumd"
        binary.write_bytes(b"binary")
        execution = RUNNER.CgroupProductExecution(leaf)
        commands = {}
        process = types.SimpleNamespace(pid=123, poll=lambda: None)
        for role in PERFORMANCE.PRODUCT_LAUNCH_ROLES:
            commands[role] = execution.command(role, binary, [role])
            if role in PERFORMANCE.LIVE_PRODUCT_ROLES:
                execution.started(role, process)
        roles, memberships = execution.evidence()
        self.assertEqual(list(PERFORMANCE.PRODUCT_LAUNCH_ROLES), roles)
        self.assertEqual(set(PERFORMANCE.LIVE_PRODUCT_ROLES), set(memberships))
        self.assertTrue(
            all(command[1] == str(RUNNER.LAUNCHER) for command in commands.values())
        )
        self.assertIn("--allow-populated", commands["mcp"])
        self.assertTrue(
            all(
                "--allow-populated" not in command
                for role, command in commands.items()
                if role != "mcp"
            )
        )
        with self.assertRaisesRegex(RUNNER.RunnerError, "launch order"):
            execution.command("daemon", binary, [])

    def test_execute_sample_injects_complete_cgroup_measurement(self) -> None:
        parent = FakeParent(self.mount, self.delegated)
        leaf = parent.create_leaf(
            "1" * 16,
            "system",
            "perf-00",
            RUNNER.cgroup_config("2-3", "0"),
        )
        events = {name: 0 for name in CGROUP.REQUIRED_MEMORY_EVENTS}
        pressure = {
            name: {"avg10": 0.0, "avg60": 0.0, "avg300": 0.0, "total": 0}
            for name in ("some", "full")
        }

        def snapshot(clock, peak):
            return CGROUP.CgroupSnapshot(
                monotonic_ns=clock,
                memory_current_bytes=0,
                memory_peak_bytes=peak,
                memory_max_bytes=RUNNER.MEMORY_MAX_BYTES,
                memory_high_bytes=RUNNER.MEMORY_HIGH_BYTES,
                memory_swap_max_bytes=0,
                memory_stat={"anon": 0, "file": 0, "kernel": 0, "slab": 0},
                memory_events=dict(events),
                memory_pressure=pressure,
                pids_current=0,
                pids_max=RUNNER.PIDS_MAX,
                pids_events={"max": 0},
                cgroup_events={"populated": 0, "frozen": 0},
                cpus_effective="2-3",
                mems_effective="0",
            )

        leaf.snapshots = [snapshot(1, 0), snapshot(2, 64 * 1024 * 1024)]
        binary = self.system / "cogniviumd"
        binary.write_bytes(b"binary")
        process = types.SimpleNamespace(pid=123, poll=lambda: None)
        resources = {
            "samples": 1,
            "peak_rss_bytes": 1,
            "high_water_bytes": 1,
            "user_ticks": 0,
            "system_ticks": 0,
            "voluntary_context_switches": 0,
            "nonvoluntary_context_switches": 0,
            "minor_faults": 0,
            "major_faults": 0,
            "read_bytes": 0,
            "write_bytes": 0,
            "read_calls": 0,
            "write_calls": 0,
        }

        def workload_sample(**arguments):
            execution = arguments["execution"]
            for role in PERFORMANCE.PRODUCT_LAUNCH_ROLES:
                execution.command(role, binary, [role])
                if role in PERFORMANCE.LIVE_PRODUCT_ROLES:
                    execution.started(role, process)
            return {
                "schema": PERFORMANCE.SAMPLE_SCHEMA,
                "arm": "system",
                "ordinal": 0,
                "warmup": False,
                "source_tree": self.tree,
                "artifact_sha256": {
                    "cogniviumd": "1" * 64,
                    "cognivium-mcp": "2" * 64,
                },
                "oracle": {"head": 1},
                "metrics": {name: 1 for name in PERFORMANCE.METRICS},
                "resources": {"daemon": resources, "mcp": resources},
                "cgroup": None,
            }

        with (
            mock.patch.object(
                RUNNER.allocator_cgroup,
                "process_membership",
                return_value="/driver",
            ),
            mock.patch.object(
                RUNNER,
                "occupancy",
                side_effect=[
                    {"before_procs": [], "before_threads": []},
                    {"after_procs": [], "after_threads": []},
                ],
            ),
            mock.patch.object(
                RUNNER.workload, "run_sample", side_effect=workload_sample
            ),
        ):
            sample = RUNNER.execute_sample(
                arm="system",
                candidate={},
                source_tree=self.tree,
                ordinal=0,
                root=self.temporary / "sample",
                port=20_000,
                leaf=leaf,
            )
        self.assertEqual(
            64 * 1024 * 1024, sample["cgroup"]["after"]["memory_peak_bytes"]
        )
        self.assertEqual(
            list(PERFORMANCE.PRODUCT_LAUNCH_ROLES), sample["cgroup"]["launch_roles"]
        )
        PERFORMANCE.validate_cgroup(sample["cgroup"])

    def test_runner_executes_62_unique_leaves_and_cleans_success(self) -> None:
        fake_parent = FakeParent(self.mount, self.delegated)
        candidates = self.candidates()
        calls = []

        def execute(**arguments):
            arguments["root"].mkdir()
            calls.append(
                (
                    arguments["ordinal"],
                    arguments["arm"],
                    arguments["port"],
                    arguments["leaf"].path.name,
                )
            )
            return {"arm": arguments["arm"], "ordinal": arguments["ordinal"]}

        patches = self.patches(fake_parent, candidates, execute=execute)
        with ExitStack() as stack:
            mocks = [stack.enter_context(patch) for patch in patches]
            result = RUNNER.run(**self.arguments())

        self.assertEqual(PERFORMANCE.SCHEMA, result["schema"])
        self.assertEqual(62, len(calls))
        self.assertEqual(62, len(fake_parent.created))
        self.assertEqual(62, len({item[3] for item in calls}))
        self.assertEqual(62, len({item[2] for item in calls}))
        self.assertEqual(
            [
                (-1, "system"),
                (-1, "mimalloc"),
                (0, "system"),
                (0, "mimalloc"),
                (1, "mimalloc"),
                (1, "system"),
            ],
            [(ordinal, arm) for ordinal, arm, _, _ in calls[:6]],
        )
        self.assertTrue(all(item[-1].removed for item in fake_parent.created))
        self.assertTrue((self.temporary / "evidence").is_dir())
        self.assertEqual([], list(self.scratch_parent.iterdir()))
        self.assertEqual(126, mocks[2].call_count)
        self.assertEqual(125, mocks[5].call_count)
        self.assertEqual(250, mocks[6].call_count)

    def test_runner_preserves_failed_leaf_staging_and_scratch(self) -> None:
        fake_parent = FakeParent(self.mount, self.delegated)
        candidates = self.candidates()

        def fail(**arguments):
            arguments["root"].mkdir()
            raise RUNNER.workload.WorkloadError("injected performance failure")

        patches = self.patches(fake_parent, candidates, execute=fail)
        messages = io.StringIO()
        with ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(redirect_stderr(messages))
            with self.assertRaisesRegex(
                RUNNER.workload.WorkloadError, "injected performance"
            ):
                RUNNER.run(**self.arguments())

        self.assertEqual(1, len(fake_parent.created))
        self.assertFalse(fake_parent.created[0][-1].removed)
        self.assertTrue(fake_parent.created[0][-1].path.is_dir())
        self.assertEqual(1, len(list(self.temporary.glob(".evidence.staging.*"))))
        retained = list(
            self.scratch_parent.glob(".allocator-performance-cgroup-scratch.*")
        )
        self.assertEqual(1, len(retained))
        self.assertTrue((retained[0] / "warmup/system").is_dir())
        self.assertIn("leaves preserved", messages.getvalue())

    def test_candidate_drift_preserves_active_leaf(self) -> None:
        fake_parent = FakeParent(self.mount, self.delegated)
        candidates = self.candidates()

        def execute(**arguments):
            arguments["root"].mkdir()
            return {"arm": arguments["arm"], "ordinal": arguments["ordinal"]}

        patches = self.patches(fake_parent, candidates, execute=execute)
        messages = io.StringIO()
        with ExitStack() as stack:
            mocks = [stack.enter_context(patch) for patch in patches]
            mocks[2].side_effect = [
                candidates,
                candidates,
                RUNNER.common.RunnerError("candidate drift"),
            ]
            stack.enter_context(redirect_stderr(messages))
            with self.assertRaisesRegex(RUNNER.common.RunnerError, "candidate drift"):
                RUNNER.run(**self.arguments())
        self.assertEqual(1, len(fake_parent.created))
        self.assertTrue(fake_parent.created[0][-1].path.is_dir())
        self.assertIn("leaves preserved", messages.getvalue())

    def test_partial_initialization_preserves_staging(self) -> None:
        fake_parent = FakeParent(self.mount, self.delegated)
        candidates = self.candidates()
        patches = self.patches(
            fake_parent,
            candidates,
            execute=lambda **_arguments: {},
        )
        original_mkdtemp = tempfile.mkdtemp

        def create_staging(output):
            return Path(
                original_mkdtemp(prefix=f".{output.name}.staging.", dir=output.parent)
            ).resolve()

        messages = io.StringIO()
        with ExitStack() as stack:
            for patch in patches:
                stack.enter_context(patch)
            stack.enter_context(
                mock.patch.object(
                    RUNNER.allocator_performance,
                    "new_staging",
                    side_effect=create_staging,
                )
            )
            stack.enter_context(
                mock.patch.object(
                    RUNNER.tempfile,
                    "mkdtemp",
                    side_effect=OSError("scratch creation failed"),
                )
            )
            stack.enter_context(redirect_stderr(messages))
            with self.assertRaisesRegex(OSError, "scratch creation failed"):
                RUNNER.run(**self.arguments())
        retained = list(self.temporary.glob(".evidence.staging.*"))
        self.assertEqual(1, len(retained))
        self.assertEqual([], list(self.scratch_parent.iterdir()))
        self.assertIn(str(retained[0]), messages.getvalue())

    def test_paths_pair_count_and_shell_entry_fail_closed(self) -> None:
        arguments = self.arguments()
        arguments["pairs"] = 29
        with self.assertRaisesRegex(RUNNER.RunnerError, "pair count"):
            RUNNER.run(**arguments)
        arguments = self.arguments()
        arguments["scratch_parent"] = str(self.delegated)
        with self.assertRaisesRegex(RUNNER.RunnerError, "inside cgroupfs"):
            RUNNER.run(**arguments)

        entry = ROOT / "scripts" / "run-musl-allocator-performance-cgroup.sh"
        self.assertTrue(os.access(entry, os.X_OK))
        result = subprocess.run(
            [str(entry)],
            cwd=ROOT,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        self.assertEqual(2, result.returncode)
        self.assertIn("usage: run-musl-allocator-performance-cgroup.sh", result.stderr)


if __name__ == "__main__":
    unittest.main()
