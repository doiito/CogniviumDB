#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import io
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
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
    "musl_allocator_pressure_workload", LIB / "musl_allocator_pressure_workload.py"
)
RUNNER = load("allocator_pressure_runner_test", LIB / "allocator_pressure_runner.py")


class FakeLeaf:
    def __init__(self, path: Path, config) -> None:
        self.path = path
        self.config = config
        self.removed = False
        path.mkdir()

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
        self.created = []

    def create_leaf(self, nonce, arm, stage, config):
        leaf = FakeLeaf(self.path / f"cognivium-{nonce}-{arm}-{stage}", config)
        self.created.append((nonce, arm, stage, config, leaf))
        return leaf


class AllocatorPressureRunnerTest(unittest.TestCase):
    tree = "a" * 40

    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools"
        parent.mkdir(parents=True, exist_ok=True)
        self.temporary = Path(
            tempfile.mkdtemp(prefix="allocator-pressure-runner.", dir=parent)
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

    @staticmethod
    def write(path: Path, value: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(value, encoding="utf-8")

    def host_fixture(self):
        proc = self.temporary / "proc"
        sys_root = self.temporary / "sys"
        host = self.temporary / "host"
        host.mkdir()
        self.write(proc / "sys/kernel/osrelease", "6.12.1-production\n")
        self.write(proc / "version", "Linux production\n")
        self.write(proc / "cpuinfo", "processor : 0\nflags : sse avx\n")
        self.write(proc / "swaps", "Filename Type Size Used Priority\n")
        self.write(proc / "1/cgroup", "0::/init\n")
        self.write(proc / f"{os.getpid()}/cgroup", "0::/driver\n")
        self.write(
            proc / "self/mountinfo",
            f"1 0 0:1 / {self.mount} rw,nosuid - cgroup2 cgroup rw\n",
        )
        self.write(self.delegated / "cgroup.controllers", "cpuset memory pids\n")
        self.write(self.delegated / "cgroup.subtree_control", "cpuset memory pids\n")
        self.write(self.delegated / "cgroup.type", "domain\n")
        self.write(self.delegated / "cgroup.procs", "")
        self.write(self.delegated / "cgroup.threads", "")
        self.write(self.delegated / "cpuset.cpus.effective", "2-3\n")
        self.write(self.delegated / "cpuset.mems.effective", "0\n")
        self.write(self.delegated / "cpuset.cpus.partition", "isolated\n")
        self.write(self.delegated / "cpuset.cpus.exclusive.effective", "2-3\n")
        return proc, sys_root, host

    def candidate_pair(self):
        return {
            "system": {
                "root": str(self.system),
                "source_tree": self.tree,
                "arm": "system",
            },
            "mimalloc": {
                "root": str(self.mimalloc),
                "source_tree": self.tree,
                "arm": "mimalloc",
            },
        }

    def run_arguments(self):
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
            "mode": "local-characterization",
            "base_port": 20_000,
        }

    def test_fixed_workloads_and_cgroup_shapes_validate(self) -> None:
        for stage in PRESSURE.STAGES:
            value = RUNNER.workload_for(stage)
            PRESSURE.validate_workload(value, stage)
        idle = RUNNER.workload_for("idle-reclaim")["parameters"]
        self.assertEqual(300_000, idle["idle_millis"])
        self.assertEqual(16, idle["connections"])
        self.assertFalse(idle["malloc_trim"])
        self.assertFalse(idle["memory_reclaim"])
        oom = RUNNER.workload_for("oom-recovery")["parameters"]
        self.assertEqual("anonymous", oom["pressure_kind"])
        self.assertTrue(oom["checkpoint_after_recovery"])

        configs = RUNNER.cgroup_configs("2-3", "0")
        self.assertEqual(RUNNER.GIB, configs["admission"].memory_max_bytes)
        self.assertEqual(RUNNER.GIB, configs["idle-reclaim"].memory_max_bytes)
        self.assertEqual(256 * RUNNER.MIB, configs["oom-pressure"].memory_max_bytes)
        self.assertEqual(RUNNER.GIB, configs["oom-recovery"].memory_max_bytes)
        self.assertEqual({64}, {value.pids_max for value in configs.values()})

    def test_production_result_requires_system_but_not_candidate_pass(self) -> None:
        RUNNER.validate_production_result(
            "production-certification",
            {
                "summary": {
                    "system_certification_pass": True,
                    "candidate_certification_pass": False,
                }
            },
        )
        with self.assertRaisesRegex(RUNNER.RunnerError, "system allocator"):
            RUNNER.validate_production_result(
                "production-certification",
                {
                    "summary": {
                        "system_certification_pass": False,
                        "candidate_certification_pass": True,
                    }
                },
            )
        RUNNER.validate_production_result("local-characterization", {"summary": {}})

    def test_environment_derives_exclusive_native_no_swap(self) -> None:
        proc, sys_root, host = self.host_fixture()
        parent = CGROUP.DelegatedParent(
            mount_root=self.mount,
            membership_root="/",
            path=self.delegated,
            cpus_effective=(2, 3),
            mems_effective=(0,),
        )
        environment = RUNNER.capture_environment(
            parent,
            "2-3",
            proc_root=proc,
            sys_root=sys_root,
            host_root=host,
            machine="amd64",
        )
        self.assertEqual("x86_64", environment["architecture"])
        self.assertEqual("none", environment["virtualization"])
        self.assertTrue(environment["host_exclusive"])
        self.assertTrue(environment["cpuset_exclusive"])
        self.assertTrue(environment["swap_disabled"])
        self.assertTrue(PRESSURE.environment_preconditions(environment))

        self.write(self.delegated / "cpuset.cpus.partition", "member\n")
        nonexclusive = RUNNER.capture_environment(
            parent,
            "2-3",
            proc_root=proc,
            sys_root=sys_root,
            host_root=host,
            machine="x86_64",
        )
        self.assertFalse(nonexclusive["host_exclusive"])
        self.assertFalse(PRESSURE.environment_preconditions(nonexclusive))

        RUNNER.verify_parent(parent, [])
        foreign = self.delegated / "foreign"
        foreign.mkdir()
        with self.assertRaisesRegex(RUNNER.RunnerError, "child set"):
            RUNNER.verify_parent(parent, [])
        foreign.rmdir()

    def test_virtualization_and_swap_detection_fail_closed(self) -> None:
        proc, sys_root, host = self.host_fixture()
        self.write(proc / "sys/kernel/osrelease", "6.6.0-microsoft-standard-WSL2\n")
        self.assertEqual(
            "wsl2",
            RUNNER.virtualization(proc_root=proc, sys_root=sys_root, host_root=host),
        )
        self.write(proc / "sys/kernel/osrelease", "6.12.1\n")
        self.write(host / ".dockerenv", "\n")
        self.assertEqual(
            "container",
            RUNNER.virtualization(proc_root=proc, sys_root=sys_root, host_root=host),
        )
        (host / ".dockerenv").unlink()
        self.write(proc / "cpuinfo", "flags : hypervisor avx\n")
        self.assertEqual(
            "hypervisor",
            RUNNER.virtualization(proc_root=proc, sys_root=sys_root, host_root=host),
        )
        self.write(
            proc / "swaps",
            "Filename Type Size Used Priority\n/dev/zram0 partition 1 0 1\n",
        )
        self.assertFalse(RUNNER.swap_disabled(proc))

    def test_runner_executes_six_stages_eight_leaves_and_cleans_success(self) -> None:
        fake_parent = FakeParent(self.mount, self.delegated)
        candidates = self.candidate_pair()
        writes = []
        ports = []

        def stage(**kwargs):
            kwargs["root"].mkdir()
            ports.append(kwargs["port"])
            return {"arm": kwargs["arm"], "stage": kwargs["workload"]["stage"]}

        def write(path, value):
            path.write_text("{}\n", encoding="utf-8")
            writes.append((path, value))

        def finalize(**kwargs):
            os.rename(kwargs["staging"], kwargs["output"])
            return {"schema": PRESSURE.SCHEMA, "summary": {}}

        with (
            mock.patch.object(RUNNER, "filesystem_type", return_value="ext4"),
            mock.patch.object(RUNNER.allocator_correctness, "clean_tree"),
            mock.patch.object(
                RUNNER.allocator_correctness,
                "candidates",
                return_value=candidates,
            ) as inspect,
            mock.patch.object(
                RUNNER.allocator_cgroup.DelegatedParent,
                "open",
                return_value=fake_parent,
            ),
            mock.patch.object(
                RUNNER, "capture_environment", return_value={"mode": "local"}
            ) as environment,
            mock.patch.object(RUNNER, "verify_parent") as verify_parent,
            mock.patch.object(RUNNER.workload, "run_admission", side_effect=stage),
            mock.patch.object(RUNNER.workload, "run_idle_reclaim", side_effect=stage),
            mock.patch.object(RUNNER.workload, "run_oom_recovery", side_effect=stage),
            mock.patch.object(RUNNER, "write_stage", side_effect=write),
            mock.patch.object(
                RUNNER.allocator_pressure, "finalize", side_effect=finalize
            ),
            mock.patch.object(
                RUNNER.allocator_pressure,
                "verify",
                return_value={
                    "schema": PRESSURE.SCHEMA,
                    "mode": "local-characterization",
                    "source_tree": self.tree,
                },
            ),
            mock.patch.object(RUNNER.secrets, "token_hex", return_value="1" * 16),
        ):
            result = RUNNER.run(**self.run_arguments())

        self.assertEqual(PRESSURE.SCHEMA, result["schema"])
        self.assertEqual(list(range(20_000, 20_006)), ports)
        self.assertEqual(6, len(writes))
        self.assertEqual(13, inspect.call_count)
        self.assertEqual(13, environment.call_count)
        self.assertEqual(19, verify_parent.call_count)
        self.assertEqual(8, len(fake_parent.created))
        self.assertEqual(
            [
                ("system", "admission"),
                ("system", "idle"),
                ("system", "oom-pressure"),
                ("system", "oom-recovery"),
                ("mimalloc", "admission"),
                ("mimalloc", "idle"),
                ("mimalloc", "oom-pressure"),
                ("mimalloc", "oom-recovery"),
            ],
            [(arm, name) for _, arm, name, _, _ in fake_parent.created],
        )
        self.assertTrue(all(item[-1].removed for item in fake_parent.created))
        self.assertTrue((self.temporary / "evidence").is_dir())
        self.assertEqual([], list(self.scratch_parent.iterdir()))

    def test_runner_preserves_failed_leaf_staging_and_scratch(self) -> None:
        fake_parent = FakeParent(self.mount, self.delegated)
        candidates = self.candidate_pair()

        def fail(**kwargs):
            kwargs["root"].mkdir()
            raise WORKLOAD.WorkloadError("injected stage failure")

        with (
            mock.patch.object(RUNNER, "filesystem_type", return_value="ext4"),
            mock.patch.object(RUNNER.allocator_correctness, "clean_tree"),
            mock.patch.object(
                RUNNER.allocator_correctness, "candidates", return_value=candidates
            ),
            mock.patch.object(
                RUNNER.allocator_cgroup.DelegatedParent,
                "open",
                return_value=fake_parent,
            ),
            mock.patch.object(
                RUNNER, "capture_environment", return_value={"mode": "local"}
            ),
            mock.patch.object(RUNNER, "verify_parent"),
            mock.patch.object(RUNNER.workload, "run_admission", side_effect=fail),
            mock.patch.object(RUNNER.secrets, "token_hex", return_value="2" * 16),
        ):
            messages = io.StringIO()
            with redirect_stderr(messages):
                with self.assertRaisesRegex(WORKLOAD.WorkloadError, "injected"):
                    RUNNER.run(**self.run_arguments())

        self.assertEqual(1, len(fake_parent.created))
        self.assertFalse(fake_parent.created[0][-1].removed)
        self.assertTrue(fake_parent.created[0][-1].path.is_dir())
        self.assertEqual(
            1,
            len(list(self.temporary.glob(".allocator-pressure-staging.*"))),
        )
        retained = list(self.scratch_parent.glob(".allocator-pressure-scratch.*"))
        self.assertEqual(1, len(retained))
        self.assertTrue((retained[0] / "system/admission").is_dir())
        self.assertFalse((self.temporary / "evidence").exists())
        self.assertIn("leaves preserved", messages.getvalue())

    def test_partial_initialization_preserves_created_staging(self) -> None:
        fake_parent = FakeParent(self.mount, self.delegated)
        candidates = self.candidate_pair()
        original_mkdtemp = tempfile.mkdtemp
        calls = 0

        def create_then_fail(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                return original_mkdtemp(*args, **kwargs)
            raise OSError("injected scratch creation failure")

        with (
            mock.patch.object(RUNNER, "filesystem_type", return_value="ext4"),
            mock.patch.object(RUNNER.allocator_correctness, "clean_tree"),
            mock.patch.object(
                RUNNER.allocator_correctness, "candidates", return_value=candidates
            ),
            mock.patch.object(
                RUNNER.allocator_cgroup.DelegatedParent,
                "open",
                return_value=fake_parent,
            ),
            mock.patch.object(
                RUNNER, "capture_environment", return_value={"mode": "local"}
            ),
            mock.patch.object(RUNNER, "verify_parent"),
            mock.patch.object(RUNNER.tempfile, "mkdtemp", side_effect=create_then_fail),
        ):
            messages = io.StringIO()
            with redirect_stderr(messages):
                with self.assertRaisesRegex(OSError, "scratch creation"):
                    RUNNER.run(**self.run_arguments())

        retained = list(self.temporary.glob(".allocator-pressure-staging.*"))
        self.assertEqual(1, len(retained))
        self.assertEqual([], list(self.scratch_parent.iterdir()))
        self.assertIn(str(retained[0]), messages.getvalue())

    def test_persistent_paths_cannot_enter_cgroup_filesystem(self) -> None:
        arguments = self.run_arguments()
        arguments["scratch_parent"] = str(self.delegated)
        with self.assertRaisesRegex(RUNNER.RunnerError, "inside cgroupfs"):
            RUNNER.run(**arguments)

    def test_shell_entry_is_executable_and_rejects_wrong_arity(self) -> None:
        entry = ROOT / "scripts" / "run-musl-allocator-pressure.sh"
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
        self.assertIn("usage: run-musl-allocator-pressure.sh", result.stderr)


if __name__ == "__main__":
    unittest.main()
