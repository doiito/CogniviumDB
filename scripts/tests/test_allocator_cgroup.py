#!/usr/bin/env python3
from __future__ import annotations

import dataclasses
import importlib.util
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
LIB = ROOT / "scripts" / "lib"
sys.path.insert(0, str(LIB))
SPEC = importlib.util.spec_from_file_location(
    "allocator_cgroup_test", LIB / "allocator_cgroup.py"
)
assert SPEC is not None and SPEC.loader is not None
CGROUP = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = CGROUP
SPEC.loader.exec_module(CGROUP)


class AllocatorCgroupTest(unittest.TestCase):
    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools"
        parent.mkdir(parents=True, exist_ok=True)
        self.temporary = Path(
            tempfile.mkdtemp(prefix="allocator-cgroup.", dir=parent)
        ).resolve()
        self.mount = self.temporary / "cgroup"
        self.parent = self.mount / "delegated"
        self.mount.mkdir(mode=0o700)
        self.parent.mkdir(mode=0o700)
        self.mountinfo = self.temporary / "mountinfo"
        self.write_mountinfo()
        self.populate_parent()
        self.config = CGROUP.CgroupConfig(
            cpus="0-1",
            mems="0",
            memory_max_bytes=256 * 1024 * 1024,
            memory_high_bytes=192 * 1024 * 1024,
            pids_max=64,
        )

    def tearDown(self) -> None:
        if self.temporary.exists():
            for path in [self.temporary, *self.temporary.rglob("*")]:
                if path.exists() and not path.is_symlink():
                    try:
                        os.chmod(path, 0o700 if path.is_dir() else 0o600)
                    except OSError:
                        pass
            shutil.rmtree(self.temporary)

    def write(self, path: Path, value: str) -> None:
        path.write_text(value, encoding="ascii")

    def write_mountinfo(
        self, *, filesystem: str = "cgroup2", options: str = "rw"
    ) -> None:
        self.write(
            self.mountinfo,
            f"36 29 0:32 / {self.mount} {options},nosuid,nodev - {filesystem} cgroup {options}\n",
        )

    def populate_parent(self) -> None:
        self.write(self.parent / "cgroup.type", "domain\n")
        self.write(self.parent / "cgroup.controllers", "cpuset cpu io memory pids\n")
        self.write(self.parent / "cgroup.subtree_control", "cpuset memory pids\n")
        self.write(self.parent / "cgroup.procs", "")
        self.write(self.parent / "cgroup.threads", "")
        self.write(self.parent / "cpuset.cpus.effective", "0-3\n")
        self.write(self.parent / "cpuset.mems.effective", "0\n")

    def populate_leaf(
        self,
        path: Path,
        *,
        cpus: str = "0-1",
        initial_event: int = 0,
    ) -> None:
        path.mkdir(mode=0o700)
        values = {
            "cgroup.procs": "",
            "cgroup.threads": "",
            "cgroup.events": "populated 0\nfrozen 0\n",
            "cpuset.cpus": "",
            "cpuset.mems": "",
            "cpuset.cpus.effective": f"{cpus}\n",
            "cpuset.mems.effective": "0\n",
            "memory.swap.max": "max\n",
            "memory.max": "max\n",
            "memory.high": "max\n",
            "memory.oom.group": "0\n",
            "memory.current": "0\n",
            "memory.peak": "0\n",
            "memory.stat": "anon 0\nfile 0\nkernel 0\nslab 0\n",
            "memory.events.local": (
                f"low {initial_event}\nhigh 0\nmax 0\noom 0\noom_kill 0\noom_group_kill 0\n"
            ),
            "memory.pressure": (
                "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
                "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            ),
            "pids.max": "max\n",
            "pids.current": "0\n",
            "pids.events": "max 0\n",
        }
        for name, value in values.items():
            self.write(path / name, value)

    def delegated(self):
        return CGROUP.DelegatedParent.open(
            str(self.mount), str(self.parent), mountinfo_path=self.mountinfo
        )

    def create_leaf(self, **keywords):
        delegated = self.delegated()
        with mock.patch.object(
            CGROUP,
            "_create_leaf_directory",
            side_effect=lambda path: self.populate_leaf(path, **keywords),
        ):
            return delegated.create_leaf(
                "0123456789abcdef", "system", "admission", self.config
            )

    def test_parent_leaf_configuration_snapshot_and_cleanup(self) -> None:
        leaf = self.create_leaf()
        self.assertEqual("0-1", (leaf.path / "cpuset.cpus").read_text().strip())
        self.assertEqual("0", (leaf.path / "memory.swap.max").read_text().strip())
        self.assertEqual(
            str(self.config.memory_max_bytes),
            (leaf.path / "memory.max").read_text().strip(),
        )
        snapshot = leaf.snapshot()
        self.assertEqual(0, snapshot.memory_current_bytes)
        self.assertEqual(self.config.memory_high_bytes, snapshot.memory_high_bytes)
        self.assertEqual(0, snapshot.memory_events["oom_kill"])
        self.assertEqual("/delegated/" + leaf.name, leaf.membership_path())

        with mock.patch.object(
            CGROUP,
            "_remove_leaf_directory",
            side_effect=lambda path: shutil.rmtree(path),
        ):
            leaf.remove_empty()
        self.assertFalse(leaf.path.exists())

    def test_parent_rejects_wrong_mount_controller_process_child_and_mode(self) -> None:
        with self.assertRaisesRegex(CGROUP.CgroupError, "mount root"):
            CGROUP.DelegatedParent.open(
                str(self.mount), str(self.mount), mountinfo_path=self.mountinfo
            )

        self.write_mountinfo(filesystem="tmpfs")
        with self.assertRaisesRegex(CGROUP.CgroupError, "cgroup2"):
            self.delegated()
        self.write_mountinfo()

        self.write(self.parent / "cgroup.subtree_control", "cpuset memory\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "enabled"):
            self.delegated()
        self.write(self.parent / "cgroup.subtree_control", "cpuset memory pids\n")

        self.write(self.parent / "cgroup.procs", "12\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "contains processes"):
            self.delegated()
        self.write(self.parent / "cgroup.procs", "")

        child = self.parent / "unexpected"
        child.mkdir()
        with self.assertRaisesRegex(CGROUP.CgroupError, "child cgroups"):
            self.delegated()
        child.rmdir()

        self.parent.chmod(0o500)
        with self.assertRaisesRegex(CGROUP.CgroupError, "write mode"):
            self.delegated()
        self.parent.chmod(0o700)

    def test_leaf_rejects_bad_identity_cpuset_readback_and_dirty_initial_state(
        self,
    ) -> None:
        delegated = self.delegated()
        with self.assertRaisesRegex(CGROUP.CgroupError, "nonce"):
            delegated.create_leaf("bad", "system", "admission", self.config)
        with self.assertRaisesRegex(CGROUP.CgroupError, "component"):
            delegated.create_leaf(
                "0123456789abcdef", "System", "admission", self.config
            )

        outside = dataclasses.replace(self.config, cpus="4")
        with self.assertRaisesRegex(CGROUP.CgroupError, "exceeds delegated"):
            delegated.create_leaf("0123456789abcdef", "system", "admission", outside)

        with mock.patch.object(
            CGROUP,
            "_create_leaf_directory",
            side_effect=lambda path: self.populate_leaf(path, cpus="0"),
        ):
            with self.assertRaisesRegex(CGROUP.CgroupError, "effective CPU"):
                delegated.create_leaf(
                    "0123456789abcdef", "system", "admission", self.config
                )
        failed = self.parent / "cognivium-0123456789abcdef-system-admission"
        self.assertTrue(failed.is_dir(), "failed leaf must be preserved")
        shutil.rmtree(failed)

        with mock.patch.object(
            CGROUP,
            "_create_leaf_directory",
            side_effect=lambda path: self.populate_leaf(path, initial_event=1),
        ):
            with self.assertRaisesRegex(CGROUP.CgroupError, "memory events"):
                delegated.create_leaf(
                    "0123456789abcdef", "system", "admission", self.config
                )

    def test_snapshot_delta_preserves_unknown_counters_and_rejects_regression(
        self,
    ) -> None:
        leaf = self.create_leaf()
        before = leaf.snapshot()
        self.write(leaf.path / "memory.current", "100\n")
        self.write(leaf.path / "memory.peak", "200\n")
        self.write(
            leaf.path / "memory.events.local",
            "low 0\nhigh 2\nmax 1\noom 0\noom_kill 0\noom_group_kill 0\nfuture 7\n",
        )
        self.write(leaf.path / "pids.events", "max 3\nfuture 4\n")
        self.write(
            leaf.path / "memory.pressure",
            "some avg10=1.00 avg60=0.50 avg300=0.25 total=10\n"
            "full avg10=0.50 avg60=0.25 avg300=0.10 total=4\n",
        )
        with self.assertRaisesRegex(CGROUP.CgroupError, "keys changed"):
            CGROUP.snapshot_delta(before, leaf.snapshot())

        self.write(
            leaf.path / "memory.events.local",
            "low 0\nhigh 0\nmax 0\noom 0\noom_kill 0\noom_group_kill 0\n",
        )
        self.write(leaf.path / "pids.events", "max 0\n")
        after = leaf.snapshot()
        delta = CGROUP.snapshot_delta(before, after)
        self.assertEqual(10, delta.memory_pressure_total["some"])
        self.assertEqual(4, delta.memory_pressure_total["full"])

        self.write(leaf.path / "memory.peak", "199\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "peak regressed"):
            CGROUP.snapshot_delta(after, leaf.snapshot())

    def test_snapshot_rejects_limit_drift_missing_stat_and_invalid_peak(self) -> None:
        leaf = self.create_leaf()
        self.write(leaf.path / "memory.max", "1\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "memory.max drifted"):
            leaf.snapshot()
        self.write(leaf.path / "memory.max", f"{self.config.memory_max_bytes}\n")
        self.write(leaf.path / "memory.stat", "anon 0\nfile 0\nkernel 0\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "required keys"):
            leaf.snapshot()
        self.write(leaf.path / "memory.stat", "anon 0\nfile 0\nkernel 0\nslab 0\n")
        self.write(leaf.path / "memory.current", "2\n")
        self.write(leaf.path / "memory.peak", "1\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "peak is below"):
            leaf.snapshot()

    def test_membership_attach_and_cleanup_fail_closed(self) -> None:
        leaf = self.create_leaf()
        proc_root = self.temporary / "proc"
        process = proc_root / "123"
        process.mkdir(parents=True)
        self.write(process / "cgroup", f"0::{leaf.membership_path()}\n")
        leaf.attach_pid(123, proc_root=proc_root)
        self.assertEqual(
            (123,), CGROUP.pid_list((leaf.path / "cgroup.procs").read_text())
        )
        with self.assertRaisesRegex(CGROUP.CgroupError, "populated"):
            leaf.remove_empty()

        self.write(leaf.path / "cgroup.procs", "")
        self.write(leaf.path / "cgroup.events", "populated 1\nfrozen 0\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "populated"):
            leaf.remove_empty()

        escaped = dataclasses.replace(leaf, path=self.mount / leaf.name)
        with self.assertRaisesRegex(CGROUP.CgroupError, "escaped"):
            escaped.remove_empty()

        self.write(process / "cgroup", "1:cpu:/legacy\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "unified"):
            leaf.verify_pid(123, proc_root=proc_root)

    def test_parsers_are_strict_and_forward_compatible(self) -> None:
        self.assertEqual((0, 1, 2, 4), CGROUP.cpu_list("0-2,4"))
        self.assertEqual("0-2,4", CGROUP.format_cpu_list((0, 1, 2, 4)))
        for invalid in (
            "",
            "0,0",
            "1,0",
            "0-1,1-2",
            "00",
            "0-0",
            "-1",
            "0, 1",
            "0-1048576",
        ):
            with self.subTest(invalid=invalid), self.assertRaises(CGROUP.CgroupError):
                CGROUP.cpu_list(invalid)

        values = CGROUP.key_values(
            "low 0\noom 1\nfuture 2\n", required=frozenset({"low", "oom"})
        )
        self.assertEqual(2, values["future"])
        for invalid in (
            "low -1\n",
            "low 1\nlow 2\n",
            "low max\n",
            "low 18446744073709551616\n",
        ):
            with self.subTest(invalid=invalid), self.assertRaises(CGROUP.CgroupError):
                CGROUP.key_values(invalid)

        report = CGROUP.pressure(
            "some avg10=1.00 avg60=2.00 avg300=3.00 total=4\n"
            "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
        )
        self.assertEqual(4, report["some"]["total"])
        with self.assertRaises(CGROUP.CgroupError):
            CGROUP.pressure(
                "some avg10=nan avg60=0.00 avg300=0.00 total=0\n"
                "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            )
        with self.assertRaisesRegex(CGROUP.CgroupError, "canonical"):
            CGROUP.pressure(
                "some avg10=1e0 avg60=0.00 avg300=0.00 total=0\n"
                "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            )

    def test_mountinfo_uses_longest_covering_mount_and_decodes_paths(self) -> None:
        nested = self.mount / "space dir"
        nested.mkdir()
        encoded = str(nested).replace(" ", r"\040")
        text = (
            f"1 0 0:1 / / rw - ext4 /dev/root rw\n"
            f"2 1 0:2 / {self.mount} rw - cgroup2 cgroup rw\n"
            f"3 2 0:3 / {encoded} rw - tmpfs tmpfs rw\n"
        )
        record = CGROUP.mount_for_path(text, nested / "child")
        self.assertEqual(nested, record.mount_point)
        self.assertEqual("tmpfs", record.filesystem)
        self.assertEqual(
            "/namespace/delegated/leaf",
            CGROUP.mounted_membership("/namespace", Path("delegated") / "leaf"),
        )
        with self.assertRaises(CGROUP.CgroupError):
            CGROUP.mounted_membership("/namespace/../escape", Path("leaf"))

    def test_file_bounds_symlinks_and_configuration_ranges_fail_closed(self) -> None:
        target = self.temporary / "text"
        self.write(target, "12345")
        with self.assertRaisesRegex(CGROUP.CgroupError, "exceeds bound"):
            CGROUP.read_text(target, maximum=4)
        link = self.temporary / "link"
        link.symlink_to(target)
        with self.assertRaisesRegex(CGROUP.CgroupError, "not a cgroup file"):
            CGROUP.read_text(link)

        invalid = [
            dataclasses.replace(self.config, memory_max_bytes=1),
            dataclasses.replace(
                self.config, memory_high_bytes=self.config.memory_max_bytes
            ),
            dataclasses.replace(self.config, pids_max=15),
            dataclasses.replace(self.config, pids_max=4097),
        ]
        for config in invalid:
            with self.subTest(config=config), self.assertRaises(CGROUP.CgroupError):
                config.validated()


if __name__ == "__main__":
    unittest.main()
