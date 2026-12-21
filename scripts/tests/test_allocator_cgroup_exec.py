#!/usr/bin/env python3
from __future__ import annotations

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


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


CGROUP = load("allocator_cgroup", LIB / "allocator_cgroup.py")
LAUNCH = load("allocator_cgroup_exec_test", LIB / "allocator_cgroup_exec.py")


class AllocatorCgroupExecTest(unittest.TestCase):
    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools"
        parent.mkdir(parents=True, exist_ok=True)
        self.temporary = Path(
            tempfile.mkdtemp(prefix="allocator-cgroup-exec.", dir=parent)
        ).resolve()
        self.mount = self.temporary / "cgroup"
        self.parent = self.mount / "delegated"
        self.leaf = self.parent / "cognivium-0123456789abcdef-system-admission"
        self.leaf.mkdir(parents=True)
        self.mountinfo = self.temporary / "mountinfo"
        self.write(
            self.mountinfo,
            f"36 29 0:32 / {self.mount} rw,nosuid - cgroup2 cgroup rw\n",
        )
        controls = {
            "cgroup.type": "domain\n",
            "cgroup.procs": "",
            "cgroup.threads": "",
            "cgroup.events": "populated 0\nfrozen 0\n",
            "memory.oom.group": "1\n",
            "memory.swap.max": "0\n",
            "memory.max": f"{256 * 1024 * 1024}\n",
            "memory.high": f"{192 * 1024 * 1024}\n",
            "pids.max": "64\n",
            "cpuset.cpus.effective": "0-1\n",
            "cpuset.mems.effective": "0\n",
        }
        for name, value in controls.items():
            self.write(self.leaf / name, value)
        self.binary = self.temporary / "cogniviumd"
        self.write(self.binary, "#!/bin/sh\nexit 0\n")
        self.binary.chmod(0o500)
        self.proc = self.temporary / "proc"
        process = self.proc / str(os.getpid())
        process.mkdir(parents=True)
        self.write(process / "cgroup", f"0::{self.membership()}\n")

    def tearDown(self) -> None:
        if self.temporary.exists():
            for path in [self.temporary, *self.temporary.rglob("*")]:
                if path.exists() and not path.is_symlink():
                    try:
                        os.chmod(path, 0o700 if path.is_dir() else 0o600)
                    except OSError:
                        pass
            shutil.rmtree(self.temporary)

    @staticmethod
    def write(path: Path, value: str) -> None:
        path.write_text(value, encoding="ascii")

    def membership(self) -> str:
        return "/" + self.leaf.relative_to(self.mount).as_posix()

    def test_launch_enters_leaf_before_exact_execve(self) -> None:
        environment = dict(os.environ)
        with mock.patch.object(
            LAUNCH.os, "execve", side_effect=OSError("blocked")
        ) as execve:
            with self.assertRaisesRegex(CGROUP.CgroupError, "cannot exec"):
                LAUNCH.launch(
                    str(self.mount),
                    str(self.leaf),
                    str(self.binary),
                    ["serve", "--data-dir", "/data"],
                    mountinfo_path=self.mountinfo,
                    proc_root=self.proc,
                )
        self.assertEqual(
            str(os.getpid()), (self.leaf / "cgroup.procs").read_text().strip()
        )
        execve.assert_called_once_with(
            str(self.binary),
            [str(self.binary), "serve", "--data-dir", "/data"],
            environment,
        )

    def test_validation_rejects_populated_unsafe_and_unbounded_leaf(self) -> None:
        self.write(self.leaf / "cgroup.procs", "7\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "contains processes"):
            LAUNCH.validate_leaf(
                str(self.mount), str(self.leaf), mountinfo_path=self.mountinfo
            )
        self.write(self.leaf / "cgroup.procs", "")

        for name, value, message in (
            ("memory.oom.group", "0\n", "OOM group"),
            ("memory.swap.max", "1\n", "swap"),
            ("memory.high", f"{512 * 1024 * 1024}\n", "memory limits"),
            ("pids.max", "max\n", "pids limit"),
            ("cpuset.cpus.effective", "\n", "cpuset"),
        ):
            original = (self.leaf / name).read_text()
            self.write(self.leaf / name, value)
            with (
                self.subTest(name=name),
                self.assertRaisesRegex(CGROUP.CgroupError, message),
            ):
                LAUNCH.validate_leaf(
                    str(self.mount), str(self.leaf), mountinfo_path=self.mountinfo
                )
            self.write(self.leaf / name, original)

    def test_populated_leaf_requires_explicit_authority(self) -> None:
        self.write(self.leaf / "cgroup.procs", "7\n")
        self.write(self.leaf / "cgroup.threads", "7\n")
        self.write(self.leaf / "cgroup.events", "populated 1\nfrozen 0\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "contains processes"):
            LAUNCH.validate_leaf(
                str(self.mount), str(self.leaf), mountinfo_path=self.mountinfo
            )
        root, leaf, membership = LAUNCH.validate_leaf(
            str(self.mount),
            str(self.leaf),
            allow_populated=True,
            mountinfo_path=self.mountinfo,
        )
        self.assertEqual(self.mount, root)
        self.assertEqual(self.leaf, leaf)
        self.assertEqual(self.membership(), membership)

        with mock.patch.object(LAUNCH.os, "execve", side_effect=OSError("blocked")):
            with self.assertRaisesRegex(CGROUP.CgroupError, "cannot exec"):
                LAUNCH.launch(
                    str(self.mount),
                    str(self.leaf),
                    str(self.binary),
                    ["--base-url", "http://127.0.0.1:1"],
                    allow_populated=True,
                    mountinfo_path=self.mountinfo,
                    proc_root=self.proc,
                )

    def test_paths_mount_and_binary_are_exact(self) -> None:
        child = self.leaf / "foreign-child"
        child.mkdir()
        with self.assertRaisesRegex(CGROUP.CgroupError, "child cgroups"):
            LAUNCH.validate_leaf(
                str(self.mount), str(self.leaf), mountinfo_path=self.mountinfo
            )
        child.rmdir()

        outside = self.temporary / "cognivium-0123456789abcdef-system-admission"
        outside.mkdir()
        with self.assertRaisesRegex(CGROUP.CgroupError, "outside"):
            LAUNCH.validate_leaf(
                str(self.mount), str(outside), mountinfo_path=self.mountinfo
            )

        wrong_name = self.parent / "unowned"
        wrong_name.mkdir()
        with self.assertRaisesRegex(CGROUP.CgroupError, "name"):
            LAUNCH.validate_leaf(
                str(self.mount), str(wrong_name), mountinfo_path=self.mountinfo
            )

        self.write(
            self.mountinfo,
            f"36 29 0:32 / {self.mount} ro,nosuid - cgroup2 cgroup ro\n",
        )
        with self.assertRaisesRegex(CGROUP.CgroupError, "not writable"):
            LAUNCH.validate_leaf(
                str(self.mount), str(self.leaf), mountinfo_path=self.mountinfo
            )

        link = self.temporary / "binary-link"
        link.symlink_to(self.binary)
        with self.assertRaisesRegex(CGROUP.CgroupError, "already be canonical"):
            LAUNCH.executable(str(link))
        self.binary.chmod(0o600)
        with self.assertRaisesRegex(CGROUP.CgroupError, "executable"):
            LAUNCH.executable(str(self.binary))

    def test_membership_and_exec_failure_are_not_treated_as_success(self) -> None:
        self.write(self.proc / str(os.getpid()) / "cgroup", "0::/wrong\n")
        with self.assertRaisesRegex(CGROUP.CgroupError, "did not enter"):
            LAUNCH.launch(
                str(self.mount),
                str(self.leaf),
                str(self.binary),
                [],
                mountinfo_path=self.mountinfo,
                proc_root=self.proc,
            )

        self.write(self.proc / str(os.getpid()) / "cgroup", f"0::{self.membership()}\n")
        self.write(self.leaf / "cgroup.procs", "")
        with mock.patch.object(LAUNCH.os, "execve", return_value=None):
            with self.assertRaisesRegex(CGROUP.CgroupError, "unexpectedly returned"):
                LAUNCH.launch(
                    str(self.mount),
                    str(self.leaf),
                    str(self.binary),
                    [],
                    mountinfo_path=self.mountinfo,
                    proc_root=self.proc,
                )

    def test_cli_preserves_arguments_after_separator(self) -> None:
        parsed = LAUNCH.cli().parse_args(
            [
                "--mount-root",
                str(self.mount),
                "--leaf",
                str(self.leaf),
                "--binary",
                str(self.binary),
                "--",
                "serve",
                "--data-dir",
                "/data",
            ]
        )
        self.assertEqual(["--", "serve", "--data-dir", "/data"], parsed.arguments)

    def test_mount_filesystem_root_participates_in_membership(self) -> None:
        self.write(
            self.mountinfo,
            f"36 29 0:32 /namespace {self.mount} rw,nosuid - cgroup2 cgroup rw\n",
        )
        expected = "/namespace/" + self.leaf.relative_to(self.mount).as_posix()
        self.write(self.proc / str(os.getpid()) / "cgroup", f"0::{expected}\n")
        with mock.patch.object(LAUNCH.os, "execve", side_effect=OSError("blocked")):
            with self.assertRaisesRegex(CGROUP.CgroupError, "cannot exec"):
                LAUNCH.launch(
                    str(self.mount),
                    str(self.leaf),
                    str(self.binary),
                    [],
                    mountinfo_path=self.mountinfo,
                    proc_root=self.proc,
                )


if __name__ == "__main__":
    unittest.main()
