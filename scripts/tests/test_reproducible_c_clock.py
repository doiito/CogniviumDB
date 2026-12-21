#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import shutil
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
MODULE_PATH = ROOT / "scripts/lib/reproducible_c_clock.py"
SPEC = importlib.util.spec_from_file_location("reproducible_c_clock", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
CLOCK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CLOCK)


class ReproducibleCClockTest(unittest.TestCase):
    def setUp(self) -> None:
        parent = ROOT / "target/gate-tools/reproducible-c-clock"
        parent.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="case.", dir=parent)).resolve()
        self.artifact = self.root / "artifact"

    def tearDown(self) -> None:
        if self.root.exists():
            for path in self.root.rglob("*"):
                if not path.is_symlink():
                    path.chmod(0o700 if path.is_dir() else 0o600)
            self.root.chmod(0o700)
            shutil.rmtree(self.root)

    def write_artifact(self, payload: bytes) -> None:
        self.artifact.write_bytes(payload)
        self.artifact.chmod(0o500)

    def test_exact_canonical_date_passes(self) -> None:
        self.write_artifact(b"ELF fixture\0Jan  1 1970\0payload")
        self.assertEqual(
            "Jan  1 1970", CLOCK.verify_reproducible_c_clock(str(self.artifact))
        )

    def test_missing_noncanonical_and_duplicate_dates_fail(self) -> None:
        for payload in (
            b"ELF fixture without a date",
            b"ELF fixture\0Nov  2 2026\0",
            b"Jan  1 1970\0Jan  1 1970",
            b"Jan  1 1970\0Feb  2 2020",
        ):
            with self.subTest(payload=payload):
                self.write_artifact(payload)
                with self.assertRaises(CLOCK.ClockError):
                    CLOCK.verify_reproducible_c_clock(str(self.artifact))
                self.artifact.chmod(0o700)

    def test_link_directory_and_non_executable_fail(self) -> None:
        self.write_artifact(b"Jan  1 1970")
        link = self.root / "link"
        link.symlink_to(self.artifact)
        directory = self.root / "directory"
        directory.mkdir()
        for path in (link, directory):
            with self.subTest(path=path), self.assertRaises(CLOCK.ClockError):
                CLOCK.verify_reproducible_c_clock(str(path))
        self.artifact.chmod(0o400)
        with self.assertRaises(CLOCK.ClockError):
            CLOCK.verify_reproducible_c_clock(str(self.artifact))

    def test_oversized_sparse_artifact_fails_before_mapping(self) -> None:
        with self.artifact.open("wb") as stream:
            stream.truncate(CLOCK.MAX_ARTIFACT_BYTES + 1)
        self.artifact.chmod(0o500)
        with self.assertRaises(CLOCK.ClockError):
            CLOCK.verify_reproducible_c_clock(str(self.artifact))


if __name__ == "__main__":
    unittest.main()
