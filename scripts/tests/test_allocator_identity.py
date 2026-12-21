#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
os.makedirs(ROOT / "target" / "gate-tools", exist_ok=True)
MODULE_PATH = ROOT / "scripts" / "lib" / "allocator_identity.py"
SPEC = importlib.util.spec_from_file_location("allocator_identity_test", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
IDENTITY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(IDENTITY)
SYSTEM = (
    "cognivium-process-allocator-v1 family=system wrapper=none "
    "source=rust-std tls=system target-env=musl"
)


class AllocatorIdentityTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(
            prefix="allocator-identity.", dir=ROOT / "target" / "gate-tools"
        )
        self.root = Path(self.temporary.name).resolve()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def artifact(self, body: str) -> Path:
        path = self.root / "artifact"
        if path.exists():
            path.chmod(0o700)
        path.write_text("#!/usr/bin/env bash\nset -eu\n" + body, encoding="utf-8")
        path.chmod(0o500)
        return path

    def test_exact_identity_is_accepted(self) -> None:
        artifact = self.artifact(f"printf '%s\\n' '{SYSTEM}'\n")
        self.assertEqual(SYSTEM, IDENTITY.read_allocator_identity(str(artifact)))

    def test_nonzero_stderr_multiline_and_invalid_syntax_are_rejected(self) -> None:
        bodies = [
            "exit 7\n",
            f"printf '%s\\n' '{SYSTEM}' >&2\n",
            f"printf '%s\\n%s\\n' '{SYSTEM}' '{SYSTEM}'\n",
            "printf '%s\\n' 'cognivium-process-allocator-v1 family=unknown'\n",
        ]
        for body in bodies:
            with self.subTest(body=body):
                artifact = self.artifact(body)
                with self.assertRaises(IDENTITY.IdentityError):
                    IDENTITY.read_allocator_identity(str(artifact))

    def test_non_utf8_and_oversized_output_are_rejected(self) -> None:
        bodies = [
            "printf '\\377\\n'\n",
            "head -c 513 /dev/zero | tr '\\000' x\n",
        ]
        for body in bodies:
            with self.subTest(body=body):
                artifact = self.artifact(body)
                with self.assertRaises(IDENTITY.IdentityError):
                    IDENTITY.read_allocator_identity(str(artifact))

    def test_timeout_and_noncanonical_path_are_rejected(self) -> None:
        artifact = self.artifact("sleep 2\n")
        with self.assertRaisesRegex(IDENTITY.IdentityError, "timed out"):
            IDENTITY.read_allocator_identity(str(artifact), timeout_seconds=0.05)
        link = self.root / "linked"
        link.symlink_to(artifact)
        with self.assertRaises(IDENTITY.IdentityError):
            IDENTITY.read_allocator_identity(str(link))


if __name__ == "__main__":
    unittest.main()
