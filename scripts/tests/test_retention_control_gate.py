"""Fail-closed integration scheduling and actual harness result contracts."""

import io
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "scripts/lib"))
import cargo_artifact


class RetentionControlSurfaceTests(unittest.TestCase):
    def test_lib_test_is_selected_without_binary_or_normal_lib_fallback(self):
        stream = io.StringIO(
            '{"reason":"compiler-artifact","package_id":"local#root@1",'
            '"manifest_path":"/project/Cargo.toml","target":{"name":"root","kind":["lib"]},'
            '"profile":{"test":true},"filenames":["/build/root-123"],'
            '"executable":"/build/root-123"}\n'
            '{"reason":"build-finished","success":true}\n'
        )
        self.assertEqual(cargo_artifact.select(stream, "root", "lib-test"), "/build/root-123")

    def test_regular_local_and_dual_native_entries_schedule_retention_once(self):
        invocation = "./scripts/test-retention-control-clients.sh"
        self.assertEqual((ROOT / "scripts/verify.sh").read_text().count(invocation), 1)
        self.assertEqual((ROOT / ".github/workflows/ci.yml").read_text().count(invocation), 1)
        self.assertTrue((ROOT / invocation).is_file())


if __name__ == "__main__":
    unittest.main()
