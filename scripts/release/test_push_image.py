"""Check release push recovery without registry writes or hidden failures."""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("push-image.sh")
IMAGE = "ghcr.io/doiito/cogniviumdb:build-" + "a" * 40 + "-amd64"


class PushTest(unittest.TestCase):
    def run_case(self, mode, attempts, code):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            docker = root / "docker"
            docker.write_text("""#!/usr/bin/env python3
import json, os
from pathlib import Path
import sys
p=Path(os.environ['PUSH_TEST_STATE'])
calls=json.loads(p.read_text()) if p.exists() else []
calls.append(sys.argv[1:]);p.write_text(json.dumps(calls))
mode=os.environ['PUSH_TEST_MODE']
if mode=='recover' and len(calls)==3:
    print('image pushed');sys.exit(0)
print('unknown blob' if mode!='denied' else 'unauthorized',file=sys.stderr)
sys.exit(42)
""")
            docker.chmod(0o700)
            (root / "sleep").write_text("#!/bin/sh\nexit 0\n")
            (root / "sleep").chmod(0o700)
            env = dict(os.environ, PATH=tmp + os.pathsep + os.environ["PATH"], TMPDIR=tmp,
                       PUSH_TEST_MODE=mode, PUSH_TEST_STATE=str(root / "calls.json"))
            result = subprocess.run(["bash", str(SCRIPT), IMAGE], env=env,
                                    capture_output=True, text=True, timeout=10)
            self.assertEqual(result.returncode, code, result.stderr)
            calls = json.loads((root / "calls.json").read_bytes())
            self.assertEqual(calls, [["push", IMAGE]] * attempts)
            self.assertEqual(list(root.glob("tmp.*")), [])
            if code == 0:
                self.assertIn("image pushed", result.stdout)

    def test_transient_unknown_blob_recovers(self):
        self.run_case("recover", 3, 0)

    def test_persistent_unknown_blob_still_fails(self):
        self.run_case("persistent", 3, 42)

    def test_other_failures_are_not_retried(self):
        self.run_case("denied", 1, 42)


if __name__ == "__main__":
    unittest.main()
