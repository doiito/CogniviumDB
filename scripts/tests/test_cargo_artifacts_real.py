"""Offline native Cargo smoke: no registry dependencies and isolated outputs."""

import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
import sys

ROOT = Path(__file__).resolve().parents[2]
HELPER = ROOT / "scripts/lib/cargo-artifacts.sh"
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "scripts/lib"))
import cargo_artifact


class RealCargoArtifacts(unittest.TestCase):
    def test_native_cargo_default_shared_spaces_tests_and_ffi(self):
        with tempfile.TemporaryDirectory(prefix="cargo-artifact-real-") as temporary:
            project = Path(temporary) / "project with spaces"
            (project / "src").mkdir(parents=True)
            (project / "tests").mkdir()
            manifest = project / "Cargo.toml"
            manifest.write_text('''[package]
name = "witness-fixture"
version = "0.1.0"
edition = "2021"
[workspace]
[[bin]]
name = "witness"
path = "src/main.rs"
[lib]
name = "witness_lib"
crate-type = ["cdylib", "staticlib"]
[profile.production]
inherits = "release"
''', encoding="utf-8")
            (project / "src/main.rs").write_text('fn main() { println!("artifact witness"); }\n', encoding="utf-8")
            (project / "src/lib.rs").write_text('pub fn witness() -> u32 { 7 }\n#[test] fn library_contract() { assert_eq!(witness(), 7); }\n', encoding="utf-8")
            (project / "tests/probe.rs").write_text('#[test] fn witness() { assert_eq!(7, 7); }\n', encoding="utf-8")
            env = os.environ.copy()
            env.pop("CARGO_TARGET_DIR", None)
            subprocess.run(["cargo", "generate-lockfile", "--offline", "--manifest-path", str(manifest)],
                           cwd=ROOT, env=env, check=True, capture_output=True)

            def build(name, kind):
                result = subprocess.run(["bash", "-c", 'source "$1"; cognivium_cargo_artifact production witness-fixture "$2" "$3" --manifest-path "$4"',
                                         "real-artifact-test", str(HELPER), name, kind, str(manifest)],
                                        cwd=ROOT, env=env, text=True, capture_output=True, check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("Finished", result.stderr)
                return Path(result.stdout.strip())

            default = build("witness", "binary")
            self.assertEqual(default, project / "target/production/witness")
            run = subprocess.run([str(default)], check=True, capture_output=True, text=True)
            self.assertEqual(run.stdout.strip(), "artifact witness")
            shared = Path(temporary) / "external target with spaces"
            env["CARGO_TARGET_DIR"] = str(shared)
            external = build("witness", "binary")
            self.assertEqual(external, shared / "production/witness")
            self.assertNotEqual(default, external)
            harness = build("witness", "bin-test")
            self.assertNotEqual(harness, external)
            self.assertEqual(harness.parent, shared / "production/deps")
            evidence = subprocess.run(["cargo", "test", "--no-run", "--locked", "--offline",
                                       "--manifest-path", str(manifest), "--bin", "witness", "--profile", "production",
                                       "--message-format=json-render-diagnostics"], cwd=ROOT, env=env,
                                      text=True, capture_output=True, check=True)
            selected = cargo_artifact.select(io.StringIO(evidence.stdout), "witness", "bin-test", detailed=True)
            self.assertEqual(Path(selected["executable"]), harness)
            self.assertEqual(selected["opt_level"], "3")
            self.assertFalse(selected["debug_assertions"])
            self.assertTrue(selected["test"])
            integration = build("probe", "integration-test")
            self.assertEqual(integration.parent, shared / "production/deps")
            run = subprocess.run([str(integration), "--exact", "witness"], check=True, capture_output=True, text=True)
            self.assertIn("1 passed", run.stdout)
            ffi = build("witness_lib", "ffi-libraries")
            self.assertEqual(ffi, shared / "production")
            self.assertTrue((ffi / "libwitness_lib.so").is_file())
            self.assertTrue((ffi / "libwitness_lib.a").is_file())
            # A cdylib/staticlib crate's test artifact is also selectable as a
            # library harness; Cargo reports those crate types rather than lib.
            library = build("witness_lib", "lib-test")
            self.assertEqual(library.parent, shared / "production/deps")
            run = subprocess.run([str(library), "--exact", "library_contract"], check=True, capture_output=True, text=True)
            self.assertIn("1 passed", run.stdout)


if __name__ == "__main__":
    unittest.main()
