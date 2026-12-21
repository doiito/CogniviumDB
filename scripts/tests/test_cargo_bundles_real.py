"""Real offline Cargo feature unification must not reuse a stale child receipt."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[2]
HELPER = ROOT / "scripts/lib/cargo-artifacts.sh"


class RealCargoBundle(unittest.TestCase):
    def test_dev_feature_rebuild_binds_actual_child_and_rejects_old_or_mutated_images(self):
        self.exercise("production")

    def test_default_test_profile_preserves_normal_child_and_harness_distinction(self):
        self.exercise("test")

    def exercise(self, profile):
        with tempfile.TemporaryDirectory(prefix="cargo-bundle-real-") as temporary:
            project = Path(temporary) / "project with spaces"
            for name in ["src", "tests", "dependency/src"]:
                (project / name).mkdir(parents=True, exist_ok=True)
            manifest = project / "Cargo.toml"
            manifest.write_text('''[package]
name = "cargo-bundle-real"
version = "0.1.0"
edition = "2021"
[workspace]
resolver = "2"
[[bin]]
name = "bundle-child"
path = "src/main.rs"
[dependencies]
bundle-feature = { path = "dependency", default-features = false }
[dev-dependencies]
bundle-feature = { path = "dependency", default-features = false, features = ["test-mode"] }
[profile.production]
inherits = "release"
''')
            (project / "dependency/Cargo.toml").write_text('''[package]
name = "bundle-feature"
version = "0.1.0"
edition = "2021"
[features]
test-mode = []
''')
            (project / "dependency/src/lib.rs").write_text('''pub fn mode() -> &'static str {
    if cfg!(feature="test-mode") { "dev" } else { "normal" }
}
''')
            (project / "native.c").write_text('''#if __GNUC__ != 14 || __GNUC_MINOR__ != 2
#error wrong native compiler
#endif
unsigned native_witness(void) { return 14; }
''')
            (project / "build.rs").write_text('''use std::{env, path::PathBuf, process::Command};
fn run(tool: &str, arguments: &[&std::ffi::OsStr]) {
    assert!(Command::new(env::var(tool).unwrap()).args(arguments).status().unwrap().success());
}
fn main() {
    for tool in ["CC", "CXX"] {
        let output = Command::new(env::var(tool).unwrap()).arg("-dumpfullversion").output().unwrap();
        assert!(output.status.success());
        assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), "14.2.0");
    }
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let object = out.join("native.o"); let library = out.join("libbundle_native.a");
    run("CC", &["-c".as_ref(), "native.c".as_ref(), "-o".as_ref(), object.as_os_str()]);
    run("AR", &["crs".as_ref(), library.as_os_str(), object.as_os_str()]);
    run("RANLIB", &[library.as_os_str()]);
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-lib=static=bundle_native");
}
''')
            (project / "src/main.rs").write_text('''extern "C" { fn native_witness() -> u32; }
fn main() {
    assert_eq!(unsafe { native_witness() }, 14);
    println!("{}", bundle_feature::mode());
}
''')
            (project / "tests/probe.rs").write_text('''#[test]
fn launches_actual_child() {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_bundle-child")).output().unwrap();
    assert!(output.status.success());
    assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), "dev");
}
#[test]
fn changes_child_after_success() {
    std::fs::write(env!("CARGO_BIN_EXE_bundle-child"), b"changed after successful test").unwrap();
}
''')
            env = os.environ.copy()
            env["CARGO_TARGET_DIR"] = str(Path(temporary) / "external target with spaces")
            env["CARGO_BUILD_JOBS"] = "2"
            env["CARGO_INCREMENTAL"] = "0"
            subprocess.run(
                ["cargo", "generate-lockfile", "--offline", "--manifest-path", str(manifest)],
                cwd=ROOT, env=env, check=True, capture_output=True,
            )

            def invoke(function, *arguments):
                return subprocess.run(
                    ["bash", "-c", 'source "$1"; shift; "$@"', "real-bundle", str(HELPER), function, *map(str, arguments)],
                    cwd=ROOT, env=env, text=True, capture_output=True,
                )

            def build(target, kind, directory, *children):
                started = time.monotonic()
                result = invoke(
                    "cognivium_cargo_artifact_bundle", profile, "cargo-bundle-real",
                    target, kind, directory, *children, "--", "--manifest-path", manifest,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("VERSION=14.2.0", result.stderr)
                build_seconds.append(round(time.monotonic() - started, 3))
                return Path(result.stdout.strip())

            build_seconds = []
            old_receipt = build("bundle-child", "binary", project / "normal bundle")
            old = json.loads(old_receipt.read_text())["images"][0]
            result = invoke("cognivium_run_cargo_artifact_bundle", old_receipt)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(), "normal")

            current_receipt = build("probe", "integration-test", project / "integration bundle", "bundle-child")
            current = json.loads(current_receipt.read_text())
            child = next(x for x in current["images"] if x["role"] == "bin:bundle-child")
            self.assertEqual(child["details"]["opt_level"], "3" if profile == "production" else "0")
            self.assertFalse(child["details"]["test"])
            self.assertTrue(current["images"][0]["details"]["test"])
            self.assertEqual(child["details"]["executable"], old["details"]["executable"])
            self.assertNotEqual(child["sha256"], old["sha256"])
            result = invoke(
                "cognivium_run_cargo_artifact_bundle", current_receipt, "--exact", "launches_actual_child",
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("1 passed", result.stdout)

            prior_runs = set((old_receipt.parent / "runs").glob("*.json"))
            result = invoke("cognivium_run_cargo_artifact_bundle", old_receipt)
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout, "")
            new_runs = set((old_receipt.parent / "runs").glob("*.json")) - prior_runs
            self.assertEqual(len(new_runs), 1)
            record = json.loads(new_runs.pop().read_text())
            self.assertFalse(record["executed"])

            prior_runs = set((current_receipt.parent / "runs").glob("*.json"))
            result = invoke(
                "cognivium_run_cargo_artifact_bundle", current_receipt, "--exact", "changes_child_after_success",
            )
            self.assertNotEqual(result.returncode, 0)
            new_runs = set((current_receipt.parent / "runs").glob("*.json")) - prior_runs
            self.assertEqual(len(new_runs), 1)
            record = json.loads(new_runs.pop().read_text())
            self.assertEqual(record["program_exit"], 0)
            self.assertTrue(record["precheck"])
            self.assertFalse(record["postcheck"])
            print("REAL CARGO BUNDLE EVIDENCE: " + json.dumps({
                "profile": profile,
                "build_seconds": build_seconds,
                "gcc": "14.2.0, asserted by compiled C and build script",
                "same_child_path_rebuilt": True,
                "normal_sha256": old["sha256"],
                "integration_child_sha256": child["sha256"],
                "actual_child_output": "dev",
                "old_receipt_prevented_execution": True,
                "successful_test_then_changed_child_rejected": True,
            }), file=sys.stderr)


if __name__ == "__main__":
    unittest.main()
