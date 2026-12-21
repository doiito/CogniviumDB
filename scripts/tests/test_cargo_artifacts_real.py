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
import cargo_artifact  # noqa: E402


class RealCargoArtifacts(unittest.TestCase):
    def test_native_cargo_default_shared_spaces_tests_and_ffi(self):
        with tempfile.TemporaryDirectory(prefix="cargo-artifact-real-") as temporary:
            project = Path(temporary) / "project with spaces"
            (project / "src").mkdir(parents=True)
            (project / "tests").mkdir()
            (project / "examples").mkdir()
            manifest = project / "Cargo.toml"
            manifest.write_text(
                """[package]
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
""",
                encoding="utf-8",
            )
            (project / "src/main.rs").write_text(
                '#[link(name = "witness_c", kind = "static")]\n'
                'extern "C" { fn c_witness() -> u32; fn cxx_witness() -> u32; }\n'
                'fn main() { unsafe { assert_eq!(c_witness(), 41); assert_eq!(cxx_witness(), 42); } '
                'println!("artifact witness"); }\n', encoding="utf-8"
            )
            (project / "c_witness.c").write_text(
                "unsigned c_witness(void) { return 41; }\n", encoding="utf-8"
            )
            (project / "cxx_witness.cpp").write_text(
                'extern "C" unsigned cxx_witness(void) { return 42; }\n', encoding="utf-8"
            )
            (project / "build.rs").write_text(
                '''use std::{env, path::PathBuf, process::Command};
fn run(tool: &str, args: &[&std::ffi::OsStr]) {
    assert!(Command::new(env::var(tool).unwrap()).args(args).status().unwrap().success());
}
fn main() {
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let c = out.join("c.o"); let cxx = out.join("cxx.o"); let lib = out.join("libwitness_c.a");
    for tool in ["CC", "CXX"] {
        let v = Command::new(env::var(tool).unwrap()).arg("-dumpfullversion").output().unwrap();
        assert!(v.status.success()); assert_eq!(String::from_utf8(v.stdout).unwrap().trim(), "14.2.0");
    }
    run("CC", &["-fPIC".as_ref(), "-c".as_ref(), "c_witness.c".as_ref(), "-o".as_ref(), c.as_os_str()]);
    run("CXX", &["-fPIC".as_ref(), "-c".as_ref(), "cxx_witness.cpp".as_ref(), "-o".as_ref(), cxx.as_os_str()]);
    run("AR", &["crs".as_ref(), lib.as_os_str(), c.as_os_str(), cxx.as_os_str()]);
    run("RANLIB", &[lib.as_os_str()]);
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-lib=static=witness_c");
}
''', encoding="utf-8"
            )
            (project / "src/lib.rs").write_text(
                "pub fn witness() -> u32 { 7 }\n#[test] fn library_contract() { assert_eq!(witness(), 7); }\n",
                encoding="utf-8",
            )
            (project / "tests/probe.rs").write_text(
                "#[test] fn witness() { assert_eq!(7, 7); }\n", encoding="utf-8"
            )
            (project / "examples/witness_example.rs").write_text(
                'fn main() { println!("example witness"); }\n', encoding="utf-8"
            )
            env = os.environ.copy()
            env.pop("CARGO_TARGET_DIR", None)
            env["CARGO_TERM_VERBOSE"] = "true"
            configured = subprocess.run(
                ["bash", "-euc", 'source scripts/lib/gates.sh; configure_native_gcc_14_2; env -0'],
                cwd=ROOT, env=env, capture_output=True, check=True,
            )
            env = dict(entry.split("=", 1) for entry in configured.stdout.decode().split("\0") if entry)
            native_root = env.get("COGNIVIUM_NATIVE_GCC_ROOT", "/usr/local/gcc-14.2.0")
            subprocess.run(
                [
                    "cargo",
                    "generate-lockfile",
                    "--offline",
                    "--manifest-path",
                    str(manifest),
                ],
                cwd=ROOT,
                env=env,
                check=True,
                capture_output=True,
            )

            def build(name, kind):
                result = subprocess.run(
                    [
                        "bash",
                        "-c",
                        'source "$1"; cognivium_cargo_artifact production witness-fixture "$2" "$3" --manifest-path "$4"',
                        "real-artifact-test",
                        str(HELPER),
                        name,
                        kind,
                        str(manifest),
                    ],
                    cwd=ROOT,
                    env=env,
                    text=True,
                    capture_output=True,
                    check=False,
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn("Finished", result.stderr)
                self.assertIn(f"RUST_LINKER={native_root}/bin/gcc VERSION=14.2.0", result.stderr)
                if "Compiling" in result.stderr:
                    self.assertIn(f"linker={native_root}/bin/gcc", result.stderr)
                return Path(result.stdout.strip())

            default = build("witness", "binary")
            self.assertEqual(default, project / "target/production/witness")
            run = subprocess.run(
                [str(default)], check=True, capture_output=True, text=True
            )
            self.assertEqual(run.stdout.strip(), "artifact witness")
            shared = Path(temporary) / "external target with spaces"
            env["CARGO_TARGET_DIR"] = str(shared)
            external = build("witness", "binary")
            self.assertEqual(external, shared / "production/witness")
            self.assertNotEqual(default, external)
            example = build("witness_example", "example")
            self.assertEqual(example, shared / "production/examples/witness_example")
            run = subprocess.run(
                [str(example)], check=True, capture_output=True, text=True
            )
            self.assertEqual(run.stdout.strip(), "example witness")
            harness = build("witness", "bin-test")
            self.assertNotEqual(harness, external)
            self.assertEqual(harness.parent, shared / "production/deps")
            evidence = subprocess.run(
                [
                    "cargo",
                    "test",
                    "--no-run",
                    "--locked",
                    "--offline",
                    "--manifest-path",
                    str(manifest),
                    "--bin",
                    "witness",
                    "--profile",
                    "production",
                    "--message-format=json-render-diagnostics",
                ],
                cwd=ROOT,
                env=env,
                text=True,
                capture_output=True,
                check=True,
            )
            selected = cargo_artifact.select(
                io.StringIO(evidence.stdout), "witness", "bin-test", detailed=True
            )
            self.assertEqual(Path(selected["executable"]), harness)
            self.assertEqual(selected["opt_level"], "3")
            self.assertFalse(selected["debug_assertions"])
            self.assertTrue(selected["test"])
            integration = build("probe", "integration-test")
            self.assertEqual(integration.parent, shared / "production/deps")
            run = subprocess.run(
                [str(integration), "--exact", "witness"],
                check=True,
                capture_output=True,
                text=True,
            )
            self.assertIn("1 passed", run.stdout)
            ffi = build("witness_lib", "ffi-libraries")
            self.assertEqual(ffi, shared / "production")
            self.assertTrue((ffi / "libwitness_lib.so").is_file())
            self.assertTrue((ffi / "libwitness_lib.a").is_file())
            # A cdylib/staticlib crate's test artifact is also selectable as a
            # library harness; Cargo reports those crate types rather than lib.
            library = build("witness_lib", "lib-test")
            self.assertEqual(library.parent, shared / "production/deps")
            run = subprocess.run(
                [str(library), "--exact", "library_contract"],
                check=True,
                capture_output=True,
                text=True,
            )
            self.assertIn("1 passed", run.stdout)


if __name__ == "__main__":
    unittest.main()
