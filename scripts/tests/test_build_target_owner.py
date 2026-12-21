"""Formal multi-artifact builders must refuse a foreign Cargo cache first."""
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/lib"))
import cargo_target_owner as owner

FILES = [
    "scripts/build-musl-allocator-artifacts.sh",
    "scripts/build-grpc-performance-musl-mimalloc.sh",
    "scripts/check-native-architecture.sh",
    "scripts/verify-musl-allocator-artifacts.sh",
    "scripts/lib/gates.sh",
    "scripts/lib/musl-artifact-verification.sh",
    "scripts/lib/cargo_target_owner.py",
    "scripts/lib/cargo_artifact.py",
]
VARIANTS = ["system", "mimalloc", "grpc"]


def project(path, label):
    for filename in FILES:
        destination = path / filename
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / filename, destination)
    (path / "src").mkdir()
    (path / "src/main.rs").write_text(f'fn main() {{ println!("{label}"); }}\n')
    (path / "Cargo.toml").write_text('''[package]
name="cogniviumdb"
version="0.1.0"
edition="2024"
[[bin]]
name="cogniviumd"
path="src/main.rs"
[features]
musl-mimalloc=[]
[workspace]
members=["mcp"]
[profile.production]
inherits="release"
''')
    (path / "mcp/src").mkdir(parents=True)
    (path / "mcp/Cargo.toml").write_text('[package]\nname="cognivium-mcp"\nversion="0.1.0"\nedition="2024"\n')
    (path / "mcp/src/main.rs").write_text("fn main() {}\n")
    (path / "examples").mkdir()
    for name in ["grpc_performance_fixture", "grpc_performance_live"]:
        (path / f"examples/{name}.rs").write_text("fn main() {}\n")
    subprocess.run(["git", "init", "-q", str(path)], check=True, capture_output=True)
    return path


def commit(path):
    subprocess.run(["git", "-C", str(path), "add", "."], check=True, capture_output=True)
    subprocess.run(["git", "-C", str(path), "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                    "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", "commit", "-qm", "fixture"],
                   check=True, capture_output=True)


def invoke(path, variant, report, env):
    if variant == "grpc":
        tree = subprocess.check_output(["git", "-C", str(path), "rev-parse", "HEAD^{tree}"], text=True).strip()
        arguments = ["scripts/build-grpc-performance-musl-mimalloc.sh", str(report),
                     str(report) + ".daemon", str(report) + ".tools", tree]
    else:
        arch = {"x86_64": "x86-64", "aarch64": "arm64"}[platform.machine()]
        arguments = ["scripts/build-musl-allocator-artifacts.sh", variant, arch, str(report)]
    return subprocess.run(["bash", *arguments], cwd=path, env=env, text=True, capture_output=True)


class FormalBuildTargetOwner(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="formal-build-owner-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.project = project(self.root / "project B", "B")
        commit(self.project)
        self.target = self.root / "shared cache"
        self.calls = self.root / "calls.jsonl"
        tools = self.root / "tools"
        tools.mkdir()
        cargo = tools / "cargo"
        cargo.write_text("#!/usr/bin/env python3\nimport json,os,sys\n"
            f"with open({str(self.calls)!r},'a') as f: f.write(json.dumps(sys.argv[1:])+'\\n')\n"
            "if sys.argv[1] == 'metadata':\n"
            " if os.environ.get('METADATA_FAILURE'): sys.exit(23)\n"
            f" print(json.dumps({{'workspace_root':{str(self.project)!r},'target_directory':{str(self.target)!r}}})); sys.exit(0)\n"
            "print('build was attempted before source ownership rejection',file=sys.stderr)\n"
            "sys.exit(37)\n")
        cargo.chmod(0o755)
        # The positive ownership control stops at the mocked Cargo build.
        # Supply only cross-tool identity probes, without requiring a hosted
        # runner to install the optional musl cross compiler.
        musl_root = self.root / "musl-probes"
        prefix = {"x86_64": "x86_64-linux-musl", "aarch64": "aarch64-linux-musl"}[platform.machine()]
        cross_tools = musl_root / prefix / "bin"
        cross_tools.mkdir(parents=True)
        probe = cross_tools / (prefix + "-gcc")
        probe.write_text("#!/usr/bin/env bash\n"
                         f"case \"$1\" in -dumpmachine) echo '{prefix}' ;; "
                         "-dumpfullversion) echo '14.2.0' ;; *) exit 97 ;; esac\n")
        probe.chmod(0o755)
        for suffix in ("g++", "ar"):
            tool = cross_tools / (prefix + "-" + suffix)
            tool.write_text("#!/usr/bin/env bash\nexit 97\n")
            tool.chmod(0o755)
        self.env = dict(os.environ, PATH=str(tools) + os.pathsep + os.environ["PATH"],
                        CARGO_TARGET_DIR=str(self.target), COGNIVIUM_BUILD_JOBS="2",
                        COGNIVIUM_RUST_BUILDER_ROOT=str(musl_root))
        self.env.pop("METADATA_FAILURE", None)

    def assert_rejected_before_build(self, mode):
        marker = self.target / owner.MARKER
        original = marker.read_bytes() if marker.exists() else None
        for variant in VARIANTS:
            with self.subTest(variant=variant, mode=mode):
                self.calls.unlink(missing_ok=True)
                report = self.root / f"{mode}-{variant}.jsonl"
                result = invoke(self.project, variant, report, self.env)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("cargo target ownership failed", result.stderr)
                calls = [json.loads(s) for s in self.calls.read_text().splitlines()] if self.calls.exists() else []
                self.assertEqual([x[0] for x in calls], ["metadata"], result.stderr)
                self.assertFalse(report.exists())
                self.assertFalse(Path(str(report) + ".owner.json").exists())
                self.assertFalse(Path(str(report) + ".daemon").exists())
                self.assertFalse(Path(str(report) + ".tools").exists())
                self.assertNotIn("BUILD PASS:", result.stdout)
                self.assertEqual(marker.read_bytes() if marker.exists() else None, original)

    def test_requested_report_inside_clean_workspace_reaches_compile(self):
        report = self.project / "selected report.jsonl"
        result = invoke(self.project, "system", report, self.env)
        self.assertEqual(result.returncode, 37, result.stderr)
        self.assertTrue(Path(str(report) + ".owner.json").exists())
        self.assertEqual([json.loads(row)[0] for row in self.calls.read_text().splitlines()],
                         ["metadata", "build"])

    def test_final_source_check_allows_only_its_two_generated_files(self):
        from product_build_receipt import verify_source_tree

        report = self.project / "selected report.jsonl"
        report.write_text("cargo")
        Path(str(report) + ".owner.json").write_text("owner")
        tree = subprocess.check_output(["git", "-C", self.project, "rev-parse", "HEAD^{tree}"],
                                       text=True).strip()
        previous = Path.cwd()
        try:
            os.chdir(self.project)
            verify_source_tree(tree, report)
            extra = self.project / "another report.jsonl"
            extra.touch()
            with self.assertRaises(ValueError):
                verify_source_tree(tree, report)
            extra.unlink()
            (self.project / "src/main.rs").write_text("fn main() {}")
            with self.assertRaises(ValueError):
                verify_source_tree(tree, report)
        finally:
            os.chdir(previous)

    def test_foreign_workspace_cache_is_refused_before_any_build(self):
        foreign = self.root / "project A"
        foreign.mkdir()
        owner.bind(foreign, self.target)
        self.assert_rejected_before_build("foreign")

    def test_unowned_existing_cache_is_not_adopted_or_deleted(self):
        witness = self.target / "debug/.fingerprint/original"
        witness.parent.mkdir(parents=True)
        witness.write_bytes(b"preserved")
        self.assert_rejected_before_build("unowned")
        self.assertEqual(witness.read_bytes(), b"preserved")

    def test_metadata_failure_never_reaches_a_build_or_publishes_a_receipt(self):
        self.env["METADATA_FAILURE"] = "1"
        self.assert_rejected_before_build("metadata")


class RealFormalBuildTargetOwner(unittest.TestCase):
    def test_real_cargo_program_a_cannot_be_reused_by_b_formal_builders(self):
        with tempfile.TemporaryDirectory(prefix="formal-build-owner-real-") as temporary:
            root = Path(temporary).resolve()
            a, b = project(root / "source A", "A"), project(root / "source B", "B")
            env = dict(os.environ, CARGO_TARGET_DIR=str(root / "shared target"), CARGO_BUILD_JOBS="2",
                       CARGO_INCREMENTAL="0", COGNIVIUM_BUILD_JOBS="2")
            real = shutil.which("cargo")
            self.assertIsNotNone(real)
            for source in [a, b]:
                subprocess.run([real, "generate-lockfile", "--offline", "--manifest-path", str(source / "Cargo.toml")],
                               cwd=source, env=env, check=True, capture_output=True)
                commit(source)
            tools = root / "proxy"
            tools.mkdir()
            calls = root / "calls.jsonl"
            cargo = tools / "cargo"
            cargo.write_text("#!/usr/bin/env python3\nimport json,os,sys\n"
                f"with open({str(calls)!r},'a') as f: f.write(json.dumps(sys.argv[1:])+'\\n')\n"
                f"os.execv({real!r},[{real!r},*sys.argv[1:]])\n")
            cargo.chmod(0o755)
            env["PATH"] = str(tools) + os.pathsep + env["PATH"]
            first = subprocess.run(["bash", "-c", 'source "$1"; cognivium_cargo_artifact dev cogniviumdb cogniviumd binary',
                                    "formal-owner-a", str(ROOT / "scripts/lib/cargo-artifacts.sh")],
                                   cwd=a, env=env, text=True, capture_output=True)
            self.assertEqual(first.returncode, 0, first.stderr)
            program = Path(first.stdout.strip())
            self.assertEqual(subprocess.check_output([str(program)], text=True).strip(), "A")
            before = hashlib.sha256(program.read_bytes()).hexdigest()
            previous = len(calls.read_text().splitlines())
            for variant in VARIANTS:
                with self.subTest(variant=variant):
                    result = invoke(b, variant, root / f"{variant}.jsonl", env)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn("another workspace", result.stderr)
            later = [json.loads(x) for x in calls.read_text().splitlines()[previous:]]
            self.assertEqual([x[0] for x in later], ["metadata"] * len(VARIANTS))
            self.assertEqual(hashlib.sha256(program.read_bytes()).hexdigest(), before)
            self.assertEqual(subprocess.check_output([str(program)], text=True).strip(), "A")


if __name__ == "__main__":
    unittest.main()
