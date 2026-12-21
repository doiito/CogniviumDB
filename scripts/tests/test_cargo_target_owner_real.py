"""Real Cargo source roots cannot share mutable compilation outputs."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
HELPER = ROOT / "scripts/lib/cargo-artifacts.sh"
sys.dont_write_bytecode = True


class RealCargoTargetOwner(unittest.TestCase):
    def test_actual_metadata_honors_relative_unicode_manifest_config_and_cli_override(self):
        with tempfile.TemporaryDirectory(prefix="cargo-target-selection-real-") as temporary:
            root = Path(temporary)
            sources = [root / "源码 A", root / "源码 B"]
            env = os.environ.copy()
            env.update(CARGO_BUILD_JOBS="2", CARGO_INCREMENTAL="0")
            env.pop("CARGO_TARGET_DIR", None)
            for source, value in zip(sources, ["A", "B"]):
                (source / "src").mkdir(parents=True)
                (source / "Cargo.toml").write_text('[package]\nname="selection-witness"\nversion="0.1.0"\nedition="2021"\n[workspace]\n')
                (source / "src/main.rs").write_text(f'fn main() {{ println!("{value}"); }}\n')
                subprocess.run(["cargo", "generate-lockfile", "--offline", "--manifest-path", str(source / "Cargo.toml")],
                               cwd=root, env=env, capture_output=True, check=True)

            def build(index, label, *options):
                report = root / f"{label}.jsonl"
                result = subprocess.run(["bash", "-c", 'source "$1"; shift; _cognivium_cargo_artifact "$@"',
                    "real-target-selection", str(HELPER), str(report), "dev", "selection-witness", "selection-witness",
                    "binary", "--manifest-path=" + str((sources[index] / "Cargo.toml").relative_to(root)), *options],
                    cwd=root, env=env, capture_output=True, text=True)
                return result, Path(str(report) + ".owner.json")

            config_target = root / "config 目录"
            config = "build.target-dir=" + json.dumps(str(config_target), ensure_ascii=False)
            first, claim = build(0, "config", "--config", config)
            self.assertEqual(first.returncode, 0, first.stderr)
            self.assertEqual(json.loads(claim.read_bytes())["target_directory"], str(config_target))
            self.assertEqual(subprocess.check_output([first.stdout.strip()], text=True).strip(), "A")
            foreign, _ = build(1, "foreign-config", "--config=" + config)
            self.assertNotEqual(foreign.returncode, 0)
            self.assertIn("another workspace", foreign.stderr)

            env_target = root / "unowned environment cache"
            (env_target / "debug/.fingerprint").mkdir(parents=True)
            env["CARGO_TARGET_DIR"] = str(env_target)
            cli_target = root / "CLI 目录"
            override, claim = build(1, "cli", "--config", config, "--target-dir", str(cli_target))
            self.assertEqual(override.returncode, 0, override.stderr)
            self.assertEqual(json.loads(claim.read_bytes())["target_directory"], str(cli_target))
            self.assertEqual(subprocess.check_output([override.stdout.strip()], text=True).strip(), "B")
            same, _ = build(1, "same-cli", "--target-dir=" + str(cli_target))
            self.assertEqual(same.returncode, 0, same.stderr)
            self.assertEqual(subprocess.check_output([same.stdout.strip()], text=True).strip(), "B")
            self.assertFalse((env_target / "cognivium-worktree-owner.txt").exists())

    def test_distinct_workspace_is_rejected_before_build_and_own_target_delivers_own_code(self):
        with tempfile.TemporaryDirectory(prefix="cargo-target-owner-real-") as temporary:
            root = Path(temporary)
            projects = [root / "source A", root / "source B"]
            # Both source trees predate the first build, matching the observed
            # worktree situation. The proxy delegates to the actual Cargo.
            for project, value in zip(projects, ["source A", "source B"]):
                (project / "src").mkdir(parents=True)
                (project / "Cargo.toml").write_text('''[package]
name = "target-owner-witness"
version = "0.1.0"
edition = "2021"
[workspace]
''')
                (project / "src/main.rs").write_text(f'fn main() {{ println!("{value}"); }}\n')
            env = os.environ.copy()
            env.update(CARGO_BUILD_JOBS="2", CARGO_INCREMENTAL="0")
            real = shutil.which("cargo")
            self.assertIsNotNone(real)
            for project in projects:
                subprocess.run([real, "generate-lockfile", "--offline", "--manifest-path", str(project / "Cargo.toml")],
                               cwd=ROOT, env=env, capture_output=True, check=True)
            proxy = root / "tools"
            proxy.mkdir()
            log = root / "calls.jsonl"
            cargo = proxy / "cargo"
            cargo.write_text("#!/usr/bin/env python3\nimport json,os,sys\n"
                f"with open({str(log)!r},'a') as f: f.write(json.dumps(sys.argv[1:])+'\\n')\n"
                f"os.execv({real!r},[{real!r},*sys.argv[1:]])\n")
            cargo.chmod(0o755)
            env["PATH"] = str(proxy) + os.pathsep + env["PATH"]
            env["CARGO_TARGET_DIR"] = str(root / "shared target")

            def build(index):
                return subprocess.run(["bash", "-c", 'source "$1"; _cognivium_cargo_artifact "$2" dev target-owner-witness target-owner-witness binary --manifest-path "$3"',
                    "real-target-owner", str(HELPER), str(root / f"cargo-{index}.jsonl"), str(projects[index] / "Cargo.toml")],
                    cwd=ROOT, env=env, text=True, capture_output=True)

            def actual_builds():
                return [args for args in map(json.loads, log.read_text().splitlines()) if args and args[0] in {"build", "test", "rustc"}]

            first = build(0)
            self.assertEqual(first.returncode, 0, first.stderr)
            program = Path(first.stdout.strip())
            self.assertEqual(subprocess.check_output([str(program)], text=True).strip(), "source A")
            initial_hash = hashlib.sha256(program.read_bytes()).hexdigest()
            before = len(actual_builds())
            second = build(1)
            observed = subprocess.check_output([str(program)], text=True).strip() if second.returncode == 0 else "rejected"
            self.assertNotEqual(second.returncode, 0, f"foreign workspace accepted: output={observed}; {second.stderr}")
            self.assertEqual(second.stdout, "")
            self.assertEqual(len(actual_builds()), before, "foreign source must be refused before compilation")
            self.assertEqual(hashlib.sha256(program.read_bytes()).hexdigest(), initial_hash)
            env["CARGO_TARGET_DIR"] = str(root / "own target B")
            own = build(1)
            self.assertEqual(own.returncode, 0, own.stderr)
            self.assertEqual(subprocess.check_output([own.stdout.strip()], text=True).strip(), "source B")


if __name__ == "__main__":
    unittest.main()
