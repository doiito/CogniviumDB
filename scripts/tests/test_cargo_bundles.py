"""Executable contracts for same-build parents and required Cargo children."""

import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
HELPER = ROOT / "scripts/lib/cargo-artifacts.sh"
sys.dont_write_bytecode = True


class CargoBundleContracts(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="cargo-bundle-contract-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name) / "project with spaces"
        self.root.mkdir()
        (self.root / "Cargo.toml").write_text("[workspace]\n")
        self.primary = self.root / "test harness"
        self.child = self.root / "actual child"
        self.marker = self.root / "parent ran"
        self.arguments = self.root / "arguments.json"
        self.child.write_text("#!/bin/sh\nprintf 'actual child\\n'\n")
        self.child.chmod(0o755)
        self.primary.write_text(
            "#!/usr/bin/env python3\n"
            "import json,os,pathlib,subprocess,sys\n"
            f"pathlib.Path({str(self.marker)!r}).write_text('ran')\n"
            f"pathlib.Path({str(self.arguments)!r}).write_text(json.dumps(sys.argv[1:]))\n"
            f"subprocess.run([{str(self.child)!r}],check=True)\n"
            "print('actual parent',flush=True)\n"
            "if os.environ.get('BUNDLE_MUTATE_CHILD'):\n"
            f" pathlib.Path({str(self.child)!r}).write_text('changed after execution')\n"
            "if os.environ.get('BUNDLE_MUTATE_RECEIPT'):\n"
            " p=pathlib.Path(os.environ['BUNDLE_MUTATE_RECEIPT']); p.write_text(p.read_text()+'\\n')\n"
            "if os.environ.get('BUNDLE_MUTATE_OWNERSHIP'):\n"
            " pathlib.Path(os.environ['BUNDLE_MUTATE_OWNERSHIP']).write_text('changed ownership')\n"
            "if os.environ.get('BUNDLE_SIGNAL_PARENT'): os.kill(os.getpid(),15)\n"
            "sys.exit(int(os.environ.get('BUNDLE_PARENT_STATUS','0')))\n"
        )
        self.primary.chmod(0o755)
        self.messages = self.root / "messages.jsonl"
        self.records = [
            self.artifact("harness", self.primary, "test", True),
            self.artifact("probe", self.child, "bin", False),
            {"reason": "build-finished", "success": True},
        ]
        cargo = self.root / "cargo"
        cargo.write_text(
            "#!/usr/bin/env python3\nimport json,os,pathlib,sys\n"
            f"with open({str(self.root / 'cargo-calls.jsonl')!r},'a') as f: f.write(json.dumps(sys.argv[1:])+'\\n')\n"
            "if sys.argv[1] == 'metadata':\n"
            f" print(json.dumps({{'workspace_root': os.environ.get('BUNDLE_WORKSPACE_ROOT', {str(self.root)!r}), 'target_directory': os.environ['CARGO_TARGET_DIR']}})); sys.exit(0)\n"
            "if os.environ.get('BUNDLE_MUTATE_BUILD_OWNER'):\n"
            " (pathlib.Path(os.environ['CARGO_TARGET_DIR'])/'cognivium-worktree-owner.txt').write_text('foreign owner\\n')\n"
            "sys.stdout.write(pathlib.Path(os.environ['BUNDLE_MESSAGES']).read_text())\n"
            "sys.exit(int(os.environ.get('BUNDLE_CARGO_STATUS','0')))\n"
        )
        cargo.chmod(0o755)
        self.env = os.environ.copy()
        self.env["PATH"] = str(self.root) + os.pathsep + self.env["PATH"]
        self.env["BUNDLE_MESSAGES"] = str(self.messages)
        self.env["CARGO_TARGET_DIR"] = str(self.root / "target")

    def artifact(self, name, executable, kind, test):
        return {
            "reason": "compiler-artifact",
            "package_id": "fixture#bundle-fixture@0.1.0",
            "manifest_path": str(self.root / "Cargo.toml"),
            "target": {"name": name, "kind": [kind]},
            "profile": {
                "test": test,
                "opt_level": "0",
                "debug_assertions": True,
                "overflow_checks": True,
            },
            "features": ["test-mode"],
            "filenames": [str(executable)],
            "executable": str(executable),
            "fresh": True,
        }

    def invoke(self, function, *arguments, env=None):
        return subprocess.run(
            [
                "bash", "-c", 'source "$1"; shift; "$@"',
                "bundle-contract", str(HELPER), function, *map(str, arguments),
            ],
            cwd=ROOT, env=env or self.env, capture_output=True, text=True,
        )

    def build(self, name="bundle", children=("probe",), records=None, env=None):
        selected = self.records if records is None else records
        self.messages.write_text("".join(json.dumps(x) + "\n" for x in selected))
        directory = self.root / name
        result = self.invoke(
            "cognivium_cargo_artifact_bundle", "dev", "bundle-fixture", "harness",
            "integration-test", directory, *children, "--", env=env,
        )
        return directory, result

    def successful_bundle(self):
        directory, result = self.build()
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = Path(result.stdout.strip())
        self.assertEqual(receipt, directory / "bundle.json")
        return directory, receipt

    def run_bundle(self, receipt, *arguments, env=None):
        return self.invoke(
            "cognivium_run_cargo_artifact_bundle", receipt, *arguments, env=env
        )

    def execution(self, directory):
        records = list((directory / "runs").glob("*.json"))
        self.assertEqual(len(records), 1)
        return json.loads(records[0].read_text())

    def test_build_and_run_preserves_roles_profiles_paths_and_literal_arguments(self):
        directory, receipt = self.successful_bundle()
        bundle = json.loads(receipt.read_text())
        self.assertEqual(bundle["format"], "cognivium.cargo-artifact-bundle.v2")
        self.assertEqual(bundle["source_owner"]["workspace_root"], str(self.root.resolve()))
        images = {x["role"]: x for x in bundle["images"]}
        self.assertEqual(set(images), {"primary", "bin:probe"})
        self.assertTrue(images["primary"]["details"]["test"])
        self.assertFalse(images["bin:probe"]["details"]["test"])
        for image in images.values():
            self.assertEqual(image["details"]["features"], ["test-mode"])
            self.assertEqual(image["details"]["opt_level"], "0")
            path = Path(image["details"]["executable"])
            self.assertEqual(image["sha256"], hashlib.sha256(path.read_bytes()).hexdigest())
        arguments = ["space argument", "$(not-a-shell-command)", "--exact", "named test"]
        result = self.run_bundle(receipt, *arguments)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("actual parent", result.stdout)
        self.assertIn("actual child", result.stdout)
        self.assertEqual(json.loads(self.arguments.read_text()), arguments)
        record = self.execution(directory)
        self.assertTrue(record["executed"])
        self.assertTrue(record["precheck"])
        self.assertTrue(record["postcheck"])
        self.assertEqual(record["program_exit"], 0)

    def test_failed_cargo_or_incomplete_protocol_cannot_publish_a_bundle(self):
        for index, (records, status) in enumerate([
            (self.records, "19"),
            (self.records[:-1], "0"),
            (self.records[:-1] + [{"reason": "build-finished", "success": False}], "0"),
            (self.records + [self.records[0]], "0"),
        ]):
            with self.subTest(status=status, records=len(records)):
                env = dict(self.env, BUNDLE_CARGO_STATUS=status)
                directory, result = self.build(f"failure-{index}", records=records, env=env)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertFalse((directory / "bundle.json").exists())
        self.assertFalse(self.marker.exists())

    def test_required_child_must_be_unambiguous_normal_binary_from_primary_package(self):
        missing = [self.records[0], self.records[-1]]
        foreign = copy.deepcopy(self.records)
        foreign[1]["package_id"] = "other#bundle-fixture@0.1.0"
        other_manifest = copy.deepcopy(self.records)
        other_manifest[1]["manifest_path"] = str(self.root / "other/Cargo.toml")
        test_child = copy.deepcopy(self.records)
        test_child[1]["profile"]["test"] = True
        ambiguous = copy.deepcopy(self.records)
        duplicate = copy.deepcopy(ambiguous[1])
        duplicate["executable"] = str(self.root / "other child")
        duplicate["filenames"] = [duplicate["executable"]]
        ambiguous.insert(2, duplicate)
        for index, records in enumerate([missing, foreign, other_manifest, test_child, ambiguous]):
            with self.subTest(index=index):
                directory, result = self.build(f"rejected-{index}", records=records)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(result.stdout, "")
                self.assertFalse((directory / "bundle.json").exists())

    def test_duplicate_children_and_existing_bundle_do_not_overwrite_history(self):
        directory, receipt = self.successful_bundle()
        original = receipt.read_bytes()
        _, result = self.build()
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(receipt.read_bytes(), original)
        rejected, result = self.build("duplicates", children=("probe", "probe"))
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse((rejected / "bundle.json").exists())
        self.assertFalse(self.marker.exists())

    def test_changed_required_child_prevents_parent_execution_even_with_same_size_and_mtime(self):
        directory, receipt = self.successful_bundle()
        previous = self.child.stat()
        self.child.write_bytes(b"#" * previous.st_size)
        os.utime(self.child, ns=(previous.st_atime_ns, previous.st_mtime_ns))
        result = self.run_bundle(receipt)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.marker.exists())
        record = self.execution(directory)
        self.assertFalse(record["executed"])
        self.assertFalse(record["precheck"])
        self.assertIsNone(record["program_exit"])

    def test_child_image_change_after_successful_parent_is_not_green(self):
        directory, receipt = self.successful_bundle()
        result = self.run_bundle(receipt, env=dict(self.env, BUNDLE_MUTATE_CHILD="1"))
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(self.marker.exists())
        record = self.execution(directory)
        self.assertTrue(record["executed"])
        self.assertTrue(record["precheck"])
        self.assertFalse(record["postcheck"])
        self.assertEqual(record["program_exit"], 0)

    def test_original_program_failure_is_preserved_when_images_are_unchanged(self):
        directory, receipt = self.successful_bundle()
        result = self.run_bundle(receipt, env=dict(self.env, BUNDLE_PARENT_STATUS="19"))
        self.assertEqual(result.returncode, 19, result.stderr)
        record = self.execution(directory)
        self.assertEqual(record["program_exit"], 19)
        self.assertTrue(record["postcheck"])

    def test_changed_cargo_report_cannot_be_reused_as_the_same_receipt(self):
        directory, receipt = self.successful_bundle()
        report = directory / "cargo.jsonl"
        report.write_text(report.read_text() + "\n")
        result = self.run_bundle(receipt)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.marker.exists())
        self.assertFalse(self.execution(directory)["precheck"])

    def test_parent_signal_status_is_preserved(self):
        directory, receipt = self.successful_bundle()
        result = self.run_bundle(receipt, env=dict(self.env, BUNDLE_SIGNAL_PARENT="1"))
        self.assertEqual(result.returncode, 143, result.stderr)
        record = self.execution(directory)
        self.assertEqual(record["program_exit"], -15)
        self.assertTrue(record["postcheck"])

    def test_receipt_rewrite_during_execution_is_rejected(self):
        directory, receipt = self.successful_bundle()
        result = self.run_bundle(receipt, env=dict(self.env, BUNDLE_MUTATE_RECEIPT=str(receipt)))
        self.assertNotEqual(result.returncode, 0)
        record = self.execution(directory)
        self.assertEqual(record["program_exit"], 0)
        self.assertFalse(record["postcheck"])

    def test_required_child_cannot_be_swapped_for_a_symlink_to_equal_bytes(self):
        directory, receipt = self.successful_bundle()
        original = self.child.with_name("original child")
        self.child.rename(original)
        self.child.symlink_to(original)
        result = self.run_bundle(receipt)
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.marker.exists())
        self.assertFalse(self.execution(directory)["executed"])

    def test_role_inventory_is_bounded_before_cargo_or_directory_creation(self):
        directory, result = self.build("too-many", children=tuple(f"probe-{i}" for i in range(65)))
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(directory.exists())

    def test_foreign_workspace_rejected_before_compilation_preserves_existing_cache(self):
        self.successful_bundle()
        log = self.root / "cargo-calls.jsonl"
        before = log.read_text().splitlines()
        foreign = self.root / "other workspace"
        foreign.mkdir()
        directory, result = self.build("foreign", env=dict(self.env, BUNDLE_WORKSPACE_ROOT=str(foreign)))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("another workspace", result.stderr)
        self.assertFalse((directory / "bundle.json").exists())
        self.assertEqual([json.loads(x)[0] for x in log.read_text().splitlines()[len(before):]], ["metadata"])
        owner = Path(self.env["CARGO_TARGET_DIR"]) / "cognivium-worktree-owner.txt"
        self.assertEqual(owner.read_text(), str(self.root.resolve()) + "\n")
        self.assertFalse(self.marker.exists())

    def test_owner_changed_by_build_prevents_bundle_publication(self):
        directory, result = self.build(env=dict(self.env, BUNDLE_MUTATE_BUILD_OWNER="1"))
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("source ownership changed", result.stderr)
        self.assertEqual(result.stdout, "")
        self.assertFalse((directory / "bundle.json").exists())

    def test_manifest_outside_workspace_cannot_be_bound(self):
        records = copy.deepcopy(self.records)
        for record in records[:-1]:
            record["manifest_path"] = str(self.root.parent / "foreign/Cargo.toml")
        directory, result = self.build(records=records)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("another source workspace", result.stderr)
        self.assertFalse((directory / "bundle.json").exists())

    def test_owner_marker_or_sidecar_change_blocks_execution(self):
        for index, mode in enumerate(["marker", "sidecar", "symlink"]):
            with self.subTest(mode=mode):
                directory, result = self.build(f"ownership-{index}")
                self.assertEqual(result.returncode, 0, result.stderr)
                path = (directory / "cargo.jsonl.owner.json" if mode == "sidecar" else
                        Path(self.env["CARGO_TARGET_DIR"]) / "cognivium-worktree-owner.txt")
                original = path.read_bytes()
                if mode == "symlink":
                    saved = self.root / "saved owner"
                    saved.write_bytes(original)
                    path.unlink()
                    path.symlink_to(saved)
                else:
                    path.write_bytes(original + b"\n")
                run = self.run_bundle(directory / "bundle.json")
                self.assertNotEqual(run.returncode, 0)
                self.assertFalse(self.marker.exists())
                self.assertFalse(self.execution(directory)["executed"])
                if mode == "symlink":
                    path.unlink()
                path.write_bytes(original)

    def test_ownership_change_after_successful_parent_is_not_green(self):
        for index, mode in enumerate(["marker", "sidecar"]):
            with self.subTest(mode=mode):
                directory, result = self.build(f"post-owner-{index}")
                self.assertEqual(result.returncode, 0, result.stderr)
                path = (directory / "cargo.jsonl.owner.json" if mode == "sidecar" else
                        Path(self.env["CARGO_TARGET_DIR"]) / "cognivium-worktree-owner.txt")
                original = path.read_bytes()
                run = self.run_bundle(directory / "bundle.json", env=dict(self.env, BUNDLE_MUTATE_OWNERSHIP=str(path)))
                self.assertNotEqual(run.returncode, 0)
                record = self.execution(directory)
                self.assertTrue(record["executed"])
                self.assertTrue(record["precheck"])
                self.assertEqual(record["program_exit"], 0)
                self.assertFalse(record["postcheck"])
                path.write_bytes(original)

    def test_v1_receipt_without_source_ownership_is_historical_only(self):
        directory, receipt = self.successful_bundle()
        data = json.loads(receipt.read_text())
        data["format"] = "cognivium.cargo-artifact-bundle.v1"
        del data["source_owner"]
        del data["source_owner_sha256"]
        receipt.write_text(json.dumps(data))
        result = self.run_bundle(receipt)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unsupported Cargo bundle format", result.stderr)
        self.assertFalse(self.marker.exists())


if __name__ == "__main__":
    unittest.main()
