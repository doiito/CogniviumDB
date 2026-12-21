"""Parser and shell-pipeline contracts, with isolated Cargo protocol fixtures."""

import copy
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
SPEC = importlib.util.spec_from_file_location(
    "cargo_artifact", ROOT / "scripts/lib/cargo_artifact.py"
)
PARSER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PARSER)


def artifact(path="/build/shared target/production/witness", test=False, kind=None):
    return {
        "reason": "compiler-artifact",
        "package_id": "fixture#witness@0.1.0",
        "manifest_path": "/workspace/Cargo.toml",
        "target": {"name": "witness", "kind": kind or ["bin"]},
        "profile": {"test": test},
        "filenames": [path],
        "executable": path,
    }


def encoded(*messages):
    return "".join(json.dumps(message) + "\n" for message in messages)


DONE = {"reason": "build-finished", "success": True}


class CargoArtifactTests(unittest.TestCase):
    def test_detailed_evidence_preserves_actual_profile_and_rejects_drift(self):
        value = artifact(test=True)
        value["profile"].update(
            {"opt_level": "3", "debug_assertions": False, "overflow_checks": True}
        )
        value["features"] = ["hdd-benchmark"]

        def parse(*records):
            return PARSER.select(
                io.StringIO(encoded(*records)),
                "witness",
                "bin-test",
                detailed=True,
            )

        result = parse(value, DONE)
        self.assertEqual(result["executable"], value["executable"])
        self.assertEqual(result["opt_level"], "3")
        self.assertTrue(result["test"])
        for key in ["opt_level", "debug_assertions", "overflow_checks"]:
            broken = copy.deepcopy(value)
            del broken["profile"][key]
            with self.assertRaises(ValueError):
                parse(broken, DONE)
        changed = copy.deepcopy(value)
        changed["profile"]["opt_level"] = "0"
        with self.assertRaises(ValueError):
            parse(value, changed, DONE)

    def test_musl_profile_and_features_apply_to_each_executable_kind(self):
        for kind, cargo_kind in [("binary", "bin"), ("example", "example")]:
            for family, features in [("system", []), ("mimalloc", ["musl-mimalloc"])]:
                with self.subTest(kind=kind, family=family):
                    record = artifact(kind=[cargo_kind])
                    record["profile"].update(opt_level="3", debug_assertions=False, overflow_checks=True)
                    record["features"] = features

                    def select(candidate):
                        return PARSER.select_product(io.StringIO(encoded(candidate, DONE)),
                                                     "witness", "production", kind=kind, allocator=family)

                    self.assertEqual(select(record)["executable"], record["executable"])
                    for field, wrong in [("opt_level", "2"), ("debug_assertions", True),
                                         ("overflow_checks", False), ("test", True)]:
                        altered = copy.deepcopy(record)
                        altered["profile"][field] = wrong
                        with self.assertRaises(ValueError):
                            select(altered)
                    for wrong in [None, ["default"], features + ["fuzzing"],
                                  [] if features else ["musl-mimalloc"]]:
                        altered = dict(record, features=wrong)
                        with self.assertRaises(ValueError):
                            select(altered)

    def parse(self, *messages, kind="binary"):
        return PARSER.select(io.StringIO(encoded(*messages)), "witness", kind)

    def test_default_external_and_space_paths_are_not_reconstructed(self):
        for path in [
            "/workspace/target/production/witness",
            "/build/shared target/production/witness",
            "/build/aarch64-unknown-linux-gnu/release/witness",
        ]:
            self.assertEqual(self.parse(artifact(path), DONE), path)

    def test_unrelated_targets_and_repeated_identical_artifact(self):
        other = artifact()
        other["target"]["name"] = "unrelated"
        self.assertEqual(
            self.parse(other, artifact(), artifact(), DONE), artifact()["executable"]
        )

    def test_no_artifact_or_terminal_success_is_rejected(self):
        for records in [
            [],
            [DONE],
            [artifact()],
            [artifact(), {"reason": "build-finished", "success": False}],
            [artifact(), DONE, DONE],
            [artifact(), DONE, artifact()],
        ]:
            with self.assertRaises(ValueError):
                self.parse(*records)

    def test_conflicting_path_or_package_rejected(self):
        other = artifact("/other/witness")
        with self.assertRaises(ValueError):
            self.parse(artifact(), other, DONE)
        other = artifact()
        other["package_id"] = "other#witness@0.1.0"
        with self.assertRaises(ValueError):
            self.parse(artifact(), other, DONE)

    def test_test_harness_and_normal_executable_are_distinct(self):
        regular, test = artifact(), artifact("/build/deps/witness-123", test=True)
        self.assertEqual(self.parse(test, regular, DONE), regular["executable"])
        self.assertEqual(
            self.parse(regular, test, DONE, kind="bin-test"), test["executable"]
        )
        integration = artifact("/build/deps/witness-456", test=True, kind=["test"])
        self.assertEqual(
            self.parse(test, integration, DONE, kind="integration-test"),
            integration["executable"],
        )

    def test_example_and_binary_executables_are_distinct(self):
        binary = artifact("/build/production/witness")
        example = artifact("/build/production/examples/witness", kind=["example"])
        self.assertEqual(
            self.parse(binary, example, DONE, kind="example"),
            example["executable"],
        )
        self.assertEqual(self.parse(example, binary, DONE), binary["executable"])
        with self.assertRaises(ValueError):
            self.parse(binary, DONE, kind="example")
        with self.assertRaises(ValueError):
            self.parse(example, DONE)
        mixed = artifact("/build/production/examples/witness", kind=["example", "bin"])
        with self.assertRaises(ValueError):
            self.parse(mixed, DONE, kind="example")

    def test_malformed_or_unbounded_messages_are_rejected(self):
        for text in [
            "not json\n",
            "[]\n",
            '{"reason":"x","reason":"y"}\n',
            " " * (PARSER.MAX_LINE_CHARACTERS + 1),
            "\n",
        ]:
            with self.assertRaises(ValueError):
                PARSER.select(io.StringIO(text), "witness", "binary")

    def test_lib_test_rejects_normal_library_and_other_harnesses(self):
        library = artifact("/build/deps/witness-lib", test=True, kind=["lib"])
        normal = artifact("/build/deps/libwitness.rlib", kind=["lib"])
        normal["executable"] = None
        binary = artifact("/build/deps/witness-bin", test=True)
        integration = artifact(
            "/build/deps/witness-integration", test=True, kind=["test"]
        )
        self.assertEqual(
            self.parse(normal, binary, integration, library, DONE, kind="lib-test"),
            library["executable"],
        )
        ffi_harness = artifact(
            "/build/deps/ffi-test", test=True, kind=["cdylib", "staticlib"]
        )
        self.assertEqual(
            self.parse(ffi_harness, DONE, kind="lib-test"), ffi_harness["executable"]
        )
        for other in [normal, binary, integration]:
            with self.assertRaises(ValueError):
                self.parse(other, DONE, kind="lib-test")
        self.assertEqual(
            self.parse(library, binary, DONE, kind="bin-test"), binary["executable"]
        )
        with self.assertRaises(ValueError):
            self.parse(
                library,
                artifact("/build/deps/other-lib", test=True, kind=["lib"]),
                DONE,
                kind="lib-test",
            )
        with self.assertRaises(ValueError):
            self.parse(
                library, {"reason": "build-finished", "success": False}, kind="lib-test"
            )

    def test_unsafe_and_unbound_paths_are_rejected(self):
        for path in [
            "relative/witness",
            "/build/../witness",
            "/build/line\nname",
            "/build/nul\0name",
            "",
        ]:
            with self.assertRaises(ValueError):
                self.parse(artifact(path), DONE)
        value = artifact()
        value["filenames"] = []
        with self.assertRaises(ValueError):
            self.parse(value, DONE)

    def test_both_ffi_libraries_must_be_in_one_artifact_directory(self):
        value = artifact(kind=["rlib", "cdylib", "staticlib"])
        value["filenames"] = [
            "/build/with space/libwitness.so",
            "/build/with space/libwitness.a",
        ]
        self.assertEqual(
            self.parse(value, DONE, kind="ffi-libraries"), "/build/with space"
        )
        for paths in [
            ["/build/libwitness.so"],
            ["/build/libwitness.so", "/other/libwitness.a"],
            ["/build/libwitness.so", "/build/libwitness.so"],
        ]:
            broken = copy.deepcopy(value)
            broken["filenames"] = paths
            with self.assertRaises(ValueError):
                self.parse(broken, DONE, kind="ffi-libraries")

    def test_cargo_failure_after_valid_artifact_never_falls_back(self):
        with tempfile.TemporaryDirectory(prefix="cargo-artifact-test-") as root:
            root = Path(root)
            executable = root / "fresh executable"
            executable.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
            executable.chmod(0o755)
            cargo = root / "cargo"
            # The protocol can look complete while the process still fails.
            cargo.write_text(
                "#!/usr/bin/env python3\nimport json,os,pathlib,sys\n"
                "if sys.argv[1] == 'metadata':\n"
                + f" print(json.dumps({{'workspace_root': {str(root)!r}, 'target_directory': os.environ['CARGO_TARGET_DIR']}})); sys.exit(0)\n"
                + f"pathlib.Path({str(root / 'compile-ran')!r}).write_text('19')\n"
                + "sys.stdout.write("
                + repr(encoded(artifact(str(executable)), DONE))
                + ")\nsys.exit(19)\n",
                encoding="utf-8",
            )
            cargo.chmod(0o755)
            env = os.environ.copy()
            env["PATH"] = str(root) + os.pathsep + env["PATH"]
            env["CARGO_TARGET_DIR"] = str(root / "target")
            result = subprocess.run(
                [
                    "bash",
                    "-c",
                    'source "$1"; if value=$(cognivium_cargo_artifact production fixture witness binary); then printf "%s" "$value"; else exit 7; fi',
                    "artifact-test",
                    str(ROOT / "scripts/lib/cargo-artifacts.sh"),
                ],
                env=env,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(result.returncode, 7)
            self.assertEqual(result.stdout, "")
            self.assertIn("no fallback", result.stderr)
            self.assertEqual((root / "compile-ran").read_text(), "19")
            self.assertIn("build or artifact selection failed", result.stderr)


if __name__ == "__main__":
    unittest.main()
