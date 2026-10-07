"""No model execution: launcher admission and durable build evidence contracts."""
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import sparse_pair_launch as launcher


class LauncherTests(unittest.TestCase):
    def test_ambient_flags_wrappers_and_profile_overrides_are_rejected(self):
        launcher.validate_build_environment({"CC":"/usr/local/gcc-14.2.0/bin/gcc", "CARGO_TARGET_DIR":"/target"})
        for key in ["RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "CARGO_BUILD_RUSTFLAGS", "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER",
                    "CARGO_PROFILE_PRODUCTION_OPT_LEVEL", "CARGO_PROFILE_RELEASE_OVERFLOW_CHECKS", "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS"]:
            with self.assertRaises(launcher.Rejection):
                launcher.validate_build_environment({key:""})

    def test_zero_test_exit_or_missing_truncated_summary_is_not_success(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            with self.assertRaises((OSError, ValueError)):
                launcher.validate_completion(root, 1)
            launcher.private_json(root/"entry-result.json", {"schema_version":1,"completed":True,"error_code":None,"production_certified":False})
            policy = launcher.sparse_pair_acceptance.POLICY
            frames = [{"kind":"receipt_journal", "acceptance_policy":policy},
                      {"kind":"provenance", "definition":{"acceptance_policy":policy}},
                      {"kind":"arm", "receipt":{"build_elapsed_nanos":1}},
                      {"kind":"arm", "receipt":{"build_elapsed_nanos":60000000000}},
                      {"kind":"summary","all_passed":True,"complete":True,"failed_arms":0,"recorded_arms":2,"expected_arms":2,
                       "functional_failed_arms":0,"wall_failed_arms":0,"acceptance_policy":policy}]
            content = "".join(json.dumps(frame)+"\n" for frame in frames)
            (root/"series.jsonl").write_text(content)
            launcher.validate_completion(root, 1)
            for invalid in [content[:-1], "".join(json.dumps(frame)+"\n" for frame in frames[:-1]), content+json.dumps({"kind":"arm"})+"\n"]:
                (root/"series.jsonl").write_text(invalid)
                with self.assertRaises(ValueError):
                    launcher.validate_completion(root, 1)

            # A forged successful summary cannot hide a slow or invalid arm.
            for invalid in [None, 0, True, 1.0, "1", 60000000001, 60435449489, 65493688123]:
                frames[2]["receipt"]["build_elapsed_nanos"] = invalid
                (root/"series.jsonl").write_text("".join(json.dumps(frame)+"\n" for frame in frames))
                with self.assertRaises(ValueError):
                    launcher.validate_completion(root, 1)

    def test_persistent_admission_rejects_tmpfs_and_symlink_alias(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as root:
            with self.assertRaises(ValueError):
                launcher.directory(root, True)
            alias = Path(root) / "alias"
            alias.symlink_to(root, target_is_directory=True)
            with self.assertRaises(ValueError):
                launcher.directory(str(alias), False)
            self.assertEqual(launcher.directory(root, False), root)

    def test_private_report_never_overwrites_and_rejects_oversize_or_duplicate(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root) / "result.json"
            launcher.private_json(path, {"completed":False})
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(FileExistsError):
                launcher.private_json(path, {"completed":True})
            self.assertEqual(launcher.read_json(path), {"completed":False})
            with self.assertRaises(ValueError):
                launcher.read_json(path, 1)
            other = Path(root) / "large.json"
            with self.assertRaises(ValueError):
                launcher.private_json(other, {"value":"x"*100}, 10)
            self.assertFalse(other.exists())
            other.write_text('{"a":1,"a":2}')
            with self.assertRaises(ValueError):
                launcher.read_json(other)

    def test_low_capacity_rejects_before_child_or_report_creation(self):
        roots = {key:"/persistent" for key in ["assets","data","backup","reports","target","temporary"]}
        with patch.object(launcher, "directory", side_effect=lambda path, _:path), \
             patch.object(launcher.capacity_guard, "prepare_policy", return_value=object()), \
             patch.object(launcher.capacity_guard, "available_bytes", return_value=launcher.MINIMUM-1), \
             patch.object(launcher.tempfile, "mkdtemp") as create:
            with self.assertRaises(ValueError):
                launcher.admit(roots)
            create.assert_not_called()

    def test_successful_stream_followed_by_failed_cargo_cannot_publish_artifact(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            source = {"source_revision":"a"*40,"source_dirty":False,"source_status_sha256":"b"*64}
            launch = {"source_root":str(launcher.ROOT),"roots":{"target":str(root),"temporary":str(root)}, **source}
            launcher.private_json(root/"launch.json", launch)
            class FailedCargo:
                stdout = io.StringIO("")
                def wait(self): return 19
                def poll(self): return 19
            def command(argv, _limit=1024*1024):
                return b"14.2.0\n" if "-dumpfullversion" in argv else (os.uname().machine+"-linux-gnu\n").encode()
            with patch.object(launcher, "admit"), patch.object(launcher, "source_snapshot", return_value=source), \
                 patch.object(launcher, "bounded_command", side_effect=command), \
                 patch.object(launcher.subprocess, "run"), patch.object(launcher.subprocess, "Popen", return_value=FailedCargo()), \
                 patch.object(launcher.cargo_artifact, "select", return_value={"executable":"/never-started"}):
                with self.assertRaises(ValueError):
                    launcher.build(root)
            self.assertFalse((root/"artifact.json").exists())


if __name__ == "__main__":
    unittest.main()
