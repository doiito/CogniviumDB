"""Source ownership and failure contracts for cooperating Cargo gate users."""
import concurrent.futures
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import cargo_target_owner as owner


class CargoTargetOwner(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="cargo-owner-contract-")
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name).resolve()
        self.workspace = self.root / "源码 with spaces"
        self.workspace.mkdir()
        self.target = self.root / "target with spaces"

    def bind(self):
        return owner.bind(self.workspace, self.target)

    def test_new_and_same_owner_reuse_preserve_marker_and_cache(self):
        claim = self.bind()
        marker = self.target / owner.MARKER
        before = marker.stat()
        cache = self.target / "debug/.fingerprint"
        cache.mkdir(parents=True)
        witness = cache / "untouched"
        witness.write_bytes(b"existing cache")
        self.assertEqual(self.bind(), claim)
        self.assertEqual(owner.verify(claim), claim)
        self.assertEqual(marker.stat().st_ino, before.st_ino)
        self.assertEqual(marker.read_bytes(), (str(self.workspace) + "\n").encode())
        self.assertEqual(witness.read_bytes(), b"existing cache")

    def test_foreign_workspace_in_same_git_tree_cannot_retag_cache(self):
        claim = self.bind()
        foreign = self.root / "another independent Cargo workspace"
        foreign.mkdir()
        before = (self.target / owner.MARKER).read_bytes()
        with self.assertRaisesRegex(ValueError, "another workspace"):
            owner.bind(foreign, self.target)
        self.assertEqual((self.target / owner.MARKER).read_bytes(), before)
        self.assertEqual(owner.verify(claim), claim)

    def test_preexisting_unowned_cargo_cache_is_never_adopted_or_removed(self):
        for relative in [".rustc_info.json", "debug/.cargo-lock", "debug/.fingerprint/pkg/state",
                         "aarch64-unknown-linux-musl/release/.fingerprint/pkg/state"]:
            with self.subTest(relative=relative):
                target = self.root / str(len(relative))
                cache = target / relative
                cache.parent.mkdir(parents=True)
                cache.write_bytes(b"old cache")
                with self.assertRaisesRegex(ValueError, "unowned Cargo cache"):
                    owner.bind(self.workspace, target)
                self.assertFalse((target / owner.MARKER).exists())
                self.assertEqual(cache.read_bytes(), b"old cache")

    def test_canonical_aliases_keep_one_workspace_and_target_identity(self):
        claim = self.bind()
        alias = self.root / "alias source"
        alias.symlink_to(self.workspace, target_is_directory=True)
        target_alias = self.root / "alias target"
        target_alias.symlink_to(self.target, target_is_directory=True)
        self.assertEqual(owner.bind(alias / ".." / alias.name, target_alias), claim)

    def test_marker_symlink_fifo_oversize_invalid_bytes_and_wrong_owner_are_rejected(self):
        self.target.mkdir()
        marker = self.target / owner.MARKER
        saved = self.root / "original owner"
        saved.write_bytes((str(self.workspace) + "\n").encode())
        for mode in ["symlink", "fifo", "oversize", "invalid", "wrong"]:
            with self.subTest(mode=mode):
                if mode == "symlink":
                    marker.symlink_to(saved)
                elif mode == "fifo":
                    os.mkfifo(marker)
                else:
                    marker.write_bytes({"oversize": b"x" * (owner.MAX_MARKER + 1),
                                        "invalid": b"\xff\0", "wrong": b"/foreign\n"}[mode])
                with self.assertRaises(ValueError):
                    self.bind()
                marker.unlink()
        self.assertEqual(saved.read_bytes(), (str(self.workspace) + "\n").encode())

    def test_atomic_foreign_claims_have_one_winner_without_overwrite(self):
        foreign = self.root / "foreign"
        foreign.mkdir()
        barrier = threading.Barrier(2)

        def simultaneous_cache_check(_):
            barrier.wait(timeout=10)
            return False

        def attempt(workspace):
            try:
                return owner.bind(workspace, self.target)
            except ValueError as error:
                return str(error)

        with patch.object(owner, "cache_present", simultaneous_cache_check):
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(attempt, [self.workspace, foreign]))
        winners = [x for x in results if isinstance(x, dict)]
        self.assertEqual(len(winners), 1, results)
        self.assertEqual((self.target / owner.MARKER).read_text(), winners[0]["workspace_root"] + "\n")
        self.assertEqual(list(self.target.glob(".cargo-owner-*")), [])
        owner.verify(winners[0])

    def test_same_workspace_concurrent_initial_claims_are_all_usable(self):
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            claims = list(pool.map(lambda _: self.bind(), range(8)))
        self.assertTrue(all(x == claims[0] for x in claims))

    def test_concurrent_owner_can_start_build_before_other_initial_claim_checks_cache(self):
        def winner_begins_build(target):
            (target / owner.MARKER).write_bytes((str(self.workspace) + "\n").encode())
            (target / "debug/.fingerprint").mkdir(parents=True)
            return True

        with patch.object(owner, "cache_present", winner_begins_build):
            claim = self.bind()
        self.assertEqual(owner.verify(claim), claim)

    def test_claim_is_bounded_canonical_and_tied_to_live_marker(self):
        claim = self.bind()
        path = self.root / "report.owner.json"
        path.write_bytes(owner.encoded(claim))
        self.assertEqual(owner.read_claim(path), (claim, hashlib.sha256(path.read_bytes()).hexdigest()))
        for changes in [{"format": "old"}, {"extra": True}, {"marker_sha256": "0" * 64},
                        {"workspace_root": str(self.workspace) + "/."}, {"target_directory": "relative"}]:
            with self.subTest(changes=changes), self.assertRaises((ValueError, OSError)):
                owner.verify(dict(claim, **changes))
        path.write_bytes(b" " * (owner.MAX_CLAIM + 1))
        with self.assertRaisesRegex(ValueError, "bounded regular"):
            owner.read_claim(path)
        (self.target / owner.MARKER).write_text("changed\n")
        with self.assertRaisesRegex(ValueError, "ownership changed"):
            owner.verify(claim)

    def test_duplicate_json_keys_and_sidecar_symlinks_are_rejected(self):
        claim = self.bind()
        path = self.root / "claim"
        path.write_text('{"format":"bad",' + owner.encoded(claim).decode()[1:])
        with self.assertRaises(ValueError):
            owner.read_claim(path)
        link = self.root / "link"
        link.symlink_to(path)
        with self.assertRaises(ValueError):
            owner.read_claim(link)

    def test_selection_options_support_both_forms_and_stop_at_program_arguments(self):
        selected, override = owner.arguments([
            "--features", "test-mode", "--manifest-path=源码/Cargo.toml",
            "--config", 'build.target-dir="config target"', "--config=net.offline=true",
            "--target-dir", "CLI target", "--", "--manifest-path", "ignored"])
        self.assertEqual(selected, ["--manifest-path", "源码/Cargo.toml", "--config",
                                   'build.target-dir="config target"', "--config", "net.offline=true"])
        self.assertEqual(override, "CLI target")
        for options in [["--manifest-path"], ["--config="], ["--target-dir"],
                        ["--target-dir=a", "--target-dir=b"], ["--manifest-path=a", "--manifest-path=b"]]:
            with self.subTest(options=options), self.assertRaises(ValueError):
                owner.arguments(options)

    def test_metadata_respects_canonical_root_config_and_cli_target_override(self):
        calls = []

        def cargo(command, stdout, stderr, check):
            calls.append(command)
            stdout.write(json.dumps({"workspace_root": str(self.workspace),
                                     "target_directory": str(self.root / "config target")}).encode())
            return subprocess.CompletedProcess(command, 0)

        options = ["--manifest-path", "relative/Cargo.toml", "--config=build.target-dir='config target'",
                   "--target-dir", "CLI 目录"]
        with patch.object(owner.subprocess, "run", cargo):
            workspace, target = owner.metadata(options)
        self.assertEqual(workspace, self.workspace)
        self.assertEqual(target, Path("CLI 目录").resolve())
        self.assertEqual(calls, [["cargo", "metadata", "--locked", "--offline", "--no-deps",
                                 "--format-version=1", "--manifest-path", "relative/Cargo.toml",
                                 "--config", "build.target-dir='config target'"]])

    def test_failed_or_oversized_metadata_never_binds_cache(self):
        for mode in ["failure", "oversized", "duplicate", "file-root"]:
            with self.subTest(mode=mode):
                def cargo(command, stdout, stderr, check):
                    stderr.write(b"actual metadata failure")
                    if mode == "oversized":
                        stdout.write(b" " * 129)
                    elif mode == "duplicate":
                        stdout.write(b'{"workspace_root":"a","workspace_root":"b"}')
                    elif mode == "file-root":
                        source = self.root / "file"
                        source.write_text("not a workspace directory")
                        stdout.write(json.dumps({"workspace_root": str(source), "target_directory": str(self.target)}).encode())
                    return subprocess.CompletedProcess(command, 7 if mode == "failure" else 0)
                with patch.object(owner, "MAX_METADATA", 128 if mode == "oversized" else 16 * 1024 * 1024), patch.object(owner.subprocess, "run", cargo):
                    with self.assertRaises(ValueError):
                        owner.metadata([])
                self.assertFalse(self.target.exists())


if __name__ == "__main__":
    unittest.main()
