#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import json
import os
import shutil
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
LIB = ROOT / "scripts" / "lib"
sys.path.insert(0, str(LIB))
SPEC = importlib.util.spec_from_file_location(
    "allocator_correctness_test", LIB / "allocator_correctness.py"
)
assert SPEC is not None and SPEC.loader is not None
CORRECTNESS = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CORRECTNESS)
import sealed_artifacts as SEALED  # noqa: E402


class AllocatorCorrectnessTest(unittest.TestCase):
    tree = "a" * 40

    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools"
        parent.mkdir(parents=True, exist_ok=True)
        self.temporary = Path(
            tempfile.mkdtemp(prefix="allocator-correctness.", dir=parent)
        ).resolve()
        self.system = self.bundle("system", CORRECTNESS.SYSTEM_IDENTITY)
        self.mimalloc = self.bundle("mimalloc", CORRECTNESS.MIMALLOC_IDENTITY)

    def tearDown(self) -> None:
        if self.temporary.exists():
            for path in [self.temporary, *self.temporary.rglob("*")]:
                if path.exists() and not path.is_symlink():
                    try:
                        os.chmod(path, 0o700 if path.is_dir() else 0o600)
                    except OSError:
                        pass
            shutil.rmtree(self.temporary)

    def bundle(self, name: str, identity: str, *, v2: bool = True) -> Path:
        inputs = self.temporary / f"{name}-inputs"
        inputs.mkdir()
        artifacts = []
        for logical in ("cogniviumd", "cognivium-mcp"):
            path = inputs / logical
            path.write_text(
                "#!/usr/bin/env bash\n"
                'if [[ "${1:-}" == --allocator-build-info && $# == 1 ]]; then\n'
                f"  printf '%s\\n' '{identity}'\n"
                "  exit 0\n"
                "fi\n"
                "exit 0\n",
                encoding="utf-8",
            )
            path.chmod(0o700)
            artifacts.append(f"{logical}={path}")
        output = self.temporary / f"{name}-sealed"
        SEALED.seal(
            str(output),
            self.tree,
            artifacts,
            require_allocator_build_identity=v2,
        )
        return output

    def candidate(self, arm: str) -> dict:
        root = self.system if arm == "system" else self.mimalloc
        return CORRECTNESS.candidate(str(root), self.tree, arm)

    def receipt(self, arm: str, stage: str) -> str:
        candidate = self.candidate(arm)
        lines = []
        for name in CORRECTNESS.RECEIPT_NAMES[stage]:
            artifact = candidate["artifacts"][name]
            lines.append(
                "SEALED ARTIFACT CONSUMED: "
                f"name={name} sha256={artifact['sha256']} "
                f"allocator={artifact['allocator_build_identity']} path={artifact['path']}"
            )
        return "\n".join(lines) + "\n"

    def staging(self, output_name: str = "evidence") -> tuple[Path, Path]:
        output = self.temporary / output_name
        staging = Path(
            tempfile.mkdtemp(prefix=f".{output.name}.staging.", dir=output.parent)
        ).resolve()
        for arm in CORRECTNESS.ARMS:
            arm_root = staging / arm
            arm_root.mkdir()
            for stage in CORRECTNESS.STAGES:
                command = CORRECTNESS.stage_command(
                    stage,
                    backup=self.temporary / arm / "portable-backup",
                )
                status = {
                    "schema": CORRECTNESS.STATUS_SCHEMA,
                    "arm": arm,
                    "stage": stage,
                    "command": command,
                    "started_at": "2026-11-02T00:00:00.000000Z",
                    "ended_at": "2026-11-02T00:00:01.000000Z",
                    "duration_ns": 1_000_000_000,
                    "exit_code": 0,
                    "timed_out": False,
                    "output_limited": False,
                }
                (arm_root / f"{stage}.status.json").write_bytes(
                    CORRECTNESS.canonical_json(status)
                )
                (arm_root / f"{stage}.stdout").write_text(
                    CORRECTNESS.PASS_LINES[stage] + " fixture\n", encoding="utf-8"
                )
                (arm_root / f"{stage}.stderr").write_text(
                    self.receipt(arm, stage), encoding="utf-8"
                )
            (arm_root / "crash-recovery.oracle.json").write_bytes(
                CORRECTNESS.canonical_json(CORRECTNESS.expected_oracle())
            )
        return staging, output

    def finalize(self, staging: Path, output: Path) -> dict:
        with mock.patch.object(CORRECTNESS, "clean_tree"):
            return CORRECTNESS.finalize(
                system_root=str(self.system),
                mimalloc_root=str(self.mimalloc),
                source_tree=self.tree,
                staging=str(staging),
                output=str(output),
            )

    def test_pair_finalizes_and_verifies_offline_and_live(self) -> None:
        staging, output = self.staging()
        result = self.finalize(staging, output)
        self.assertEqual(["system", "mimalloc"], result["allocator_families"])
        self.assertEqual(result, CORRECTNESS.verify(str(output)))
        self.assertEqual(result, CORRECTNESS.verify(str(output), live_candidates=True))
        self.assertEqual(0o555, stat.S_IMODE(output.stat().st_mode))
        self.assertEqual(0o444, stat.S_IMODE((output / "manifest.json").stat().st_mode))

    def test_v1_wrong_family_alias_and_shared_root_are_rejected(self) -> None:
        legacy = self.bundle("legacy", CORRECTNESS.SYSTEM_IDENTITY, v2=False)
        with self.assertRaisesRegex(CORRECTNESS.CorrectnessError, "not sealed v2"):
            CORRECTNESS.candidate(str(legacy), self.tree, "system")
        with self.assertRaisesRegex(
            CORRECTNESS.CorrectnessError, "allocator identity differs"
        ):
            CORRECTNESS.candidate(str(self.system), self.tree, "mimalloc")
        with self.assertRaisesRegex(CORRECTNESS.CorrectnessError, "roots must differ"):
            CORRECTNESS.candidates(str(self.system), str(self.system), self.tree)

    def test_receipt_missing_duplicate_extra_and_wrong_digest_are_rejected(
        self,
    ) -> None:
        mutations = {
            "missing": "",
            "duplicate": self.receipt("system", "daemon-e2e") * 2,
            "extra": self.receipt("system", "daemon-e2e")
            + self.receipt("system", "mcp-e2e").splitlines()[1]
            + "\n",
            "wrong": self.receipt("system", "daemon-e2e").replace(
                self.candidate("system")["artifacts"]["cogniviumd"]["sha256"],
                "0" * 64,
            ),
        }
        for label, text in mutations.items():
            with self.subTest(label=label):
                staging, output = self.staging(f"receipts-{label}")
                (staging / "system/daemon-e2e.stderr").write_text(
                    text, encoding="utf-8"
                )
                with self.assertRaises(CORRECTNESS.CorrectnessError):
                    self.finalize(staging, output)

    def test_failed_stage_pass_line_and_oracle_difference_are_rejected(self) -> None:
        staging, output = self.staging("failed")
        status_path = staging / "system/daemon-e2e.status.json"
        status = json.loads(status_path.read_text(encoding="utf-8"))
        status["exit_code"] = 1
        status_path.write_bytes(CORRECTNESS.canonical_json(status))
        with self.assertRaisesRegex(CORRECTNESS.CorrectnessError, "did not exit"):
            self.finalize(staging, output)

        staging, output = self.staging("pass-line")
        (staging / "system/daemon-e2e.stdout").write_text(
            "not a pass\n", encoding="utf-8"
        )
        with self.assertRaisesRegex(CORRECTNESS.CorrectnessError, "PASS line"):
            self.finalize(staging, output)

        staging, output = self.staging("oracle")
        oracle_path = staging / "mimalloc/crash-recovery.oracle.json"
        oracle = CORRECTNESS.expected_oracle()
        oracle["checkpoint_head"] = 18
        oracle_path.write_bytes(CORRECTNESS.canonical_json(oracle))
        with self.assertRaisesRegex(CORRECTNESS.CorrectnessError, "oracle differs"):
            self.finalize(staging, output)

    def test_published_unknown_tampered_missing_and_mode_drift_are_rejected(
        self,
    ) -> None:
        staging, output = self.staging("tamper")
        self.finalize(staging, output)
        os.chmod(output, 0o755)
        extra = output / "unknown"
        extra.write_text("extra", encoding="utf-8")
        extra.chmod(0o444)
        output.chmod(0o555)
        with self.assertRaisesRegex(CORRECTNESS.CorrectnessError, "missing or extra"):
            CORRECTNESS.verify(str(output))

        output.chmod(0o755)
        extra.unlink()
        status = output / "system/daemon-e2e.stdout"
        status.chmod(0o644)
        status.write_text("changed\n", encoding="utf-8")
        status.chmod(0o444)
        output.chmod(0o555)
        with self.assertRaisesRegex(CORRECTNESS.CorrectnessError, "digest differs"):
            CORRECTNESS.verify(str(output))

    def test_crash_script_uses_recorded_pid_and_required_recovery_path(self) -> None:
        script = (ROOT / "scripts/test-product-crash-recovery-e2e.sh").read_text(
            encoding="utf-8"
        )
        self.assertIn('kill -KILL "${server_pid}"', script)
        self.assertNotIn("pkill", script)
        self.assertNotIn("killall", script)
        for operation in (
            " verify --data-dir ",
            " checkpoint --data-dir ",
            " backup --data-dir ",
            " verify-backup --directory ",
        ):
            self.assertIn(operation, script)

    def test_portable_consumer_matches_current_daemon_export_contract(self) -> None:
        producer = (ROOT / "scripts/test-e2e.sh").read_text(encoding="utf-8")
        consumer = (ROOT / "scripts/test-portable-backup.sh").read_text(
            encoding="utf-8"
        )
        runner = (ROOT / "scripts/lib/allocator_correctness.py").read_text(
            encoding="utf-8"
        )
        self.assertIn("'\"commit_seq\": 57' 'backup'", producer)
        self.assertIn("'\"format_version\": 6'", producer)
        self.assertIn("'\"commit_seq\": 57' 'immutable backup snapshot'", consumer)
        self.assertIn("'\"format_version\": 6'", consumer)
        self.assertIn("'\"storage_maximum_range_watermark\":57'", consumer)
        self.assertIn(
            'environment["COGNIVIUM_WAL_SEGMENT_BYTES"] = "4096"', runner
        )

    def test_stage_capture_enforces_output_and_wall_clock_limits(self) -> None:
        output_stdout = self.temporary / "bounded.stdout"
        output_stderr = self.temporary / "bounded.stderr"
        with mock.patch.object(CORRECTNESS, "MAX_LOG_BYTES", 8):
            outcome = CORRECTNESS.run_bounded(
                [sys.executable, "-c", "import sys;sys.stdout.write('x'*100000)"],
                dict(os.environ),
                output_stdout,
                output_stderr,
            )
        self.assertTrue(outcome["output_limited"])
        self.assertEqual(8, output_stdout.stat().st_size)

        timeout_stdout = self.temporary / "timeout.stdout"
        timeout_stderr = self.temporary / "timeout.stderr"
        with mock.patch.object(CORRECTNESS, "STAGE_TIMEOUT_SECONDS", 0.01):
            outcome = CORRECTNESS.run_bounded(
                [sys.executable, "-c", "import time;time.sleep(60)"],
                dict(os.environ),
                timeout_stdout,
                timeout_stderr,
            )
        self.assertTrue(outcome["timed_out"])
        self.assertNotEqual(0, outcome["exit_code"])


if __name__ == "__main__":
    unittest.main()
