#!/usr/bin/env python3
"""No disk filling or compiler required; real owned process trees exercise cleanup."""

import errno
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import capacity_guard as guard  # noqa: E402

SCRIPT = str(Path(guard.__file__).resolve())
TREE = """
import os, signal, subprocess, sys, time
from pathlib import Path
root = Path(sys.argv[1])
signal.signal(signal.SIGTERM, signal.SIG_IGN)
grandchild = '''
import os, signal, sys, time
from pathlib import Path
signal.signal(signal.SIGTERM, signal.SIG_IGN)
Path(sys.argv[1]).write_text(str(os.getpid()))
time.sleep(60)
'''
subprocess.Popen([sys.executable, '-c', grandchild, str(root / 'grandchild')])
deadline = time.monotonic() + 5
while not (root / 'grandchild').exists():
    if time.monotonic() > deadline:
        sys.exit(91)
    time.sleep(.01)
(root / 'ready').write_text(str(os.getpid()))
if sys.argv[2] == 'exit':
    sys.exit(23)
time.sleep(60)
"""


def wait_for_file(path):
    deadline = time.monotonic() + 8
    while not path.exists():
        if time.monotonic() >= deadline:
            raise AssertionError("child did not become ready")
        time.sleep(0.02)


def running(pid):
    try:
        # A killed grandchild may await its init/subreaper; zombies cannot write.
        stat = Path(f"/proc/{pid}/stat").read_text()
    except (FileNotFoundError, ProcessLookupError):
        return False
    return stat.rsplit(")", 1)[1].split()[0] not in ("Z", "X")


@unittest.skipUnless(sys.platform == "linux", "Linux ownership contract")
class ProcessObservationTests(unittest.TestCase):
    def test_disappearance_during_proc_stat_read_is_stopped(self):
        for number in (errno.ENOENT, errno.ESRCH):
            with self.subTest(errno=number), patch.object(
                    Path, "read_text", side_effect=OSError(number, "process exited")):
                self.assertFalse(running(123))

    def test_unexpected_read_failures_are_not_reported_as_stopped(self):
        for number in (errno.EACCES, errno.EPERM, errno.EIO):
            with self.subTest(errno=number), patch.object(
                    Path, "read_text", side_effect=OSError(number, "cannot observe")):
                with self.assertRaises(OSError) as failure:
                    running(123)
                self.assertEqual(failure.exception.errno, number)

    def test_only_terminal_proc_states_are_stopped(self):
        for state in ("R", "S", "D", "T", "I", "Z", "X"):
            with self.subTest(state=state), patch.object(
                    Path, "read_text", return_value=f"123 (name with ) spaces) {state} 1"):
                self.assertEqual(running(123), state not in ("Z", "X"))


@unittest.skipUnless(sys.platform == "linux", "Linux ownership contract")
class CapacityGuardTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="capacity-guard-")
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.policy = guard.prepare_policy([self.root], 1024, 0.1, 0.1)
        self.events = []

    def emit(self, name, **fields):
        self.events.append({"event": name, **fields})

    def run_guard(self, code, *, probe=lambda _policy: 1024, args=()):
        return guard.run(self.policy, [sys.executable, "-c", code, *args],
                         probe=probe, emit=self.emit)

    def cli(self, *options, code="pass", args=()):
        return [sys.executable, SCRIPT, "--path", str(self.root),
                "--min-free-bytes", "1", "--interval-seconds", "0.1",
                "--term-grace-seconds", "0.1", *options, "--",
                sys.executable, "-c", code, *args]

    def assert_tree_stopped(self):
        leader = int((self.root / "ready").read_text())
        grandchild = int((self.root / "grandchild").read_text())
        deadline = time.monotonic() + 3
        while running(grandchild) and time.monotonic() < deadline:
            time.sleep(0.02)
        self.assertFalse(running(leader))
        self.assertFalse(running(grandchild))
        self.assertFalse(Path(f"/proc/{leader}").exists(), "leader must be reaped")

    def test_insufficient_capacity_never_spawns(self):
        with patch.object(guard.subprocess, "Popen") as spawn:
            self.assertEqual(self.run_guard("pass", probe=lambda _: 1023), 75)
            spawn.assert_not_called()
        self.assertEqual(self.events[-1]["event"], "refused")
        self.assertEqual(self.events[-1]["reason"], "capacity")

    def test_exact_boundary_and_nonzero_exit_are_preserved(self):
        self.assertEqual(self.run_guard("pass"), 0)
        self.assertEqual(self.run_guard("raise SystemExit(23)"), 23)
        self.assertEqual(self.events[-1]["child_returncode"], 23)
        self.assertEqual(self.events[-1]["event"], "finished")

    def test_child_signal_exit_is_not_success(self):
        code = "import os, signal; os.kill(os.getpid(), signal.SIGTERM)"
        self.assertEqual(self.run_guard(code), 143)
        self.assertEqual(self.events[-1]["child_returncode"], -signal.SIGTERM)

    def test_missing_command_does_not_fallback(self):
        result = guard.run(self.policy, [str(self.root / "missing")],
                           probe=lambda _: 1024, emit=self.emit)
        self.assertEqual(result, 127)
        self.assertEqual(self.events[-1]["reason"], "command_missing")

    def test_all_devices_and_available_not_reserved_blocks(self):
        second = self.root / "second"
        second.mkdir()
        policy = guard.prepare_policy([self.root, second], 1024, 0.1, 0.1)
        samples = [SimpleNamespace(f_bavail=100, f_frsize=512, f_bfree=9999),
                   SimpleNamespace(f_bavail=1, f_frsize=512, f_bfree=9999)]
        with patch.object(guard.os, "statvfs", side_effect=samples) as statvfs:
            self.assertEqual(guard.available_bytes(policy), 512)
            self.assertEqual(statvfs.call_count, 2)
        changed = guard.Policy((guard.Volume(self.root, -1),), 1024, 0.1, 0.1)
        with self.assertRaises(OSError):
            guard.available_bytes(changed)

    def test_records_first_limiting_path_and_switch_at_capacity_stop(self):
        second = self.root / "second"
        second.mkdir()
        policy = guard.prepare_policy([self.root, second], 1024, 0.1, 0.1)
        samples = [SimpleNamespace(f_frsize=1, f_bavail=value) for value in
                   (2048, 2048, 1800, 1000)]
        with patch.object(guard.os, "statvfs", side_effect=samples):
            result = guard.run(policy, [sys.executable, "-c", "import time; time.sleep(60)"],
                               emit=self.emit)
        self.assertEqual(result, 75)
        self.assertEqual(self.events[0]["limiting_path_ordinal"], 1)
        self.assertEqual(self.events[-1]["minimum_available_bytes"], 1000)
        self.assertEqual(self.events[-1]["minimum_available_path_ordinal"], 2)
        self.assertEqual(self.events[-1]["event"], "stopped")
        self.assertNotIn(str(self.root), json.dumps(self.events))

    def test_success_preserves_earliest_minimum_and_its_path(self):
        second = self.root / "second"
        second.mkdir()
        policy = guard.prepare_policy([self.root, second], 1024, 0.1, 0.1)
        samples = [SimpleNamespace(f_frsize=1, f_bavail=value) for value in
                   (1800, 1024, 1024, 1800, 2500, 2200)]
        with patch.object(guard.os, "statvfs", side_effect=samples), patch.object(
                guard, "_exited", side_effect=[False, True]):
            result = guard.run(policy, [sys.executable, "-c", "pass"], emit=self.emit)
        self.assertEqual(result, 0)
        self.assertEqual(self.events[0]["limiting_path_ordinal"], 2)
        self.assertEqual(self.events[-1]["minimum_available_bytes"], 1024)
        self.assertEqual(self.events[-1]["minimum_available_path_ordinal"], 2)

    def test_invalid_probe_and_probe_failure_never_spawn(self):
        for value in (-1, None, True, 1.5):
            with self.subTest(value=value), patch.object(guard.subprocess, "Popen") as spawn:
                self.assertEqual(self.run_guard("pass", probe=lambda _: value), 74)
                spawn.assert_not_called()

        def broken(_policy):
            raise OSError("simulated statvfs failure")

        with patch.object(guard.subprocess, "Popen") as spawn:
            self.assertEqual(self.run_guard("pass", probe=broken), 74)
            spawn.assert_not_called()

    def test_capacity_drop_kills_owned_descendants_not_unrelated_process(self):
        outsider = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"],
                                    start_new_session=True)
        try:
            def probe(_policy):
                return 0 if (self.root / "ready").exists() else 1024

            self.assertEqual(self.run_guard(TREE, probe=probe, args=(str(self.root), "stay")), 75)
            self.assert_tree_stopped()
            self.assertIsNone(outsider.poll())
            self.assertEqual(self.events[-1]["child_returncode"], -signal.SIGKILL)
            self.assertEqual(self.events[-1]["event"], "stopped")
        finally:
            outsider.kill()
            outsider.wait(timeout=5)

    def test_probe_failure_during_command_cleans_process_group(self):
        def probe(_policy):
            if (self.root / "ready").exists():
                raise OSError("simulated runtime probe failure")
            return 1024

        self.assertEqual(self.run_guard(TREE, probe=probe, args=(str(self.root), "stay")), 74)
        self.assert_tree_stopped()

    def test_exited_leader_remains_owned_until_descendant_cleanup(self):
        self.assertEqual(self.run_guard(TREE, args=(str(self.root), "exit")), 23)
        self.assert_tree_stopped()

    def test_logging_failure_cleans_child_and_restores_handlers(self):
        previous = {number: signal.getsignal(number)
                    for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
        pids = []

        def broken_emit(event, **fields):
            if event == "started":
                pids.append(fields["pid"])
                raise OSError("simulated log device full")
            self.emit(event, **fields)

        result = guard.run(self.policy, [sys.executable, "-c", "import time; time.sleep(60)"],
                           probe=lambda _: 1024, emit=broken_emit)
        self.assertEqual(result, 74)
        self.assertEqual(len(pids), 1)
        self.assertFalse(Path(f"/proc/{pids[0]}").exists())
        for number, handler in previous.items():
            self.assertEqual(signal.getsignal(number), handler)

    def test_real_cli_preserves_argv_and_does_not_log_command(self):
        value = f"private input; $(touch {self.root / 'forbidden'}) with spaces"
        result = subprocess.run(self.cli(code="import sys; print(sys.argv[1])", args=(value,)),
                                capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout, value + "\n")
        self.assertNotIn(value, result.stderr)
        self.assertFalse((self.root / "forbidden").exists())
        events = [json.loads(line) for line in result.stderr.splitlines()]
        self.assertEqual([row["event"] for row in events], ["preflight", "started", "finished"])

    def test_external_signal_stops_guard_and_owned_child(self):
        command = self.cli(code=TREE, args=(str(self.root), "stay"))
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            wait_for_file(self.root / "ready")
            process.send_signal(signal.SIGTERM)
            _, stderr = process.communicate(timeout=8)
            self.assertEqual(process.returncode, 143, stderr)
            self.assert_tree_stopped()
            self.assertEqual(json.loads(stderr.splitlines()[-1])["reason"], "signal")
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGTERM)
                process.communicate(timeout=8)

    def test_cli_rejects_invalid_limits_paths_and_missing_command(self):
        for options in (("--min-free-bytes", "0"), ("--min-free-bytes", str(2**63)),
                        ("--interval-seconds", "nan"), ("--interval-seconds", "0.01"),
                        ("--term-grace-seconds", "inf"), ("--path", str(self.root / "missing"))):
            with self.subTest(options=options):
                result = subprocess.run(self.cli(*options), capture_output=True, text=True, timeout=5)
                self.assertEqual(result.returncode, 2)
        command = [sys.executable, SCRIPT, "--path", str(self.root)]
        result = subprocess.run(command, capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 2)
        with self.assertRaises(ValueError):
            guard.prepare_policy([self.root] * 9, 1, 1, 1)

    def test_terminal_log_failure_does_not_report_success(self):
        def emit(event, **_fields):
            if event == "finished":
                raise OSError("simulated final log failure")

        result = guard.run(self.policy, [sys.executable, "-c", "pass"],
                           probe=lambda _: 1024, emit=emit)
        self.assertEqual(result, 74)

    def test_auto_reaping_is_rejected_before_spawn(self):
        previous = signal.signal(signal.SIGCHLD, signal.SIG_IGN)
        try:
            with patch.object(guard.subprocess, "Popen") as spawn:
                with self.assertRaises(ValueError):
                    self.run_guard("pass")
                spawn.assert_not_called()
        finally:
            signal.signal(signal.SIGCHLD, previous)


if __name__ == "__main__":
    unittest.main()
