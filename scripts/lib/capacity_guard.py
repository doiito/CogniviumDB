"""Linux acceptance-only free-space guard; never deletes files or runs a shell."""

import argparse
from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import time


@dataclass(frozen=True)
class Volume:
    path: Path
    device: int


@dataclass(frozen=True)
class Policy:
    volumes: tuple
    minimum_bytes: int = 8 * 1024**3
    interval: float = 1.0
    grace: float = 2.0

    def __post_init__(self):
        if not 1 <= len(self.volumes) <= 8:
            raise ValueError("one to eight directories required")
        if type(self.minimum_bytes) is not int or not 0 < self.minimum_bytes < 2**63:
            raise ValueError("minimum bytes must be a positive signed 64-bit integer")
        for value in (self.interval, self.grace):
            if not math.isfinite(value) or not 0.1 <= value <= 10:
                raise ValueError("interval and grace must be finite, between 0.1 and 10 seconds")


def prepare_policy(paths, minimum_bytes, interval, grace):
    if sys.platform != "linux" or not hasattr(os, "WNOWAIT"):
        raise ValueError("Linux waitid/WNOWAIT process ownership is required")
    if not 1 <= len(paths) <= 8:
        raise ValueError("one to eight directories required")
    volumes = []
    for name in paths:
        path = Path(name).resolve(strict=True)
        if not path.is_dir():
            raise ValueError("capacity targets must be existing directories")
        volumes.append(Volume(path, path.stat().st_dev))
    return Policy(tuple(volumes), minimum_bytes, interval, grace)


def _limiting_volume(policy):
    samples = []
    for ordinal, volume in enumerate(policy.volumes, start=1):
        if volume.path.stat().st_dev != volume.device:
            raise OSError("capacity target device changed")
        sample = os.statvfs(volume.path)
        if sample.f_frsize <= 0 or sample.f_bavail < 0:
            raise OSError("invalid available capacity")
        samples.append((sample.f_bavail * sample.f_frsize, ordinal))
    return min(samples)


def available_bytes(policy):
    return _limiting_volume(policy)[0]


def emit_event(event, **fields):
    # Do not log argv, environment variables, paths or application content.
    print(json.dumps({"capacity_guard": 1, "event": event, **fields},
                     separators=(",", ":"), sort_keys=True), file=sys.stderr, flush=True)


def _sample(policy, probe):
    if probe is None:
        return _limiting_volume(policy)
    value = probe(policy)
    if type(value) is not int or value < 0:
        raise OSError("invalid capacity probe result")
    return value, None


def _exited(child):
    # Keep the leader unreaped until the last group signal: its PID cannot be reused.
    return os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT) is not None


def _signal_group(child, number):
    try:
        os.killpg(child.pid, number)
    except ProcessLookupError:
        pass


def _dispose(child, terminate, grace):
    try:
        if terminate:
            _signal_group(child, signal.SIGTERM)
            deadline = time.monotonic() + grace
            # A leader exiting does not prove its descendants have exited.
            while time.monotonic() < deadline:
                time.sleep(min(0.05, max(0, deadline - time.monotonic())))
    finally:
        _signal_group(child, signal.SIGKILL)
    return child.wait()


def _exit_status(returncode):
    return returncode if returncode >= 0 else 128 - returncode


def run(policy, command, *, probe=None, emit=emit_event):
    """Run one non-daemonizing command; injected probes are test-only, not CLI flags."""
    if not command:
        raise ValueError("a command is required")
    if signal.getsignal(signal.SIGCHLD) != signal.SIG_DFL:
        raise ValueError("exclusive child reaping requires default SIGCHLD handling")
    previous = {}
    interrupted = []

    def request_stop(number, _frame):
        if not interrupted:
            interrupted.append(number)

    child = None
    child_returncode = None
    lowest = None
    lowest_ordinal = None
    reason = "io_error"
    result = 74
    normal_exit = False
    pid = None
    try:
        for number in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            previous[number] = signal.signal(number, request_stop)
        lowest, lowest_ordinal = _sample(policy, probe)
        emit("preflight", available_bytes=lowest, minimum_bytes=policy.minimum_bytes,
             volumes=len(policy.volumes), limiting_path_ordinal=lowest_ordinal)
        if interrupted:
            reason, result = "signal", 128 + interrupted[0]
        elif lowest < policy.minimum_bytes:
            reason, result = "capacity", 75
        else:
            try:
                child = subprocess.Popen(command, start_new_session=True)
            except FileNotFoundError:
                reason, result = "command_missing", 127
            else:
                pid = child.pid
                emit("started", pid=pid)
                while True:
                    if interrupted:
                        reason, result = "signal", 128 + interrupted[0]
                        break
                    current, ordinal = _sample(policy, probe)
                    if current < lowest:
                        lowest, lowest_ordinal = current, ordinal
                    if lowest < policy.minimum_bytes:
                        reason, result = "capacity", 75
                        break
                    if _exited(child):
                        reason, normal_exit = "command_exit", True
                        break
                    time.sleep(policy.interval)
    except OSError:
        # Includes probe, spawn and logging failures. Cleanup must still happen.
        reason, result = "io_error", 74
    finally:
        try:
            if child is not None:
                child_returncode = _dispose(child, not normal_exit, policy.grace)
                if normal_exit:
                    result = _exit_status(child_returncode)
        finally:
            for number, handler in previous.items():
                signal.signal(number, handler)
    if interrupted:
        reason, result, normal_exit = "signal", 128 + interrupted[0], False
    event = "finished" if normal_exit else ("stopped" if pid is not None else "refused")
    try:
        emit(event, pid=pid, reason=reason, exit_code=result,
             child_returncode=child_returncode, minimum_available_bytes=lowest,
             minimum_available_path_ordinal=lowest_ordinal)
    except OSError:
        return 74
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--path", action="append", required=True)
    parser.add_argument("--min-free-bytes", type=int, default=8 * 1024**3)
    parser.add_argument("--interval-seconds", type=float, default=1.0)
    parser.add_argument("--term-grace-seconds", type=float, default=2.0)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("a command is required after --")
    try:
        policy = prepare_policy(args.path, args.min_free_bytes,
                                args.interval_seconds, args.term_grace_seconds)
    except (ValueError, OSError) as error:
        parser.error("capacity policy rejected: " + type(error).__name__)
    try:
        return run(policy, command)
    except ValueError:
        parser.error("capacity guard requires exclusive main-thread child ownership")


if __name__ == "__main__":
    sys.exit(main())
