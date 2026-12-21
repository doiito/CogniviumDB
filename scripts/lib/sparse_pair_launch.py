"""Offline acceptance launcher, not an inference implementation or certification."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

sys.dont_write_bytecode = True
import capacity_guard
import cargo_artifact
import sparse_pair_acceptance
from file_sha256 import sha256_stream

ROOT = Path(__file__).resolve().parents[2]
MINIMUM = 8 * 1024**3
TEST = "workload::sparse_pair::entry::real_offline_sparse_paired_rebuild"


class Rejection(ValueError):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def validate_build_environment(environment):
    for key in environment:
        if key in {"RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "CARGO_BUILD_RUSTFLAGS", "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER"} or key.startswith("CARGO_PROFILE_") or (key.startswith("CARGO_TARGET_") and key.endswith("_RUSTFLAGS")):
            raise Rejection("SPARSE_PAIR_BUILD_OVERRIDE")


def bounded_command(argv, limit=1024 * 1024):
    child = subprocess.Popen(argv, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        value = child.stdout.read(limit + 1)
        if len(value) > limit:
            raise ValueError("command evidence exceeds its limit")
        if child.wait() != 0:
            raise ValueError("evidence command failed")
        return value
    finally:
        child.stdout.close()
        if child.poll() is None:
            child.kill()
        child.wait()


def source_snapshot():
    for argv in [["git", "diff", "--quiet"], ["git", "diff", "--cached", "--quiet"]]:
        if subprocess.run(argv, cwd=ROOT, check=False).returncode != 0:
            raise ValueError("tracked source must be committed before acceptance")
    revision = bounded_command(["git", "rev-parse", "HEAD"], 80).decode().strip()
    if len(revision) not in (40, 64) or any(char not in "0123456789abcdef" for char in revision):
        raise ValueError("source revision is invalid")
    status = bounded_command(["git", "status", "--porcelain", "-z", "--untracked-files=normal"])
    return {"source_revision": revision, "source_dirty": bool(status),
            "source_status_sha256": hashlib.sha256(status).hexdigest()}


def directory(name, persistent):
    path = Path(name)
    if not path.is_absolute() or len(str(path)) > 4096 or any(ord(c) < 32 for c in str(path)):
        raise ValueError("explicit absolute directory required")
    if path.resolve(strict=True) != path or not path.is_dir():
        raise ValueError("canonical existing directory required")
    if persistent:
        filesystem = bounded_command(["stat", "-f", "-c", "%T", str(path)], 128).decode().strip()
        if filesystem in {"tmpfs", "ramfs"} or path.is_relative_to("/tmp") or path.is_relative_to("/dev/shm"):
            raise Rejection("SPARSE_PAIR_VOLATILE")
    return str(path)


def admit(roots):
    if set(roots) != {"assets", "data", "backup", "reports", "target", "temporary"}:
        raise ValueError("invalid root set")
    checked = {key: directory(value, key not in {"target", "temporary"}) for key, value in roots.items()}
    policy = capacity_guard.prepare_policy(list(checked.values()), MINIMUM, 1.0, 2.0)
    if capacity_guard.available_bytes(policy) < MINIMUM:
        raise Rejection("SPARSE_PAIR_CAPACITY")
    return policy


def private_json(path, value, limit=64 * 1024):
    data = (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()
    if len(data) > limit:
        raise ValueError("evidence file exceeds its bound")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as output:
        output.write(data)
        output.flush()
        os.fsync(output.fileno())
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_json(path, limit=64 * 1024):
    if not path.is_file() or path.is_symlink():
        raise ValueError("regular evidence file required")
    with path.open("rb") as source:
        data = source.read(limit + 1)
    if not data or len(data) > limit:
        raise ValueError("evidence file exceeds its bound")
    return json.loads(data, object_pairs_hook=cargo_artifact.unique_object)


def build(run_root):
    launch = read_json(run_root / "launch.json")
    admit(launch["roots"])
    if launch["source_root"] != str(ROOT) or any(launch[key] != value for key, value in source_snapshot().items()):
        raise ValueError("source changed before build")
    environment = os.environ.copy()
    validate_build_environment(environment)
    environment.update({"COGNIVIUM_BUILD_REVISION": launch["source_revision"],
                        "COGNIVIUM_BUILD_DIRTY": str(launch["source_dirty"]).lower(),
                        "CARGO_TARGET_DIR": launch["roots"]["target"],
                        "TMPDIR": launch["roots"]["temporary"], "CARGO_INCREMENTAL": "0"})
    gcc = Path("/usr/local/gcc-14.2.0/bin")
    for key, tool in [("CC", "gcc"), ("CXX", "g++"), ("AR", "gcc-ar"), ("RANLIB", "gcc-ranlib")]:
        if not (gcc / tool).is_file():
            raise ValueError("pinned GCC toolchain is absent")
        environment[key] = str(gcc / tool)
    if bounded_command([str(gcc / "gcc"), "-dumpfullversion"], 128).strip() != b"14.2.0":
        raise ValueError("native GCC version mismatch")
    machine = os.uname().machine
    if machine not in {"x86_64", "aarch64"} or not bounded_command([str(gcc / "gcc"), "-dumpmachine"], 128).decode().startswith(machine + "-"):
        raise ValueError("native GCC architecture mismatch")
    environment["CARGO_TARGET_" + machine.upper() + "_UNKNOWN_LINUX_GNU_LINKER"] = str(gcc / "gcc")
    subprocess.run(["bash", "scripts/check-rust-toolchain.sh"], cwd=ROOT, env=environment, check=True)
    argv = ["cargo", "test", "--no-run", "--locked", "--offline", "-p", "cogniviumdb",
            "--bin", "cognivium-soak", "--profile", "production", "--all-features", "-j", "2",
            "--target", machine + "-unknown-linux-gnu",
            "--message-format=json-render-diagnostics"]
    child = subprocess.Popen(argv, cwd=ROOT, env=environment, stdout=subprocess.PIPE, text=True)
    try:
        selected = cargo_artifact.select(child.stdout, "cognivium-soak", "bin-test", detailed=True)
        if child.wait() != 0:
            raise ValueError("Cargo failed after emitting artifact evidence")
    finally:
        child.stdout.close()
        if child.poll() is None:
            child.kill()
        child.wait()
    if any(launch[key] != value for key, value in source_snapshot().items()):
        raise ValueError("source changed while building")
    if selected["manifest_path"] != str(ROOT / "Cargo.toml") or selected["opt_level"] != "3" or selected["debug_assertions"] or not selected["overflow_checks"] or not selected["test"]:
        raise ValueError("production test profile differs from the admitted contract")
    with open(selected["executable"], "rb") as executable:
        digest = sha256_stream(executable).hexdigest()
    private_json(run_root / "artifact.json", {
        "schema_version": 1, "requested_profile": "production", "selected": selected,
        "executable_sha256": digest,
        **{key: launch[key] for key in ["source_revision", "source_dirty", "source_status_sha256"]},
    })


def validate_completion(run_root, pairs):
    result = read_json(run_root / "entry-result.json")
    if result.get("schema_version") != 1 or result.get("completed") is not True or result.get("error_code") is not None or result.get("production_certified") is not False:
        raise ValueError("Rust entry did not publish a successful completion")
    total, frames, last = 0, 0, None
    with (run_root / "series.jsonl").open("rb") as source:
        while True:
            line = source.readline(128 * 1024 + 1)
            if not line:
                break
            total += len(line)
            if len(line) > 128 * 1024 or total > 16 * 1024 * 1024 or not line.endswith(b"\n"):
                raise ValueError("incomplete or oversized series evidence")
            if last is not None and last.get("kind") == "summary":
                raise ValueError("data after final summary")
            frame = json.loads(line, object_pairs_hook=cargo_artifact.unique_object)
            expected = "receipt_journal" if frames == 0 else "provenance" if frames == 1 else "arm" if frames < 2 + pairs * 2 else "summary"
            if not isinstance(frame, dict) or frame.get("kind") != expected:
                raise ValueError("series evidence is incomplete or out of order")
            sparse_pair_acceptance.validate_frame(frame)
            frames += 1
            last = frame
    if frames != pairs * 2 + 3 or last.get("kind") != "summary" or last.get("all_passed") is not True or last.get("complete") is not True or last.get("failed_arms") != 0 or last.get("recorded_arms") != pairs * 2 or last.get("expected_arms") != pairs * 2:
        raise ValueError("complete paired summary is absent")


def main():
    if len(sys.argv) == 3 and sys.argv[1] == "--build":
        build(Path(directory(sys.argv[2], True)))
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["pilot", "formal"])
    parser.add_argument("pairs", type=int)
    for key in ["assets", "data", "backup", "reports", "target", "temporary"]:
        parser.add_argument("--" + key, required=True)
    args = parser.parse_args()
    if args.pairs not in (range(1, 5) if args.mode == "pilot" else range(30, 129)):
        raise ValueError("pilot requires 1..4 pairs; formal requires 30..128")
    roots = {key: getattr(args, key) for key in ["assets", "data", "backup", "reports", "target", "temporary"]}
    validate_build_environment(os.environ)
    policy = admit(roots)  # No report, model copy or compiler before this gate.
    source_snapshot()  # Reject dirty tracked source before creating a run.
    run_root = Path(tempfile.mkdtemp(prefix="sparse-pair-", dir=roots["reports"]))
    private_json(run_root / "created.json", {"schema_version": 1, "state": "setup", "production_certified": False})
    launch = {"schema_version": 1, "mode": args.mode, "pairs": args.pairs,
              "source_root": str(ROOT), "run_root": str(run_root), "roots": roots, **source_snapshot()}
    private_json(run_root / "launch.json", launch)
    print("paired report directory: " + str(run_root), flush=True)
    status = capacity_guard.run(policy, [sys.executable, str(Path(__file__).resolve()), "--build", str(run_root)])
    if status == 0:
        artifact = read_json(run_root / "artifact.json")
        os.environ.update({"COGNIVIUM_SPARSE_PAIR_RUN": str(run_root),
                           "COGNIVIUM_SPARSE_TEST_ASSETS": roots["assets"],
                           "COGNIVIUM_SPARSE_TEST_ROOT": roots["data"],
                           "ORT_DISABLE_TELEMETRY": "1", "TMPDIR": roots["temporary"]})
        status = capacity_guard.run(policy, [artifact["selected"]["executable"], "--ignored", "--exact", TEST,
                                            "--test-threads=1", "--nocapture"])
        if status == 0:
            validate_completion(run_root, args.pairs)
    private_json(run_root / "launcher-result.json", {"schema_version": 1, "exit_code": status,
                                                      "production_certified": False})
    return status


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, TypeError, KeyError, OSError, subprocess.SubprocessError) as error:
        print("paired launcher rejected: " + getattr(error, "code", type(error).__name__), file=sys.stderr)
        sys.exit(2)
