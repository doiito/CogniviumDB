"""Bind a mutable Cargo cache to one canonical Cargo workspace before build."""
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile

sys.dont_write_bytecode = True
from cargo_artifact import unique_object

FORMAT = "cognivium.cargo-target-owner.v1"
MARKER = "cognivium-worktree-owner.txt"
MAX_MARKER = 8192
MAX_CLAIM = 32768
MAX_METADATA = 16 * 1024 * 1024


def arguments(options):
    """Only metadata selection options, plus the compile CLI target override."""
    metadata = []
    override = None
    manifest_seen = False
    iterator = iter(options)
    for arg in iterator:
        if arg == "--":
            break
        key, equal, value = arg.partition("=")
        if key not in {"--manifest-path", "--config", "--target-dir"}:
            continue
        if not equal:
            value = next(iterator, None)
        if not value:
            raise ValueError("missing Cargo selection option value")
        if key == "--target-dir":
            if override is not None:
                raise ValueError("repeated target-dir is ambiguous")
            override = value
        else:
            if key == "--manifest-path":
                if manifest_seen:
                    raise ValueError("repeated manifest-path is ambiguous")
                manifest_seen = True
            metadata.extend([key, value])
    return metadata, override


def metadata(options):
    selected, override = arguments(options)
    with tempfile.TemporaryFile() as output, tempfile.TemporaryFile() as errors:
        result = subprocess.run(["cargo", "metadata", "--locked", "--offline", "--no-deps",
                                 "--format-version=1", *selected], stdout=output, stderr=errors,
                                check=False)
        if result.returncode:
            errors.seek(0)
            raise ValueError("Cargo metadata failed: " + errors.read(4096).decode(errors="replace"))
        if output.tell() > MAX_METADATA:
            raise ValueError("Cargo metadata exceeds ownership limit")
        output.seek(0)
        value = json.load(output, object_pairs_hook=unique_object)
    workspace = canonical(value["workspace_root"], must_exist=True)
    target = canonical(override if override is not None else value["target_directory"])
    if not workspace.is_dir():
        raise ValueError("Cargo workspace root is not a directory")
    return workspace, target


def canonical(value, must_exist=False):
    if not isinstance(value, str) or not value or any(c in value for c in "\n\r\0"):
        raise ValueError("invalid ownership path")
    return Path(value).resolve(strict=must_exist)


def cache_present(target):
    # Cargo profiles occur at the top level or below a target triple. This also
    # refuses adopting caches nested in an otherwise unbound target directory.
    level = [target]
    for _ in range(3):
        following = []
        for directory in level:
            for name in [".rustc_info.json", ".fingerprint", ".cargo-lock"]:
                if (directory / name).exists() or (directory / name).is_symlink():
                    return True
            for entry in directory.iterdir():
                if entry.is_dir() and not entry.is_symlink():
                    following.append(entry)
        level = following
    return False


def identity(info):
    # Publishing with link/no-replace and removing our temporary name changes
    # ctime on the shared inode, even though its contents are already complete.
    # Bind/verify authenticate the actual bytes against the root and SHA below;
    # alias, size and data modification changes must still fail this read.
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns


def regular_bytes(path, limit):
    before = path.lstat()
    if not stat.S_ISREG(before.st_mode) or before.st_size > limit:
        raise ValueError("ownership evidence is not a bounded regular file")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        opened = os.fstat(stream.fileno())
        if identity(before) != identity(opened):
            raise ValueError("ownership evidence changed before read")
        data = stream.read(limit + 1)
        if len(data) > limit or identity(os.fstat(stream.fileno())) != identity(opened):
            raise ValueError("ownership evidence changed during read")
    if identity(path.lstat()) != identity(opened):
        raise ValueError("ownership evidence alias changed")
    return data


def bind(workspace, target):
    workspace = canonical(str(workspace), must_exist=True)
    target = canonical(str(target))
    expected = (str(workspace) + "\n").encode()
    if len(expected) > MAX_MARKER:
        raise ValueError("workspace ownership path is too long")
    target.mkdir(parents=True, exist_ok=True)
    marker = target / MARKER
    if not marker.exists() and not marker.is_symlink():
        if cache_present(target) and not marker.exists() and not marker.is_symlink():
            raise ValueError("unowned Cargo cache: choose a fresh CARGO_TARGET_DIR; no adoption or cleanup")
        fd, temporary = tempfile.mkstemp(prefix=".cargo-owner-", dir=target)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(expected)
            try:
                os.link(temporary, marker, follow_symlinks=False)
            except FileExistsError:
                pass
        finally:
            Path(temporary).unlink()
    actual = regular_bytes(marker, MAX_MARKER)
    if actual != expected:
        raise ValueError("Cargo target belongs to another workspace; use an isolated CARGO_TARGET_DIR")
    return {"format": FORMAT, "workspace_root": str(workspace), "target_directory": str(target),
            "marker_sha256": hashlib.sha256(actual).hexdigest()}


def verify(claim):
    if not isinstance(claim, dict) or set(claim) != {"format", "workspace_root", "target_directory", "marker_sha256"}:
        raise ValueError("invalid Cargo ownership claim")
    if claim["format"] != FORMAT:
        raise ValueError("unsupported Cargo ownership format")
    workspace = canonical(claim["workspace_root"], must_exist=True)
    target = canonical(claim["target_directory"], must_exist=True)
    if not workspace.is_dir() or not target.is_dir():
        raise ValueError("ownership root or target is not a directory")
    if str(workspace) != claim["workspace_root"] or str(target) != claim["target_directory"]:
        raise ValueError("ownership paths are not canonical")
    actual = regular_bytes(target / MARKER, MAX_MARKER)
    if actual != (str(workspace) + "\n").encode() or hashlib.sha256(actual).hexdigest() != claim["marker_sha256"]:
        raise ValueError("Cargo source ownership changed")
    return claim


def encoded(claim):
    return (json.dumps(claim, sort_keys=True, separators=(",", ":")) + "\n").encode()


def sidecar(report):
    return Path(str(report) + ".owner.json")


def read_claim(path):
    data = regular_bytes(path, MAX_CLAIM)
    claim = json.loads(data, object_pairs_hook=unique_object)
    verify(claim)
    return claim, hashlib.sha256(data).hexdigest()


def main():
    mode, *args = sys.argv[1:]
    if mode == "prepare":
        report, delimiter, *options = args
        if delimiter != "--":
            raise ValueError("Cargo options need a delimiter")
        workspace, target = metadata(options)
        claim = bind(workspace, target)
        if report:
            with sidecar(report).open("xb") as stream:
                stream.write(encoded(claim))
        print(encoded(claim).decode().strip())
    elif mode == "verify" and len(args) == 2:
        value, report = args
        if len(value.encode()) > MAX_CLAIM:
            raise ValueError("ownership claim is too large")
        claim = verify(json.loads(value, object_pairs_hook=unique_object))
        if report and regular_bytes(sidecar(report), MAX_CLAIM) != encoded(claim):
            raise ValueError("ownership sidecar changed during build")
    else:
        raise ValueError("invalid Cargo ownership operation")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, TypeError, KeyError, OSError, RecursionError) as error:
        print(f"cargo target ownership failed: {type(error).__name__}: {error}", file=sys.stderr)
        sys.exit(1)
