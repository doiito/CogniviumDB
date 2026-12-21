"""Same-invocation Cargo executable identities; no inferred program paths."""

import hashlib
import json
import os
from pathlib import Path
import stat
import sys

sys.dont_write_bytecode = True

from cargo_artifact import KINDS, absolute_path, select, unique_object
from cargo_target_owner import read_claim, sidecar
from file_sha256 import sha256_stream

FORMAT = "cognivium.cargo-artifact-bundle.v2"
MAX_CHILDREN = 64
MAX_REPORT_BYTES = 64 * 1024 * 1024
MAX_RECEIPT_BYTES = 2 * 1024 * 1024


def check_report_size(report):
    if report.stat().st_size > MAX_REPORT_BYTES:
        raise ValueError("Cargo report exceeds bundle size limit")


def primary_path(directory):
    path = directory / "primary.path"
    if path.stat().st_size > 1024 * 1024:
        raise ValueError("primary selection exceeds size limit")
    return path.read_text().strip()


def selections(name, kind, children):
    if (
        kind not in KINDS - {"ffi-libraries"}
        or not isinstance(name, str) or not name or len(name) > 128
        or len(children) > MAX_CHILDREN
        or len(set(children)) != len(children)
        or any(not isinstance(x, str) or not x or len(x) > 128 for x in children)
    ):
        raise ValueError("invalid executable role selection")
    result = [("primary", name, kind)] + [("bin:" + x, x, "binary") for x in children]
    if len({(target, role_kind) for _, target, role_kind in result}) != len(result):
        raise ValueError("duplicate executable selection")
    return result


def identity(info):
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def digest(path):
    with path.open("rb") as stream:
        return sha256_stream(stream).hexdigest()


def executable_digest(path):
    initial = path.lstat()
    if not stat.S_ISREG(initial.st_mode) or not initial.st_mode & 0o111:
        raise ValueError("artifact is not a regular executable")
    with path.open("rb") as stream:
        opened = os.fstat(stream.fileno())
        if identity(opened) != identity(initial):
            raise ValueError("artifact changed before hashing")
        value = sha256_stream(stream).hexdigest()
        if identity(os.fstat(stream.fileno())) != identity(opened):
            raise ValueError("artifact changed during hashing")
    if identity(path.lstat()) != identity(opened):
        raise ValueError("artifact alias changed during hashing")
    return value, identity(opened)


def report_details(report, requested):
    check_report_size(report)
    result = []
    for role, name, kind in requested:
        with report.open(encoding="utf-8") as stream:
            details = select(stream, name, kind, detailed=True)
        result.append({"role": role, "target": name, "kind": kind, "details": details})
    primary = result[0]["details"]
    owner = (primary["package_id"], primary["manifest_path"])
    if any((x["details"]["package_id"], x["details"]["manifest_path"]) != owner for x in result):
        raise ValueError("required binaries belong to another package or manifest")
    if len({x["details"]["executable"] for x in result}) != len(result):
        raise ValueError("distinct roles alias the same executable")
    return result


def bind(directory, name, kind, children):
    directory = directory.resolve(strict=True)
    requested = selections(name, kind, children)
    report = directory / "cargo.jsonl"
    check_report_size(report)
    report_hash = digest(report)
    images = report_details(report, requested)
    owner, owner_hash = read_claim(sidecar(report))
    validate_owner(images, owner)
    if primary_path(directory) != images[0]["details"]["executable"]:
        raise ValueError("primary differs from successful build selection")
    for image in images:
        value, observed = executable_digest(Path(image["details"]["executable"]))
        image.update(sha256=value, identity=observed, bytes=observed[2])
    if digest(report) != report_hash:
        raise ValueError("Cargo report changed during binding")
    if read_claim(sidecar(report)) != (owner, owner_hash):
        raise ValueError("Cargo source ownership changed during binding")
    receipt = directory / "bundle.json"
    bundle = {"format": FORMAT, "cargo_json_sha256": report_hash, "images": images,
              "source_owner": owner, "source_owner_sha256": owner_hash}
    with receipt.open("x", encoding="utf-8") as stream:
        json.dump(bundle, stream, indent=2)
        stream.write("\n")
    print(receipt)


def load(receipt):
    receipt = receipt.resolve(strict=True)
    if receipt.stat().st_size > MAX_RECEIPT_BYTES:
        raise ValueError("bundle receipt exceeds size limit")
    value = receipt.read_bytes()
    data = json.loads(value, object_pairs_hook=unique_object)
    if not isinstance(data, dict) or data.get("format") != FORMAT:
        raise ValueError("unsupported Cargo bundle format")
    images = data.get("images")
    if not isinstance(images, list) or not 1 <= len(images) <= MAX_CHILDREN + 1:
        raise ValueError("invalid Cargo image inventory")
    primary = images[0]
    children = [x["target"] for x in images[1:]]
    requested = selections(primary["target"], primary["kind"], children)
    report = receipt.parent / "cargo.jsonl"
    check_report_size(report)
    if digest(report) != data.get("cargo_json_sha256"):
        raise ValueError("Cargo report digest changed")
    expected = report_details(report, requested)
    owner, owner_hash = read_claim(sidecar(report))
    if data.get("source_owner") != owner or data.get("source_owner_sha256") != owner_hash:
        raise ValueError("bundle source ownership differs from original build")
    validate_owner(expected, owner)
    for actual, selected in zip(images, expected):
        if any(actual.get(key) != selected[key] for key in ["role", "target", "kind", "details"]):
            raise ValueError("bundle role differs from original Cargo evidence")
        if (
            not isinstance(actual.get("sha256"), str)
            or len(actual["sha256"]) != 64
            or any(c not in "0123456789abcdef" for c in actual["sha256"])
            or type(actual.get("bytes")) is not int or actual["bytes"] < 0
            or not isinstance(actual.get("identity"), list) or len(actual["identity"]) != 5
            or any(type(x) is not int for x in actual["identity"])
            or any(x < 0 for x in actual["identity"][:3])
            or actual["identity"][2] != actual["bytes"]
        ):
            raise ValueError("invalid executable byte evidence")
        absolute_path(actual["details"]["executable"])
    if primary_path(receipt.parent) != primary["details"]["executable"]:
        raise ValueError("primary differs from successful build selection")
    return data, hashlib.sha256(value).hexdigest()


def verify(receipt, data, receipt_hash):
    if digest(receipt) != receipt_hash:
        raise ValueError("bundle receipt changed")
    if digest(receipt.parent / "cargo.jsonl") != data["cargo_json_sha256"]:
        raise ValueError("Cargo report changed")
    owner, owner_hash = read_claim(sidecar(receipt.parent / "cargo.jsonl"))
    if owner != data["source_owner"] or owner_hash != data["source_owner_sha256"]:
        raise ValueError("Cargo source ownership changed")
    observed = []
    for image in data["images"]:
        path = Path(image["details"]["executable"])
        value, metadata = executable_digest(path)
        if value != image["sha256"] or metadata[2] != image["bytes"]:
            raise ValueError("artifact bytes changed: " + image["role"])
        observed.append((path, metadata))
    if any(identity(path.lstat()) != metadata for path, metadata in observed):
        raise ValueError("artifact changed during inventory verification")
    if digest(receipt) != receipt_hash:
        raise ValueError("bundle receipt changed during verification")
    if read_claim(sidecar(receipt.parent / "cargo.jsonl")) != (owner, owner_hash):
        raise ValueError("Cargo source ownership changed during verification")


def validate_owner(images, owner):
    workspace = Path(owner["workspace_root"])
    if any(not Path(image["details"]["manifest_path"]).resolve().is_relative_to(workspace) for image in images):
        raise ValueError("Cargo artifact manifest belongs to another source workspace")


def main():
    mode, *arguments = sys.argv[1:]
    if mode == "validate":
        name, kind, *children = arguments
        selections(name, kind, children)
    elif mode == "bind":
        directory, name, kind, *children = arguments
        bind(Path(directory), name, kind, children)
    elif mode == "verify" and len(arguments) == 1:
        receipt = Path(arguments[0]).resolve(strict=True)
        data, receipt_hash = load(receipt)
        verify(receipt, data, receipt_hash)
    else:
        raise ValueError("unknown Cargo bundle operation")


if __name__ == "__main__":
    try:
        main()
    except (ValueError, TypeError, KeyError, OSError, RecursionError) as error:
        print(f"cargo bundle failed: {type(error).__name__}: {error}", file=sys.stderr)
        sys.exit(1)
