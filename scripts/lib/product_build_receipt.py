"""Bind musl product bytes at build time and check the staged copy before release."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from cargo_artifact import select_product, unique_object
from cargo_artifact_bundle import check_report_size, digest, executable_digest
from cargo_target_owner import regular_bytes
from sealed_artifacts import ContractError, DIGEST_PATTERN, TREE_PATTERN, seal

NAMES = ("cogniviumd", "cognivium-mcp")
FORMAT = "cognivium.musl-product-build.v1"


def paths(report, family=None):
    check_report_size(report)
    with report.open(encoding="utf-8") as stream:
        result = {}
        for name in NAMES:
            stream.seek(0)
            record = select_product(stream, name, "production", allocator=family)
            result[name] = Path(record["executable"])
    return result


def receipt_path(report):
    return report.with_name(report.name + ".products.json")


def verify_source_tree(tree, report):
    if (
        subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
        != tree
    ):
        raise ValueError("musl source changed during the build")
    root = Path.cwd()
    generated = {report, report.with_name(report.name + ".owner.json")}
    changes = subprocess.check_output(
        ["git", "status", "--porcelain=v1", "-z", "--untracked-files=all"]
    ).split(b"\0")
    for change in filter(None, changes):
        if (
            not change.startswith(b"?? ")
            or root / os.fsdecode(change[3:]) not in generated
        ):
            raise ValueError("musl source changed during the build")


def record(report, tree, family, arch):
    if family not in {"system", "mimalloc"} or not TREE_PATTERN.fullmatch(tree):
        raise ValueError("invalid musl product build identity")
    check_report_size(report)
    before = digest(report)
    products = paths(report, family)
    images = {name: executable_digest(path) for name, path in products.items()}
    subprocess.run(
        [
            "./scripts/verify-musl-allocator-artifacts.sh",
            family,
            arch,
            *(str(products[name]) for name in NAMES),
        ],
        check=True,
    )
    if any(executable_digest(path) != images[name] for name, path in products.items()):
        raise ValueError("musl executable changed during verification")
    if digest(report) != before:
        raise ValueError("Cargo report changed during verification")
    verify_source_tree(tree, report)
    receipt = {
        "format": FORMAT,
        "cargo_sha256": before,
        "source_tree": tree,
        "family": family,
        "sha256": {name: image[0] for name, image in images.items()},
    }
    destination = receipt_path(report)
    with tempfile.NamedTemporaryFile(dir=destination.parent) as temporary:
        temporary.write((json.dumps(receipt, sort_keys=True) + "\n").encode())
        temporary.flush()
        os.fsync(temporary.fileno())
        os.link(temporary.name, destination)
    return receipt


def seal_products(report, output, tree):
    check_report_size(report)
    sidecar = receipt_path(report)
    try:
        raw = regular_bytes(sidecar, 8192)
    except FileNotFoundError:
        if sidecar.is_symlink():
            raise ValueError("invalid musl product build receipt")
        receipt = None
    else:
        receipt = json.loads(raw, object_pairs_hook=unique_object)
        if (
            not isinstance(receipt, dict)
            or set(receipt)
            != {"format", "cargo_sha256", "source_tree", "family", "sha256"}
            or receipt["format"] != FORMAT
            or receipt["source_tree"] != tree
            or receipt["family"] not in {"system", "mimalloc"}
            or receipt["cargo_sha256"] != digest(report)
            or not isinstance(receipt["sha256"], dict)
            or set(receipt["sha256"]) != set(NAMES)
            or any(
                not isinstance(h, str) or not DIGEST_PATTERN.fullmatch(h)
                for h in receipt["sha256"].values()
            )
        ):
            raise ValueError("musl product receipt differs from the requested build")
    products = paths(report, receipt["family"] if receipt else None)

    def check_staged(member):
        identity = member["allocator_build_identity"]
        if receipt is None:
            if not identity.endswith(" target-env=gnu"):
                raise ValueError(
                    "musl sealing requires the original product build receipt"
                )
        elif (
            member["sha256"] != receipt["sha256"][member["name"]]
            or not identity.endswith(" target-env=musl")
            or f" family={receipt['family']} " not in identity
        ):
            raise ValueError("staged product differs from the verified musl build")

    return seal(
        output,
        tree,
        [f"{name}={path}" for name, path in products.items()],
        require_allocator_build_identity=True,
        check_staged=check_staged,
    )


if __name__ == "__main__":
    try:
        mode, report, *args = sys.argv[1:]
        if mode == "record" and len(args) == 3:
            result = record(Path(report), *args)
        elif mode == "seal" and len(args) == 2:
            result = seal_products(Path(report), *args)
        else:
            raise ValueError(
                "expected record REPORT TREE FAMILY ARCH or seal REPORT OUTPUT TREE"
            )
        print(json.dumps(result, sort_keys=True, separators=(",", ":")))
    except (
        ValueError,
        TypeError,
        OSError,
        ContractError,
        subprocess.CalledProcessError,
    ) as error:
        print(f"product build receipt failed: {error}", file=sys.stderr)
        sys.exit(1)
