#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import json
import hashlib
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
MODULE_PATH = ROOT / "scripts" / "lib" / "sealed_artifacts.py"
sys.path.insert(0, str(MODULE_PATH.parent))
SPEC = importlib.util.spec_from_file_location("sealed_artifacts", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
SEALED = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SEALED)
TREE = "1" * 40
SYSTEM_IDENTITY = (
    "cognivium-process-allocator-v1 family=system wrapper=none "
    "source=rust-std tls=system target-env=musl"
)
MIMALLOC_IDENTITY = (
    "cognivium-process-allocator-v1 family=mimalloc wrapper=0.1.52 "
    "source=3.3.2 tls=local-dynamic target-env=musl"
)


def force_remove(path: Path) -> None:
    if not path.exists() and not path.is_symlink():
        return
    if path.is_dir() and not path.is_symlink():
        for member in path.rglob("*"):
            if member.is_dir() and not member.is_symlink():
                os.chmod(member, 0o755)
            elif not member.is_symlink():
                os.chmod(member, 0o644)
        os.chmod(path, 0o755)
        shutil.rmtree(path)
    else:
        path.unlink()


class SealedArtifactContractTest(unittest.TestCase):
    def setUp(self) -> None:
        fixture_parent = ROOT / "target" / "gate-tools" / "sealed-artifacts"
        fixture_parent.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="case.", dir=fixture_parent)).resolve()
        self.source = self.root / "source"
        self.source.mkdir()
        self.daemon = self.source / "daemon"
        self.mcp = self.source / "mcp"
        self.daemon.write_bytes(b"daemon-v1\n")
        self.mcp.write_bytes(b"mcp-v1\n")
        self.daemon.chmod(0o755)
        self.mcp.chmod(0o755)
        self.bundle = self.root / "bundle"

    def tearDown(self) -> None:
        force_remove(self.root)

    def seal(self) -> dict:
        return SEALED.seal(
            str(self.bundle),
            TREE,
            [f"cogniviumd={self.daemon}", f"cognivium-mcp={self.mcp}"],
        )

    def allocator_artifact(self, path: Path, identity: str) -> None:
        # Tamper scenarios rewrite our own source fixture after a prior 0500
        # construction. Enable the owner's write permission for that rewrite.
        if path.exists():
            path.chmod(0o700)
        path.write_text(
            "#!/usr/bin/env bash\n"
            "set -eu\n"
            "if [[ \"${1:-}\" != '--allocator-build-info' || $# != 1 ]]; then exit 64; fi\n"
            f"printf '%s\\n' '{identity}'\n",
            encoding="utf-8",
        )
        path.chmod(0o500)

    def seal_v2(self) -> dict:
        self.allocator_artifact(self.daemon, SYSTEM_IDENTITY)
        self.allocator_artifact(self.mcp, SYSTEM_IDENTITY)
        return SEALED.seal(
            str(self.bundle),
            TREE,
            [f"cogniviumd={self.daemon}", f"cognivium-mcp={self.mcp}"],
            require_allocator_build_identity=True,
        )

    def test_seal_is_independent_from_mutable_sources(self) -> None:
        result = self.seal()
        self.assertEqual(["cognivium-mcp", "cogniviumd"], [item["name"] for item in result["artifacts"]])
        original = SEALED.verify(str(self.bundle), TREE)
        self.daemon.write_bytes(b"daemon-v2\n")
        self.mcp.unlink()
        self.assertEqual(original, SEALED.verify(str(self.bundle), TREE))

    def test_modes_are_independent_from_source_mode_and_process_umask(self) -> None:
        for source_mode in (0o755, 0o700, 0o555, 0o500):
            self.daemon.chmod(source_mode)
            self.mcp.chmod(source_mode)
            for mask in ("022", "077", "777"):
                with self.subTest(source_mode=oct(source_mode), mask=mask):
                    bundle = self.root / f"bundle-{source_mode:o}-{mask}"
                    receipt = self.root / f"receipt-{source_mode:o}-{mask}.stderr"
                    command = [
                        sys.executable,
                        str(MODULE_PATH),
                        "seal",
                        "--output",
                        str(bundle),
                        "--source-tree",
                        TREE,
                        "--artifact",
                        f"cogniviumd={self.daemon}",
                        "--artifact",
                        f"cognivium-mcp={self.mcp}",
                    ]
                    completed = subprocess.run(
                        [
                            "bash",
                            "-euo",
                            "pipefail",
                            "-c",
                            'umask "$1"; shift; exec "$@"',
                            "_",
                            mask,
                            *command,
                        ],
                        check=False,
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(0, completed.returncode, completed.stderr)
                    self.assertEqual(0o555, stat.S_IMODE(bundle.stat().st_mode))
                    self.assertEqual(
                        0o444, stat.S_IMODE((bundle / SEALED.MANIFEST).stat().st_mode)
                    )
                    self.assertEqual(
                        {SEALED.SEALED_EXECUTABLE_MODE},
                        {
                            stat.S_IMODE((bundle / name).stat().st_mode)
                            for name in ("cogniviumd", "cognivium-mcp")
                        },
                    )
                    verified = SEALED.verify(str(bundle), TREE)
                    records = {
                        record["name"]: record for record in verified["artifacts"]
                    }
                    receipt.write_text(
                        "".join(
                            f"SEALED ARTIFACT CONSUMED: name={name} "
                            f"sha256={records[name]['sha256']} path={bundle / name}\n"
                            for name in ("cogniviumd", "cognivium-mcp")
                        ),
                        encoding="utf-8",
                    )
                    consumed = SEALED.verify_consumption(
                        str(bundle),
                        TREE,
                        [
                            f"mode-matrix:cogniviumd={receipt}",
                            f"mode-matrix:cognivium-mcp={receipt}",
                        ],
                    )
                    self.assertEqual(2, len(consumed["receipts"]))

    def test_non_executable_source_is_rejected_without_partial_output(self) -> None:
        self.daemon.chmod(0o600)
        with self.assertRaises(SEALED.ContractError):
            SEALED.seal(str(self.bundle), TREE, [f"cogniviumd={self.daemon}"])
        self.assertFalse(self.bundle.exists())
        self.assertEqual([], list(self.root.glob(".bundle.staging.*")))

    def test_self_consistent_noncanonical_member_mode_is_rejected(self) -> None:
        self.seal()
        manifest_path = self.bundle / SEALED.MANIFEST
        member = self.bundle / "cogniviumd"
        member.chmod(0o500)
        manifest_path.chmod(0o644)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        for record in manifest["artifacts"]:
            if record["name"] == "cogniviumd":
                record["mode"] = "0500"
        manifest_path.write_text(
            json.dumps(manifest, sort_keys=True, indent=2) + "\n", encoding="utf-8"
        )
        manifest_path.chmod(0o444)
        with self.assertRaisesRegex(SEALED.ContractError, "mode must be 0555"):
            SEALED.verify(str(self.bundle), TREE)

    def test_tampered_member_is_rejected(self) -> None:
        self.seal()
        member = self.bundle / "cogniviumd"
        member.chmod(0o755)
        member.write_bytes(b"tampered\n")
        with self.assertRaises(SEALED.ContractError):
            SEALED.verify(str(self.bundle), TREE)

    def test_extra_member_is_rejected(self) -> None:
        self.seal()
        self.bundle.chmod(0o755)
        (self.bundle / "extra").write_bytes(b"extra")
        with self.assertRaises(SEALED.ContractError):
            SEALED.verify(str(self.bundle), TREE)

    def test_manifest_unknown_field_is_rejected(self) -> None:
        self.seal()
        manifest_path = self.bundle / SEALED.MANIFEST
        manifest_path.chmod(0o644)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["unexpected"] = True
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        with self.assertRaises(SEALED.ContractError):
            SEALED.verify(str(self.bundle), TREE)

    def test_source_symlink_is_rejected_without_partial_output(self) -> None:
        linked = self.source / "linked"
        linked.symlink_to(self.daemon)
        with self.assertRaises(SEALED.ContractError):
            SEALED.seal(str(self.bundle), TREE, [f"linked={linked}"])
        self.assertFalse(self.bundle.exists())
        self.assertEqual([], list(self.root.glob(".bundle.staging.*")))

    def test_aliasing_inputs_are_rejected(self) -> None:
        alias = self.source / "alias"
        os.link(self.daemon, alias)
        with self.assertRaises(SEALED.ContractError):
            SEALED.seal(
                str(self.bundle), TREE, [f"first={self.daemon}", f"second={alias}"]
            )
        self.assertFalse(self.bundle.exists())

    def test_existing_output_and_wrong_tree_are_rejected(self) -> None:
        self.seal()
        with self.assertRaises(SEALED.ContractError):
            self.seal()
        with self.assertRaises(SEALED.ContractError):
            SEALED.verify(str(self.bundle), "2" * 40)

    def test_invalid_name_and_tree_are_rejected(self) -> None:
        with self.assertRaises(SEALED.ContractError):
            SEALED.seal(str(self.bundle), "invalid", [f"daemon={self.daemon}"])
        with self.assertRaises(SEALED.ContractError):
            SEALED.seal(str(self.bundle), TREE, [f"../daemon={self.daemon}"])

    def test_consumption_receipts_bind_exact_sealed_members(self) -> None:
        bundle = self.seal()
        records = {record["name"]: record for record in bundle["artifacts"]}
        receipt = self.root / "stage.stderr"
        receipt.write_text(
            "ordinary diagnostic\n"
            f"SEALED ARTIFACT CONSUMED: name=cogniviumd "
            f"sha256={records['cogniviumd']['sha256']} path={self.bundle / 'cogniviumd'}\n"
            f"SEALED ARTIFACT CONSUMED: name=cognivium-mcp "
            f"sha256={records['cognivium-mcp']['sha256']} path={self.bundle / 'cognivium-mcp'}\n",
            encoding="utf-8",
        )
        result = SEALED.verify_consumption(
            str(self.bundle),
            TREE,
            [f"mcp-e2e:cogniviumd={receipt}", f"mcp-e2e:cognivium-mcp={receipt}"],
        )
        self.assertEqual(2, len(result["receipts"]))
        with self.assertRaises(SEALED.ContractError):
            SEALED.verify_consumption(
                str(self.bundle), TREE, [f"mcp-e2e:cogniviumd={receipt}"]
            )

    def test_v2_binds_allocator_identity_in_manifest_and_receipt(self) -> None:
        bundle = self.seal_v2()
        self.assertEqual(SEALED.SCHEMA_V2, bundle["schema"])
        self.assertEqual(
            {SYSTEM_IDENTITY},
            {record["allocator_build_identity"] for record in bundle["artifacts"]},
        )
        records = {record["name"]: record for record in bundle["artifacts"]}
        receipt = self.root / "v2.stderr"
        receipt.write_text(
            "".join(
                f"SEALED ARTIFACT CONSUMED: name={name} "
                f"sha256={records[name]['sha256']} allocator={SYSTEM_IDENTITY} "
                f"path={self.bundle / name}\n"
                for name in ("cogniviumd", "cognivium-mcp")
            ),
            encoding="utf-8",
        )
        result = SEALED.verify_consumption(
            str(self.bundle),
            TREE,
            [f"allocator-pair:cogniviumd={receipt}", f"allocator-pair:cognivium-mcp={receipt}"],
        )
        self.assertEqual(SEALED.CONSUMPTION_SCHEMA_V2, result["schema"])
        self.assertEqual(
            {SYSTEM_IDENTITY},
            {record["allocator_build_identity"] for record in result["receipts"]},
        )

        receipt.write_text(
            f"SEALED ARTIFACT CONSUMED: name=cogniviumd "
            f"sha256={records['cogniviumd']['sha256']} path={self.bundle / 'cogniviumd'}\n",
            encoding="utf-8",
        )
        with self.assertRaises(SEALED.ContractError):
            SEALED.verify_consumption(
                str(self.bundle), TREE, [f"old-receipt:cogniviumd={receipt}"]
            )

    def test_musl_receipt_binds_each_staged_member_and_report(self) -> None:
        import product_build_receipt as release

        report = self.root / "cargo.jsonl"
        records = []
        hashes = {}
        for name, path in [("cogniviumd", self.daemon), ("cognivium-mcp", self.mcp)]:
            self.allocator_artifact(path, SYSTEM_IDENTITY)
            records.append({"reason": "compiler-artifact", "package_id": "fixture#" + name,
                            "manifest_path": "/workspace/Cargo.toml",
                            "target": {"name": name, "kind": ["bin"]}, "features": [],
                            "profile": {"test": False, "opt_level": "3", "debug_assertions": False,
                                        "overflow_checks": True},
                            "executable": str(path), "filenames": [str(path)]})
            hashes[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        records.append({"reason": "build-finished", "success": True})
        report.write_text("".join(json.dumps(r) + "\n" for r in records))
        receipt = {"format": release.FORMAT, "source_tree": TREE, "family": "system",
                   "cargo_sha256": hashlib.sha256(report.read_bytes()).hexdigest(),
                   "sha256": hashes}

        def reject(message):
            with self.assertRaisesRegex(ValueError, message):
                release.seal_products(report, str(self.bundle), TREE)
            self.assertFalse(self.bundle.exists())
            self.assertEqual([], list(self.root.glob(".bundle.staging.*")))

        reject("requires the original")
        sidecar = release.receipt_path(report)
        for changed in [{"cargo_sha256": "0" * 64}, {"source_tree": "0" * 40}]:
            sidecar.write_text(json.dumps({**receipt, **changed}))
            reject("differs from the requested build")
        sidecar.write_text(json.dumps(receipt))
        for changed in [self.daemon, self.mcp]:
            self.allocator_artifact(changed, MIMALLOC_IDENTITY)
            reject("staged product differs")
            self.allocator_artifact(changed, SYSTEM_IDENTITY)
            changed.chmod(0o700)
            with changed.open("a") as stream:
                stream.write("# same family, different build bytes\n")
            reject("staged product differs")
            self.allocator_artifact(changed, SYSTEM_IDENTITY)
        bundle = release.seal_products(report, str(self.bundle), TREE)
        self.assertEqual(hashes, {m["name"]: m["sha256"] for m in bundle["artifacts"]})

    def test_v2_rejects_mixed_pair_before_publication(self) -> None:
        self.allocator_artifact(self.daemon, SYSTEM_IDENTITY)
        self.allocator_artifact(self.mcp, MIMALLOC_IDENTITY)
        with self.assertRaisesRegex(SEALED.ContractError, "different allocators"):
            SEALED.seal(
                str(self.bundle),
                TREE,
                [f"cogniviumd={self.daemon}", f"cognivium-mcp={self.mcp}"],
                require_allocator_build_identity=True,
            )
        self.assertFalse(self.bundle.exists())
        self.assertEqual([], list(self.root.glob(".bundle.staging.*")))

    def test_v2_rejects_invalid_identity_before_publication(self) -> None:
        self.allocator_artifact(self.daemon, SYSTEM_IDENTITY)
        self.allocator_artifact(
            self.mcp,
            "cognivium-process-allocator-v1 family=mimalloc wrapper=unknown "
            "source=unknown tls=system target-env=gnu",
        )
        with self.assertRaisesRegex(SEALED.ContractError, "invalid syntax"):
            SEALED.seal(
                str(self.bundle),
                TREE,
                [f"cogniviumd={self.daemon}", f"cognivium-mcp={self.mcp}"],
                require_allocator_build_identity=True,
            )
        self.assertFalse(self.bundle.exists())
        self.assertEqual([], list(self.root.glob(".bundle.staging.*")))

    def test_v2_rejects_manifest_identity_drift(self) -> None:
        self.seal_v2()
        manifest_path = self.bundle / SEALED.MANIFEST
        self.bundle.chmod(0o755)
        manifest_path.chmod(0o644)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["artifacts"][0]["allocator_build_identity"] = MIMALLOC_IDENTITY
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
        manifest_path.chmod(0o444)
        self.bundle.chmod(0o555)
        with self.assertRaisesRegex(SEALED.ContractError, "does not match manifest"):
            SEALED.verify(str(self.bundle), TREE)

    def test_wrong_consumption_digest_is_rejected(self) -> None:
        self.seal()
        receipt = self.root / "wrong.stderr"
        receipt.write_text(
            f"SEALED ARTIFACT CONSUMED: name=cogniviumd sha256={'0' * 64} "
            f"path={self.bundle / 'cogniviumd'}\n",
            encoding="utf-8",
        )
        with self.assertRaises(SEALED.ContractError):
            SEALED.verify_consumption(
                str(self.bundle), TREE, [f"daemon-e2e:cogniviumd={receipt}"]
            )


if __name__ == "__main__":
    unittest.main()
