#!/usr/bin/env python3
from __future__ import annotations

import importlib.util
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
LIB = ROOT / "scripts" / "lib"
sys_path = str(LIB)

sys.path.insert(0, sys_path)
MODULE_PATH = LIB / "production_supply_chain.py"
SPEC = importlib.util.spec_from_file_location("production_supply_chain", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
SUPPLY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SUPPLY)
SEALED = sys.modules["sealed_artifacts"]

TREE = "2" * 40
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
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
    for member in sorted(path.rglob("*"), reverse=True):
        if not member.is_symlink():
            os.chmod(member, 0o700 if member.is_dir() else 0o600)
    if not path.is_symlink():
        os.chmod(path, 0o700)
    shutil.rmtree(path)


class ProductionSupplyChainTest(unittest.TestCase):
    def setUp(self) -> None:
        parent = ROOT / "target" / "gate-tools" / "production-supply-chain"
        parent.mkdir(parents=True, exist_ok=True)
        self.root = Path(tempfile.mkdtemp(prefix="case.", dir=parent)).resolve()
        self.project = self.root / "project"
        self.project.mkdir()
        (self.project / "crates/mcp-server").mkdir(parents=True)
        (self.project / "Cargo.toml").write_text("[package]\nname='cogniviumdb'\n", encoding="utf-8")
        (self.project / "crates/mcp-server/Cargo.toml").write_text(
            "[package]\nname='cognivium-mcp'\n", encoding="utf-8"
        )
        (self.project / "LICENSE").write_text("Apache License fixture\n", encoding="utf-8")
        self.source = self.root / "source"
        self.source.mkdir()
        self.daemon = self.source / "cogniviumd"
        self.mcp = self.source / "cognivium-mcp"
        self.policy = self.project / "policy.json"
        self.cargo_json = self.root / "cargo.jsonl"
        self.sealed = self.root / "sealed"

    def tearDown(self) -> None:
        force_remove(self.root)

    def allocator_artifact(self, path: Path, identity: str, marker: str) -> None:
        path.write_text(
            "#!/usr/bin/env bash\n"
            "set -eu\n"
            "if [[ \"${1:-}\" != '--allocator-build-info' || $# != 1 ]]; then exit 64; fi\n"
            f"# {marker}\n"
            f"printf '%s\\n' '{identity}'\n",
            encoding="utf-8",
        )
        path.chmod(0o500)

    def write_policy(self, missing: list[dict] | None = None) -> None:
        document = {
            "schema": SUPPLY.POLICY_SCHEMA,
            "allowed_license_ids": ["Apache-2.0", "MIT"],
            "allowed_license_exceptions": ["LLVM-exception"],
            "expression_normalizations": {"MIT/Apache-2.0": "MIT OR Apache-2.0"},
            "missing_text_exceptions": missing or [],
        }
        self.policy.write_text(json.dumps(document), encoding="utf-8")

    def package(
        self,
        *,
        package_id: str,
        name: str,
        version: str,
        manifest: Path,
        license_expression: str,
        source: str | None,
    ) -> dict:
        return {
            "id": package_id,
            "name": name,
            "version": version,
            "manifest_path": str(manifest),
            "license": license_expression,
            "license_file": None,
            "source": source,
            "repository": None,
        }

    def compiler_artifact(
        self,
        package_id: str,
        manifest: Path,
        target_name: str,
        executable: Path | None,
        features: list[str],
    ) -> dict:
        filenames = [str(executable)] if executable is not None else [str(self.root / f"{target_name}.rlib")]
        return {
            "reason": "compiler-artifact",
            "package_id": package_id,
            "manifest_path": str(manifest),
            "target": {"name": target_name, "kind": ["bin" if executable else "lib"]},
            "profile": {
                "opt_level": "3",
                "debug_assertions": False,
                "overflow_checks": True,
                "test": False,
            },
            "features": features,
            "filenames": filenames,
            "executable": str(executable) if executable is not None else None,
        }

    def fixture(
        self,
        family: str = "system",
        *,
        include_mimalloc: bool | None = None,
        dep_has_license: bool = True,
        finish: bool = True,
        sealed_v2: bool = True,
    ) -> dict:
        if include_mimalloc is None:
            include_mimalloc = family == "mimalloc"
        identity = MIMALLOC_IDENTITY if family == "mimalloc" else SYSTEM_IDENTITY
        features = ["musl-mimalloc"] if family == "mimalloc" else []
        self.allocator_artifact(self.daemon, identity, "daemon")
        self.allocator_artifact(self.mcp, identity, "mcp")
        seal_args = [f"cogniviumd={self.daemon}", f"cognivium-mcp={self.mcp}"]
        SEALED.seal(
            str(self.sealed),
            TREE,
            seal_args,
            require_allocator_build_identity=sealed_v2,
        )

        daemon_id = "path+file:///fixture#cogniviumdb@0.1.0"
        mcp_id = "path+file:///fixture#mcp@0.1.0"
        dep_id = f"{REGISTRY}#fixture-dep@1.0.0"
        registry = self.root / "registry"
        dep_root = registry / "fixture-dep-1.0.0"
        dep_root.mkdir(parents=True)
        dep_manifest = dep_root / "Cargo.toml"
        dep_manifest.write_text("[package]\nname='fixture-dep'\n", encoding="utf-8")
        if dep_has_license:
            (dep_root / "LICENSE-MIT").write_text("MIT fixture\n", encoding="utf-8")
        packages = [
            self.package(
                package_id=daemon_id,
                name="cogniviumdb",
                version="0.1.0",
                manifest=self.project / "Cargo.toml",
                license_expression="Apache-2.0",
                source=None,
            ),
            self.package(
                package_id=mcp_id,
                name="cognivium-mcp",
                version="0.1.0",
                manifest=self.project / "crates/mcp-server/Cargo.toml",
                license_expression="Apache-2.0",
                source=None,
            ),
            self.package(
                package_id=dep_id,
                name="fixture-dep",
                version="1.0.0",
                manifest=dep_manifest,
                license_expression="MIT",
                source=REGISTRY,
            ),
        ]
        messages = [
            self.compiler_artifact(dep_id, dep_manifest, "fixture_dep", None, []),
            self.compiler_artifact(
                daemon_id, self.project / "Cargo.toml", "cogniviumd", self.daemon, features
            ),
            self.compiler_artifact(
                mcp_id,
                self.project / "crates/mcp-server/Cargo.toml",
                "cognivium-mcp",
                self.mcp,
                features,
            ),
        ]
        lock_packages = [
            {"name": "cogniviumdb", "version": "0.1.0"},
            {"name": "cognivium-mcp", "version": "0.1.0"},
            {
                "name": "fixture-dep",
                "version": "1.0.0",
                "source": REGISTRY,
                "checksum": "3" * 64,
            },
        ]
        nodes = [
            {"id": daemon_id, "deps": [{"pkg": dep_id}]},
            {"id": mcp_id, "deps": [{"pkg": dep_id}]},
            {"id": dep_id, "deps": []},
        ]
        if include_mimalloc:
            for name, version, digit in (
                ("mimalloc", "0.1.52", "4"),
                ("libmimalloc-sys", "0.1.49", "5"),
            ):
                package_id = f"{REGISTRY}#{name}@{version}"
                package_root = registry / f"{name}-{version}"
                package_root.mkdir()
                manifest = package_root / "Cargo.toml"
                manifest.write_text(f"[package]\nname='{name}'\n", encoding="utf-8")
                (package_root / "LICENSE.txt").write_text("MIT allocator fixture\n", encoding="utf-8")
                packages.append(
                    self.package(
                        package_id=package_id,
                        name=name,
                        version=version,
                        manifest=manifest,
                        license_expression="MIT",
                        source=REGISTRY,
                    )
                )
                messages.insert(0, self.compiler_artifact(package_id, manifest, name, None, []))
                lock_packages.append(
                    {
                        "name": name,
                        "version": version,
                        "source": REGISTRY,
                        "checksum": digit * 64,
                    }
                )
                nodes.append({"id": package_id, "deps": []})
                nodes[0]["deps"].append({"pkg": package_id})
                nodes[1]["deps"].append({"pkg": package_id})
        if finish:
            messages.append({"reason": "build-finished", "success": True})
        self.cargo_json.write_text(
            "".join(json.dumps(message) + "\n" for message in messages), encoding="utf-8"
        )
        lock_lines = ["version = 4\n"]
        for package in lock_packages:
            lock_lines.extend(["\n[[package]]\n", f"name = {json.dumps(package['name'])}\n"])
            lock_lines.append(f"version = {json.dumps(package['version'])}\n")
            if "source" in package:
                lock_lines.append(f"source = {json.dumps(package['source'])}\n")
                lock_lines.append(f"checksum = {json.dumps(package['checksum'])}\n")
        (self.project / "Cargo.lock").write_text("".join(lock_lines), encoding="utf-8")
        return {"packages": packages, "resolve": {"nodes": nodes}}

    def create(self, metadata: dict, output: str = "supply", family: str = "system") -> dict:
        return SUPPLY.create_bundle(
            family=family,
            arch="x86-64",
            cargo_json=str(self.cargo_json),
            sealed_root=str(self.sealed),
            output=str(self.root / output),
            project_root=str(self.project),
            policy_path=str(self.policy),
            metadata=metadata,
            current_tree=TREE,
        )

    def test_spdx_parser_normalizes_and_rejects_invalid_expressions(self) -> None:
        self.write_policy()
        policy = SUPPLY.load_policy(self.policy.read_bytes())
        self.assertEqual("MIT OR Apache-2.0", SUPPLY.validate_spdx("MIT/Apache-2.0", policy))
        self.assertEqual(
            "Apache-2.0 WITH LLVM-exception OR MIT",
            SUPPLY.validate_spdx("Apache-2.0 WITH LLVM-exception OR MIT", policy),
        )
        for expression in (
            "",
            "GPL-3.0",
            "MIT AND",
            "(MIT OR Apache-2.0",
            "MIT WITH MIT",
            "(MIT OR Apache-2.0) WITH LLVM-exception",
        ):
            with self.subTest(expression=expression), self.assertRaises(SUPPLY.SupplyChainError):
                SUPPLY.validate_spdx(expression, policy)

    def test_system_bundle_is_deterministic_and_self_verifying(self) -> None:
        self.write_policy()
        metadata = self.fixture()
        first = self.create(metadata, "first")
        second = self.create(metadata, "second")
        self.assertEqual(first, second)
        first_files = {
            path.relative_to(self.root / "first").as_posix(): path.read_bytes()
            for path in (self.root / "first").rglob("*")
            if path.is_file()
        }
        second_files = {
            path.relative_to(self.root / "second").as_posix(): path.read_bytes()
            for path in (self.root / "second").rglob("*")
            if path.is_file()
        }
        self.assertEqual(first_files, second_files)
        self.assertEqual(first, SUPPLY.verify_bundle(str(self.root / "first")))
        all_bytes = b"".join(first_files.values())
        self.assertNotIn(str(self.root).encode(), all_bytes)

    def test_mimalloc_bundle_requires_exact_allocator_packages(self) -> None:
        self.write_policy()
        metadata = self.fixture("mimalloc")
        result = self.create(metadata, family="mimalloc")
        self.assertEqual("mimalloc", result["allocator_family"])
        bom = json.loads((self.root / "supply/bom.cdx.json").read_text(encoding="utf-8"))
        names = {component["name"]: component["version"] for component in bom["components"]}
        self.assertEqual(SUPPLY.MIMALLOC_PACKAGES, {k: names[k] for k in SUPPLY.MIMALLOC_PACKAGES})

    def test_family_dependency_mismatch_fails_before_publish(self) -> None:
        self.write_policy()
        system_metadata = self.fixture("system", include_mimalloc=True)
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(system_metadata)
        self.assertFalse((self.root / "supply").exists())

    def test_wrong_root_profile_or_feature_fails_before_publish(self) -> None:
        self.write_policy()
        metadata = self.fixture()
        messages = [json.loads(line) for line in self.cargo_json.read_text(encoding="utf-8").splitlines()]
        daemon = next(
            item
            for item in messages
            if item.get("reason") == "compiler-artifact"
            and item.get("target", {}).get("name") == "cogniviumd"
        )
        daemon["profile"]["opt_level"] = "2"
        self.cargo_json.write_text(
            "".join(json.dumps(item) + "\n" for item in messages), encoding="utf-8"
        )
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata, "profile")
        daemon["profile"]["opt_level"] = "3"
        daemon["features"] = ["musl-mimalloc"]
        self.cargo_json.write_text(
            "".join(json.dumps(item) + "\n" for item in messages), encoding="utf-8"
        )
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata, "feature")

    def test_unknown_cargo_package_and_artifact_drift_fail(self) -> None:
        self.write_policy()
        metadata = self.fixture()
        incomplete_metadata = {
            "packages": metadata["packages"][:-1],
            "resolve": metadata["resolve"],
        }
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(incomplete_metadata, "unknown")
        self.daemon.chmod(0o700)
        with self.daemon.open("ab") as stream:
            stream.write(b"# changed after sealing\n")
        self.daemon.chmod(0o500)
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata, "drift")

    def test_missing_mimalloc_dependency_fails_before_publish(self) -> None:
        self.write_policy()
        metadata = self.fixture("mimalloc", include_mimalloc=False)
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata, family="mimalloc")
        self.assertFalse((self.root / "supply").exists())

    def test_missing_license_text_requires_exact_consumed_exception(self) -> None:
        exception = {
            "name": "fixture-dep",
            "version": "1.0.0",
            "license": "MIT",
            "checksum": "3" * 64,
            "reason": "fixture package intentionally omits its text",
        }
        self.write_policy([exception])
        metadata = self.fixture(dep_has_license=False)
        self.create(metadata)
        inventory = json.loads((self.root / "supply/licenses.json").read_text(encoding="utf-8"))
        dep = next(item for item in inventory["components"] if item["name"] == "fixture-dep")
        self.assertEqual("declared-only", dep["text_status"])

    def test_unapproved_missing_license_text_fails(self) -> None:
        self.write_policy()
        metadata = self.fixture(dep_has_license=False)
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata, "missing")

    def test_unused_missing_text_exception_fails(self) -> None:
        exception = {
            "name": "fixture-dep",
            "version": "1.0.0",
            "license": "MIT",
            "checksum": "3" * 64,
            "reason": "unused because text exists",
        }
        self.write_policy([exception])
        metadata = self.fixture(dep_has_license=True)
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata, "unused")

    def test_tree_build_completion_and_v2_are_fail_closed(self) -> None:
        self.write_policy()
        metadata = self.fixture()
        with self.assertRaises(SUPPLY.SupplyChainError):
            SUPPLY.create_bundle(
                family="system",
                arch="x86-64",
                cargo_json=str(self.cargo_json),
                sealed_root=str(self.sealed),
                output=str(self.root / "wrong-tree"),
                project_root=str(self.project),
                policy_path=str(self.policy),
                metadata=metadata,
                current_tree="9" * 40,
            )
        complete_cargo_json = self.cargo_json.read_text(encoding="utf-8")
        self.cargo_json.write_text(
            "\n".join(complete_cargo_json.splitlines()[:-1]) + "\n",
            encoding="utf-8",
        )
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata, "unfinished")
        self.cargo_json.write_text(complete_cargo_json, encoding="utf-8")
        force_remove(self.sealed)
        self.daemon.chmod(0o500)
        self.mcp.chmod(0o500)
        SEALED.seal(
            str(self.sealed),
            TREE,
            [f"cogniviumd={self.daemon}", f"cognivium-mcp={self.mcp}"],
        )
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata, "v1")

    def test_tampered_document_and_extra_member_are_rejected(self) -> None:
        self.write_policy()
        metadata = self.fixture()
        self.create(metadata)
        output = self.root / "supply"
        bom = output / "bom.cdx.json"
        os.chmod(output, 0o755)
        os.chmod(bom, 0o644)
        bom.write_bytes(bom.read_bytes() + b" ")
        with self.assertRaises(SUPPLY.SupplyChainError):
            SUPPLY.verify_bundle(str(output))
        bom.write_bytes(bom.read_bytes()[:-1])
        os.chmod(bom, 0o444)
        extra = output / "licenses/extra.txt"
        os.chmod(output / "licenses", 0o755)
        extra.write_text("extra", encoding="utf-8")
        extra.chmod(0o444)
        os.chmod(output / "licenses", 0o555)
        os.chmod(output, 0o555)
        with self.assertRaises(SUPPLY.SupplyChainError):
            SUPPLY.verify_bundle(str(output))

    def test_license_symlink_is_rejected(self) -> None:
        self.write_policy()
        metadata = self.fixture()
        dep_root = Path(metadata["packages"][2]["manifest_path"]).parent
        (dep_root / "LICENSE-MIT").unlink()
        (dep_root / "LICENSE-MIT").symlink_to(self.project / "LICENSE")
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata)

    def test_oversized_license_text_is_rejected(self) -> None:
        self.write_policy()
        metadata = self.fixture()
        dep_root = Path(metadata["packages"][2]["manifest_path"]).parent
        license_path = dep_root / "LICENSE-MIT"
        license_path.write_bytes(b"x" * (SUPPLY.MAX_LICENSE_BYTES + 1))
        with self.assertRaises(SUPPLY.SupplyChainError):
            self.create(metadata)


if __name__ == "__main__":
    unittest.main()
