#!/usr/bin/env python3
from __future__ import annotations

import importlib.metadata
import json
import subprocess
import sys
import tempfile
from pathlib import Path


def main() -> None:
    root = Path.cwd().resolve()
    lock_path = root / "sdk/python/grpc-toolchain.json"
    lock = json.loads(lock_path.read_text(encoding="utf-8"))
    if not isinstance(lock, dict) or set(lock) != {"grpcio-tools", "protobuf", "protoc"}:
        raise SystemExit("Python gRPC toolchain lock has an invalid shape")
    for distribution in ("grpcio-tools", "protobuf"):
        actual = importlib.metadata.version(distribution)
        if actual != lock[distribution]:
            raise SystemExit(
                f"Python gRPC generator requires {distribution}=={lock[distribution]}, got {actual}"
            )
    version = subprocess.run(
        [sys.executable, "-m", "grpc_tools.protoc", "--version"],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    if version != f"libprotoc {lock['protoc']}":
        raise SystemExit(f"Python gRPC generator requires libprotoc {lock['protoc']}, got {version}")

    relative = Path("cognivium/query/v1/query.proto")
    committed = root / "sdk/python/src/cognivium/query/v1"
    names = [
        f"{service}_pb2{suffix}"
        for service in ("query", "sql")
        for suffix in (".py", ".pyi", "_grpc.py")
    ]
    with tempfile.TemporaryDirectory(prefix="cognivium-python-grpc-") as temporary:
        output = Path(temporary)
        subprocess.run(
            [
                sys.executable,
                "-m",
                "grpc_tools.protoc",
                "-I",
                str(root / "proto"),
                f"--python_out={output}",
                f"--pyi_out={output}",
                f"--grpc_python_out={output}",
                str(root / "proto" / relative),
                str(root / "proto" / relative.with_name("sql.proto")),
            ],
            check=True,
        )
        generated = output / relative.parent
        for name in names:
            if (generated / name).read_bytes() != (committed / name).read_bytes():
                raise SystemExit(f"generated Python gRPC file drifted: {name}")
    print("PYTHON GRPC GENERATED PASS: locked toolchain and byte-identical outputs")


if __name__ == "__main__":
    main()
