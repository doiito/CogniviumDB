"""Run a verified Cargo primary without changing its arguments or exit status."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

sys.dont_write_bytecode = True

from cargo_artifact_bundle import load, verify


def run(receipt, arguments):
    receipt = receipt.resolve(strict=True)
    runs = receipt.parent / "runs"
    if runs.is_symlink():
        raise ValueError("execution records directory is a symlink")
    runs.mkdir(mode=0o700, exist_ok=True)
    result = {
        "format": "cognivium.cargo-artifact-run.v1",
        "argv": arguments,
        "executed": False,
        "program_exit": None,
        "precheck": False,
        "postcheck": False,
        "program_seconds": 0,
    }
    exit_code = 1
    try:
        started = time.monotonic()
        data, receipt_hash = load(receipt)
        result["bundle_sha256"] = receipt_hash
        verify(receipt, data, receipt_hash)
        result["precheck_seconds"] = time.monotonic() - started
        result["precheck"] = True
        program = data["images"][0]["details"]["executable"]
        started = time.monotonic()
        try:
            child = subprocess.run([program, *arguments], check=False)
            result["executed"] = True
            result["program_exit"] = child.returncode
            exit_code = child.returncode if child.returncode >= 0 else 128 - child.returncode
        finally:
            result["program_seconds"] = time.monotonic() - started
            started = time.monotonic()
            verify(receipt, data, receipt_hash)
            result["postcheck_seconds"] = time.monotonic() - started
            result["postcheck"] = True
    except (ValueError, TypeError, KeyError, OSError, RecursionError) as error:
        result["error"] = f"{type(error).__name__}: {error}"
        exit_code = 1
        print("cargo bundle execution rejected: " + result["error"], file=sys.stderr)
    finally:
        descriptor, filename = tempfile.mkstemp(prefix="run-", suffix=".json", dir=runs)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(result, stream, indent=2)
            stream.write("\n")
        print("CARGO BUNDLE RUN RECORD: " + filename, file=sys.stderr)
    return exit_code


if __name__ == "__main__":
    try:
        if len(sys.argv) < 2:
            raise ValueError("expected receipt and optional program arguments")
        sys.exit(run(Path(sys.argv[1]), sys.argv[2:]))
    except (ValueError, TypeError, KeyError, OSError, RecursionError) as error:
        print(f"cargo bundle run failed: {type(error).__name__}: {error}", file=sys.stderr)
        sys.exit(1)
