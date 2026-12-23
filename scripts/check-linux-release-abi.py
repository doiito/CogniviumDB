#!/usr/bin/env python3
"""Check the explicitly selected GNU release ABI, without running the file."""

import argparse
import json
from pathlib import Path
import subprocess
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent / "lib"))
from linux_release_abi import inspect


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--expected-arch", required=True, choices=["x86-64", "arm64"])
    parser.add_argument("--max-glibc", required=True)
    args = parser.parse_args()
    try:
        report = inspect(args.binary, args.expected_arch, args.max_glibc)
    except (OSError, ValueError, UnicodeError, subprocess.TimeoutExpired) as error:
        print("Linux release ABI rejected: " + str(error), file=sys.stderr)
        return 1
    print(json.dumps(report, sort_keys=True, ensure_ascii=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
