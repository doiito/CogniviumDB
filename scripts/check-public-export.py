#!/usr/bin/env python3
"""Fail closed on private material in the Git index or a built server binary."""

import argparse
import hashlib
from pathlib import Path
import re
import subprocess
import sys

import public_evidence

BLOCKED = re.compile(
    rb"(?i)(?:^|/)(?:agents?\.md|\.env(?:\..+)?|[^/]+\.(?:key|pem|pfx|p12|onnx|safetensors|sqlite|parquet|jsonl|tar\.gz|zip|7z|zst))$"
    rb"|^(?:docs/)?(?:performance-reports|evidence)/|(?:^|/)(?:node_modules|target|\.aws|\.ssh)/"
)
PATH = re.compile(
    rb"(?<![a-zA-Z0-9_])/(?:home|Users|root|mnt|media|[a-z0-9]+-(?:data|devp))/[a-zA-Z0-9_.-]"
    rb"|[A-Za-z]:[\\/]Users[\\/][^\\/]+[\\/]"
)
CREDENTIAL = re.compile(
    rb"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----\s+[a-zA-Z0-9+/=]{32}"
    rb"|gh[pousr]_[a-zA-Z0-9]{32,}|github_pat_[\w]{42,}|AKIA[A-Z0-9]{16}|hf_[A-Za-z0-9]{28,}"
    rb"|https?://[^/\s:@]+:[^/\s@]+@[a-zA-Z0-9-]+\."
)
EMAIL = re.compile(rb"[\w.+-]+@([\w.-]+\.[A-Za-z]{2,})\b")
ADDRESS = re.compile(rb"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?![\w.])")
CASE = re.compile(r"[（(](?:19|20)\d\d[）)]\S{1,12}号")
IDENTIFIER = re.compile(rb"(?<!\d)[1-9]\d{5}(?:19|20)\d\d(?:0[1-9]|1[012])(?:0[1-9]|[12][0-9]|3[01])\d{3}[0-9X](?!\d)")
# Network parser tests cover reserved ranges and public resolver examples.
NETWORK_TESTS = {
    b"crates/oidc-jwks/src/fetch.rs": "2a62130ad80576d6dfc0722f9b34fbc3593abe923b23ac84421d1f7a729fdce2",
    b"sdk/python/tests/test_sync_transport_compatibility.py": "fa0463b0fc88f598ebef332137fbf270036e9023b0833690d1cf3e328aa66349",
}


def inspect(name: bytes, data: bytes, binary: bool = False, evidence: bool = False) -> set[str]:
    failures = set()
    if not evidence and (name.lower().startswith(b"docs/") or BLOCKED.search(name)):
        failures.add("excluded file")
    if PATH.search(data) or PATH.search(name):
        failures.add("host path")
    if CREDENTIAL.search(data):
        failures.add("credential")
    if binary:
        return failures
    if b"\0" in data:
        failures.add("unreviewed binary")
        return failures
    if IDENTIFIER.search(data) or CASE.search(data.decode("utf-8", "replace")):
        failures.add("identifiable sample")
    for match in EMAIL.finditer(data):
        domain = match[1].lower()
        if domain not in (b"example.com", b"example.org", b"example.net") and not domain.endswith((b".invalid", b".example")) and match[0] != b"profile_id@major.minor":
            failures.add("email")
    if name not in NETWORK_TESTS or hashlib.sha256(data).hexdigest() != NETWORK_TESTS[name]:
        for match in ADDRESS.finditer(data):
            address = match[0]
            if address == b"0.0.0.0" or address.startswith((b"127.", b"192.0.2.", b"198.51.100.", b"203.0.113.")):
                continue
            if all(int(x) <= 255 for x in address.split(b".")):
                failures.add("network address")
    return failures


def check_index() -> int:
    entries = subprocess.check_output(["git", "ls-files", "--stage", "-z"]).split(b"\0")[:-1]
    failed = 0
    found_evidence = False
    with subprocess.Popen(["git", "cat-file", "--batch"], stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        for entry in entries:
            meta, name = entry.split(b"\t", 1)
            mode, oid, stage = meta.split()
            if mode not in (b"100644", b"100755") or stage != b"0":
                raise SystemExit("Unexpected Git entry or unresolved merge")
            proc.stdin.write(oid + b"\n")
            proc.stdin.flush()
            actual, kind, size = proc.stdout.readline().split()
            limit = public_evidence.MAX_ARCHIVE if name == public_evidence.NAME else 2_000_000
            if actual != oid or kind != b"blob" or int(size) > limit:
                raise SystemExit("Unexpected or oversized Git object")
            data = proc.stdout.read(int(size))
            if len(data) != int(size) or proc.stdout.read(1) != b"\n":
                raise SystemExit("Incomplete Git object")
            if name == public_evidence.NAME:
                public_evidence.validate(data, inspect)
                found_evidence = True
                continue
            reasons = inspect(name, data)
            if reasons:
                failed += 1
                print(f"Blocked object {oid[:12].decode()} ({', '.join(sorted(reasons))})", file=sys.stderr)
        proc.stdin.close()
        if proc.wait() != 0:
            raise SystemExit("Cannot verify Git objects")
    if not found_evidence:
        raise SystemExit("Missing approved evidence archive")
    print(f"Public export checked {len(entries)} files, {failed} blocked")
    return int(failed != 0)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path)
    args = parser.parse_args()
    if args.binary is None:
        return check_index()
    if not args.binary.is_file() or args.binary.is_symlink() or not 0 < args.binary.stat().st_size <= 512 << 20:
        raise SystemExit("Unexpected executable")
    data = args.binary.read_bytes()
    if not data.startswith(b"\x7fELF"):
        raise SystemExit("Expected a Linux binary")
    problems = inspect(b"cogniviumd", data, binary=True)
    if problems:
        raise SystemExit("Executable contains private metadata")
    print("Public executable metadata check passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
