#!/usr/bin/env python3
"""Fail closed on private material in the Git index or a built server binary."""

import argparse
import hashlib
import ipaddress
from pathlib import Path
import re
import subprocess
import sys

import public_evidence

# Only the reviewed RGB image without ancillary metadata is public. Replacements
# require a new review even if the name and dimensions are unchanged.
BANNER = b"assets/CogniviumDB.png"
BANNER_SHA256 = "e5d3d3591332a35439b6ce4c6bbe4ea95ae6c7761001bae3237ab1a176eaac0f"
READMES = {b"README.md", b"README.en.md", b"README.zh-CN.md", b"README.ja.md"}
WIKI_LINKS = {
    b"README.md": b"docs/wiki/ARCHITECTURE_OVERVIEW.en.md",
    b"README.en.md": b"docs/wiki/ARCHITECTURE_OVERVIEW.en.md",
    b"README.zh-CN.md": b"docs/wiki/ARCHITECTURE_OVERVIEW.md",
    b"README.ja.md": b"docs/wiki/ARCHITECTURE_OVERVIEW.en.md",
}

BLOCKED = re.compile(
    rb"(?i)(?:^|/)(?:agents?\.md|\.env(?:\..+)?|[^/]+\.(?:key|pem|pfx|p12|onnx|safetensors|sqlite|parquet|jsonl|tar\.gz|zip|7z|zst))$"
    rb"|^(?:docs/)?(?:performance-reports|evidence)/|(?:^|/)(?:node_modules|target|target-test-data|\.aws|\.ssh)/"
)
PATH = re.compile(
    rb"(?<![a-zA-Z0-9_])/(?:home|Users|root|mnt|media|[a-z0-9]+-(?:data|devp))/[a-zA-Z0-9_.-]"
    rb"|(?<![a-zA-Z0-9_])/dev-(?:data|devp)(?![a-zA-Z0-9_-])"
    rb"|[A-Za-z]:[\\/]Users[\\/][^\\/]+[\\/]"
)
CREDENTIAL = re.compile(
    rb"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----\s+[a-zA-Z0-9+/=]{32}"
    rb"|gh[pousr]_[a-zA-Z0-9]{32,}|github_pat_[\w]{42,}|AKIA[A-Z0-9]{16}|hf_[A-Za-z0-9]{28,}"
    rb"|https?://[^/\s:@]+:[^/\s@]+@[a-zA-Z0-9-]+\."
)
EMAIL = re.compile(rb"[\w.+-]+@([\w.-]+\.[A-Za-z]{2,})\b")
ADDRESS = re.compile(rb"(?<![\w.])(?:\d{1,3}\.){3}\d{1,3}(?![\w.])")
IPV6 = re.compile(rb"(?<![\w:])(?:[a-fA-F0-9]{0,4}:){2,8}[a-fA-F0-9]{0,4}(?![\w:{])")
EXAMPLE_V6 = ipaddress.IPv6Network("2001:db8::/32")
CASE = re.compile(r"[（(](?:19|20)\d\d[）)]\S{1,12}号")
IDENTIFIER = re.compile(rb"(?<!\d)[1-9]\d{5}(?:19|20)\d\d(?:0[1-9]|1[012])(?:0[1-9]|[12][0-9]|3[01])\d{3}[0-9X](?!\d)")
# Network parser tests cover reserved ranges and public resolver examples.
NETWORK_TESTS = {
    b"crates/oidc-jwks/src/fetch.rs": "2a62130ad80576d6dfc0722f9b34fbc3593abe923b23ac84421d1f7a729fdce2",
    b"sdk/python/tests/test_sync_transport_compatibility.py": "fa0463b0fc88f598ebef332137fbf270036e9023b0833690d1cf3e328aa66349",
}


def inspect(name: bytes, data: bytes, binary: bool = False, evidence: bool = False) -> set[str]:
    failures = set()
    if name == BANNER and not binary and not evidence:
        if hashlib.sha256(data).hexdigest() != BANNER_SHA256:
            failures.add("unreviewed README banner")
        return failures
    wiki = re.fullmatch(rb"docs/wiki/[A-Za-z0-9_.-]+\.md", name) is not None
    if not evidence and ((name.lower().startswith(b"docs/") and not wiki) or BLOCKED.search(name)):
        failures.add("excluded file")
    if PATH.search(data) or PATH.search(name):
        failures.add("host path")
    if CREDENTIAL.search(data) or CREDENTIAL.search(name):
        failures.add("credential")
    if binary:
        return failures
    if b"\0" in data:
        failures.add("unreviewed binary")
        return failures
    text = name + b"\n" + data
    if IDENTIFIER.search(text) or CASE.search(text.decode("utf-8", "replace")):
        failures.add("identifiable sample")
    for match in EMAIL.finditer(text):
        domain = match[1].lower()
        if domain not in (b"example.com", b"example.org", b"example.net") and not domain.endswith((b".invalid", b".example")) and match[0] != b"profile_id@major.minor":
            failures.add("email")
    if name not in NETWORK_TESTS or hashlib.sha256(data).hexdigest() != NETWORK_TESTS[name]:
        for match in ADDRESS.finditer(text):
            address = match[0]
            if address == b"0.0.0.0" or address.startswith((b"127.", b"192.0.2.", b"198.51.100.", b"203.0.113.")):
                continue
            if all(int(x) <= 255 for x in address.split(b".")):
                failures.add("network address")
        for match in IPV6.finditer(text):
            token = match[0]
            if token in (b"::", b"::1") or (b"::" not in token and token.count(b":") != 7):
                continue
            try:
                ip = ipaddress.IPv6Address(token.decode("ascii"))
            except ValueError:
                continue
            if not (ip.is_loopback or ip.is_unspecified or ip in EXAMPLE_V6):
                failures.add("network address")
    return failures


def check_index() -> int:
    entries = subprocess.check_output(["git", "ls-files", "--stage", "-z"]).split(b"\0")[:-1]
    failed = 0
    found_evidence = False
    required = READMES | {BANNER} | set(WIKI_LINKS.values())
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
            if name in required:
                required.remove(name)
                if name in READMES and not re.search(rb"!\[[^\r\n\]]+\]\(" + re.escape(BANNER) + rb"\)", data):
                    raise SystemExit("Missing relative README banner link")
                if name in WIKI_LINKS and b"](" + WIKI_LINKS[name] + b")" not in data:
                    raise SystemExit("Missing relative architecture overview link")
            reasons = inspect(name, data)
            if reasons:
                failed += 1
                print(f"Blocked object {oid[:12].decode()} ({', '.join(sorted(reasons))})", file=sys.stderr)
        proc.stdin.close()
        if proc.wait() != 0:
            raise SystemExit("Cannot verify Git objects")
    if not found_evidence:
        raise SystemExit("Missing approved evidence archive")
    if required:
        raise SystemExit("Missing public banner, localized README or architecture overview")
    print(f"Public export checked {len(entries)} files, {failed} blocked")
    return int(failed != 0)


def main() -> int:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--binary", type=Path)
    mode.add_argument("--metadata", nargs=2, metavar=("OBJECT", "REF"))
    args = parser.parse_args()
    if args.metadata:
        oid, ref = args.metadata
        if not re.fullmatch("[a-f0-9]{40,64}", oid):
            raise SystemExit("Expected Git object ID")
        metadata = subprocess.check_output(["git", "cat-file", "-p", oid])
        # The Git headers include tree and parent IDs. Only public noreply
        # accounts may be used in author, committer or tagger fields.
        headers, _, message = metadata.partition(b"\n\n")
        for line in headers.splitlines():
            if line.startswith((b"author ", b"committer ", b"tagger ")):
                if not re.search(rb" <[^<>\s]+@users\.noreply\.github\.com> \d+ [+-]\d{4}$", line):
                    raise SystemExit("Use a GitHub noreply account for public Git metadata")
        clean = re.sub(rb"<[^<>\s]+@users\.noreply\.github\.com>", b"", headers)
        if inspect(ref.encode(), clean + b"\n" + message):
            raise SystemExit("Private information in commit, tag or ref metadata")
        return 0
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
