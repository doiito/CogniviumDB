"""Build a deterministic, data-only projection of the locally reviewed evidence archive."""
import argparse
import csv
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import tarfile

NAME = b"docs/performance-reports-and-evidence.tar.gz"
# Rotated only after reviewing a new local input and the sanitized output.
APPROVED_SHA256 = "19ca7fad5ed3c4cee54b4fa3e26960799e4a6c95f0e6e2206720689d66899042"
MAX_ARCHIVE = 24 << 20
MAX_DATA = 96 << 20
MEMBER = re.compile(r"docs/(performance-reports|evidence)/[a-zA-Z0-9_+./-]{1,220}\.(json|csv)")
KEY = re.compile(r"(?:[a-zA-Z_][a-zA-Z0-9_:-]{0,95}|[0-9]{1,5})")
DIGEST = re.compile(r"[a-f0-9]{40}|[a-f0-9]{64}")
LABEL = re.compile(
    r"v\d+m\d+-k\d+-g\d+|file-warm|memory-resident|point|lifecycle|lookup|"
    r"point-latency|scan|open|wall|cpu|p99_ns|p95_ns|small|True|False|"
    r"hub|large16|normal128|metadata512_spill|chain|overlap|metadata128|all2|"
    r"count1|count8|page8|AB|BA|original|two|single|success|failure|passed|failed|"
    r"true|false|ok|OK|PASS|FAIL|complete|error|skipped|ignored|partial|unknown|"
    r"x86_64|x86-64|amd64|aarch64|arm64|Linux|linux|raw|production|release|"
    r"debug|ext4|ms|us|ns|s|bytes|baseline|candidate|control|cold|warm|redacted"
)
NUMBER = re.compile(r"(?:[-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?|\d+(?:\|\d+)+)")


def project(value, field=""):
    if isinstance(value, list):
        return [project(v, field) for v in value]
    if isinstance(value, dict):
        out = {}
        for i, (k, v) in enumerate(value.items()):
            # Some diagnostic maps use absolute paths as keys.
            key = k if KEY.fullmatch(k) else f"entry_{i}"
            while key in out:
                key += "_"
            out[key] = project(v, key)
        return out
    if isinstance(value, str):
        return value if LABEL.fullmatch(value) or DIGEST.fullmatch(value) else "redacted"
    if field.lower() in {"pid", "mainpid", "uid", "gid", "ppid", "port", "ip", "inode"}:
        return None
    return value


def project_csv(data):
    rows = csv.reader(io.StringIO(data.decode("utf-8")))
    header = next(rows)
    if not header or not all(KEY.fullmatch(k) for k in header):
        raise ValueError("Unreviewed CSV header")
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(header)
    for row in rows:
        if len(row) != len(header):
            raise ValueError("Unexpected CSV shape")
        writer.writerow([v if not v or NUMBER.fullmatch(v) or LABEL.fullmatch(v) else "redacted" for v in row])
    return out.getvalue().encode()


def build(path):
    files = {}
    size = 0
    if path.stat().st_size > MAX_ARCHIVE:
        raise ValueError("Input exceeds archive cap")
    with tarfile.open(path, "r|gz") as source:
        for entry in source:
            if entry.isdir():
                continue
            if not entry.isfile() or entry.size > 8 << 20 or len(files) >= 1024:
                raise ValueError("Unsupported archive entry")
            if entry.name.endswith(".py"):
                continue
            if (not MEMBER.fullmatch(entry.name) or ".." in entry.name.split("/")
                    or Path(entry.name).as_posix() != entry.name or entry.name in files):
                raise ValueError("Unreviewed evidence path")
            size += entry.size
            if size > MAX_DATA:
                raise ValueError("Evidence exceeds expansion limit")
            raw = source.extractfile(entry).read()
            if entry.name.endswith(".csv"):
                result = project_csv(raw)
            else:
                value = project(json.loads(raw))
                result = (json.dumps(value, separators=(",", ":"), allow_nan=False) + "\n").encode()
            files[entry.name] = result
    if {k.split("/")[1] for k in files} != {"performance-reports", "evidence"}:
        raise ValueError("Both evidence collections are required")
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", filename="", mtime=0, compresslevel=6) as zipped:
        with tarfile.open(fileobj=zipped, mode="w|", format=tarfile.GNU_FORMAT) as out:
            for name, body in sorted(files.items()):
                item = tarfile.TarInfo(name)
                item.size = len(body)
                item.mode = 0o644
                out.addfile(item, io.BytesIO(body))
    return buffer.getvalue()


def validate(blob, inspect):
    if len(blob) > MAX_ARCHIVE or hashlib.sha256(blob).hexdigest() != APPROVED_SHA256:
        raise ValueError("Unapproved public evidence digest")
    groups = set()
    total = 0
    seen = set()
    with tarfile.open(fileobj=io.BytesIO(blob), mode="r|gz") as archive:
        for entry in archive:
            match = MEMBER.fullmatch(entry.name)
            total += entry.size
            if (not match or not entry.isfile() or entry.mode != 0o644 or entry.size > 8 << 20
                    or entry.uid or entry.gid or entry.uname or entry.gname or entry.mtime
                    or entry.name in seen or ".." in entry.name.split("/") or total > MAX_DATA):
                raise ValueError("Invalid public evidence member")
            groups.add(match[1])
            seen.add(entry.name)
            body = archive.extractfile(entry).read()
            if inspect(entry.name.encode(), body, evidence=True):
                raise ValueError("Private material in evidence")
            if match[2] == "json":
                data = json.loads(body)
                if project(data) != data:
                    raise ValueError("Unprojected evidence value")
            elif project_csv(body) != body:
                raise ValueError("Unprojected CSV value")
    if len(groups) != 2:
        raise ValueError("Missing evidence group")
    print(f"Verified {len(seen)} sanitized evidence files")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    result = build(args.source)
    with args.output.open("xb") as output:
        output.write(result)
    print(hashlib.sha256(result).hexdigest())
