#!/usr/bin/env python3
"""Check the service-only dependency boundary and report stripped Linux ELF sizes."""

import argparse
import json
from pathlib import Path
import subprocess

from lib.file_sha256 import sha256_stream

ROOT = Path(__file__).resolve().parents[1]
CORE_FEATURES = {"sql", "recursive_protection", "sqlparser", "datafusion-sql"}


def require(value, message):
    if not value:
        raise RuntimeError(message)


def graph(sql):
    cmd = ["cargo", "tree", "--locked", "--offline", "-p", "cogniviumdb",
           "-e", "normal", "--prefix", "none", "--format", "{p}|{f}"]
    if sql:
        cmd.extend(["--features", "sql"])
    packages = {}
    for line in subprocess.check_output(cmd, cwd=ROOT, text=True).splitlines():
        package, flags = line.removesuffix(" (*)").split("|", 1)
        key = " ".join(package.split()[:2])
        packages.setdefault(key, set()).update(filter(None, flags.split(",")))
    return packages


def boundary(default, sql):
    def df(packages):
        return {p: sorted(flags) for p, flags in packages.items()
                if p.split()[0].startswith("datafusion")}

    require(not df(default), "default service unexpectedly depends on DataFusion")
    packages = df(sql)
    core = [flags for p, flags in packages.items() if p.startswith("datafusion ")]
    require(len(core) == 1 and set(core[0]) == CORE_FEATURES,
            f"review changed DataFusion core features {core}")
    return dict(default_packages=len(default), sql_packages=len(sql),
                added_packages=len(sql.keys() - default.keys()), datafusion=packages)


def binary(path):
    with path.open("rb") as src:
        digest = sha256_stream(src).hexdigest()
    sections = {}
    for line in subprocess.check_output(["size", "-A", "-d", str(path)], text=True).splitlines():
        fields = line.split()
        if fields and fields[0] in (".text", ".rodata", ".data", ".symtab", ".debug_info"):
            sections[fields[0]] = int(fields[1])
    require(sections.get(".text") and ".symtab" not in sections and ".debug_info" not in sections,
            f"expected stripped production ELF {path}")
    return dict(sha256=digest, bytes=path.stat().st_size, sections=sections)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--default", type=Path, help="default production service")
    parser.add_argument("--sql", type=Path, help="SQL production service")
    parser.add_argument("--baseline-sql", type=Path, help="require a smaller SQL service")
    args = parser.parse_args()
    report = boundary(graph(False), graph(True))
    if args.default:
        report["default"] = binary(args.default)
    if args.sql:
        report["sql"] = binary(args.sql)
        if args.default:
            require(report["default"]["sha256"] != report["sql"]["sha256"],
                    "default and SQL binaries are identical")
            report["sql_extra_bytes"] = report["sql"]["bytes"] - report["default"]["bytes"]
    if args.baseline_sql:
        require(args.sql, "--baseline-sql requires --sql")
        report["baseline_sql"] = binary(args.baseline_sql)
        report["saved_bytes"] = report["baseline_sql"]["bytes"] - report["sql"]["bytes"]
    print(json.dumps(report, sort_keys=True, indent=2))
    if args.baseline_sql:
        require(report["saved_bytes"] > 0, "SQL binary did not shrink against the supplied baseline")


if __name__ == "__main__":
    main()
