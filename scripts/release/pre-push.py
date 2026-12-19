#!/usr/bin/env python3
"""Check outgoing public commits using a trusted local copy of the export rules.

Install this script as the executable pre-push hook. Copy the reviewed
check-public-export.py and public_evidence.py into cognivium-public/ next to
that hook. Update the trusted copies after reviewing changes to the rules.
"""
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent
GUARD = ROOT / "cognivium-public" / "check-public-export.py"


def git(*args):
    return subprocess.check_output(["git", *args]).strip()


def main():
    remote = sys.argv[2].rstrip("/").lower()
    if not re.search(r"(?:^|[@/])github\.com(?::\d+)?[:/]doiito/cogniviumdb(?:\.git)?$", remote):
        return
    os.environ["GIT_NO_REPLACE_OBJECTS"] = "1"
    checked = set()
    with tempfile.TemporaryDirectory(prefix="cognivium-export-") as tmp:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(tmp) / "index"))
        for line in sys.stdin.buffer:
            _, local, dest, old = line.split()
            if not local.strip(b"0"):
                continue
            while git("cat-file", "-t", local) == b"tag":
                subprocess.run([sys.executable, "-B", str(GUARD), "--metadata", local, dest], check=True)
                local = git("cat-file", "-p", local).splitlines()[0].split()[1]
            if git("cat-file", "-t", local) != b"commit":
                sys.exit("Public Git updates must resolve to commits")
            exclusions = [b"^" + old] if old.strip(b"0") else ["--not", "--remotes=origin"]
            commits = git("rev-list", local, *exclusions).splitlines()
            for commit in dict.fromkeys([local, *commits]):
                subprocess.run([sys.executable, "-B", str(GUARD), "--metadata", commit, dest], check=True)
                if commit in checked:
                    continue
                checked.add(commit)
                subprocess.run(["git", "read-tree", commit], env=env, check=True)
                subprocess.run([sys.executable, "-B", str(GUARD)], env=env, check=True)


if __name__ == "__main__":
    main()
