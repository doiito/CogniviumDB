"""Private-directory external run sync diagnosis; never performance certification."""
import argparse
from collections import defaultdict
import json
import os
from pathlib import Path, PurePosixPath
import re

import cargo_artifact
import retention_pair_acceptance as paired
from retention_deadline_trace import bounded_text, classify, parse_sync

from file_sha256 import sha256_stream

RUN = re.compile(r"run-([0-9]{20})\.cgs")
WORKSPACE = re.compile(r"\.cognivium-sort-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def private_root(value):
    paired.require(isinstance(value, str) and 1 < len(value.encode("utf-8")) <= 4096
                   and value.startswith("/") and not value.startswith("//") and str(PurePosixPath(value)) == value
                   and ".." not in PurePosixPath(value).parts
                   and not any(ord(char) < 32 or ord(char) == 127 for char in value), "invalid private root")
    return value


def baseline_is_clean(root):
    """Bounded inspection of controlled fixture trees; never follows symlinks."""
    seen = 0
    for case in paired.CASES:
        baseline = Path(root) / case / "baseline"
        paired.require(baseline.is_dir() and not baseline.is_symlink() and baseline.resolve() == baseline,
                       "baseline absent or linked")
        pending = [(baseline, 0)]
        while pending:
            directory, depth = pending.pop()
            paired.require(depth <= 16, "baseline depth exceeded")
            with os.scandir(directory) as entries:
                for entry in entries:
                    seen += 1
                    paired.require(seen <= 4096 and not entry.is_symlink(), "baseline oversized or linked")
                    paired.require(not (entry.name.endswith(".cgs") or entry.name.startswith(".cognivium-sort-")),
                                   "baseline contains external runs or workspace")
                    if entry.is_dir(follow_symlinks=False):
                        pending.append((Path(entry.path), depth + 1))
                    else:
                        paired.require(entry.is_file(follow_symlinks=False), "baseline special entry")
    return seen


def stats(calls):
    return {"calls": len(calls), "sum_ns": sum(call.duration_ns for call in calls),
            "maximum_ns": max((call.duration_ns for call in calls), default=0),
            "tids": sorted({call.tid for call in calls})}


def diagnose(frames, calls, root):
    root = private_root(root)
    validated = paired.validate(frames)
    paired.require(validated["mode"] == "smoke", "diagnosis requires separate six-arm smoke")
    paired.require(frames[0]["opt_level"] == "3" and frames[0]["debug_assertions"] is False
                   and frames[0]["source_dirty"] == "false", "diagnostic production identity absent")
    paired.require(bool(calls) and all(call.result == 0 for call in calls), "missing or failed sync")
    tids = defaultdict(list)
    for call in calls:
        private_root(call.path)
        tids[call.tid].append(call)
    for events in tids.values():
        events.sort(key=lambda call: call.start_ns)
        paired.require(all(a.end_ns <= b.start_ns for a, b in zip(events, events[1:])),
                       "duplicate or overlapping sync for one TID")
    arms, covered = [], set()
    for frame in frames:
        if frame.get("kind") != "arm":
            continue
        directory = f'{root}/{frame["case"]}/pair-{frame["pair"]:02}-{frame["arm"]}'
        selected = []
        for index, call in enumerate(calls):
            if call.path == directory or call.path.startswith(directory + "/"):
                paired.require(index not in covered, "ambiguous private directory")
                covered.add(index)
                selected.append(call)
        classes, runs, owners, final = defaultdict(list), defaultdict(list), set(), set()
        names = set(frame["report"]["manifest"]["body"]["files"])
        for call in selected:
            path = PurePosixPath(call.path)
            classes[classify(call.path)].append(call)
            if path.name.startswith("run-") and path.name.endswith(".cgs"):
                match = RUN.fullmatch(path.name)
                paired.require(match and WORKSPACE.fullmatch(path.parent.name), "noncanonical run sync")
                runs[str(path.parent)].append(int(match[1]))
            if path.name == "owner.cgm.tmp":
                paired.require(WORKSPACE.fullmatch(path.parent.name) and str(path.parent) not in owners,
                               "invalid or repeated owner sync")
                owners.add(str(path.parent))
            if path.name in names:
                paired.require(path.name not in final, "duplicate final-file sync")
                final.add(path.name)
        external = frame["case"] == "linked-external"
        paired.require(final == names and len(names) == 8, "eight final syncs not proven")
        paired.require(len(runs) == len(owners) == (4 if external else 0), "workspace coverage differs")
        paired.require(set(runs) == owners, "run and owner workspaces differ")
        paired.require(all(sorted(numbers) == list(range(1, 18)) for numbers in runs.values()),
                       "not sixteen initial plus one merged run per table")
        paired.require(frame["report"]["configuration"]["sort_policy"].get("fan_in") == 16,
                       "frozen fan-in differs")
        arms.append({"case": frame["case"], "arm": frame["arm"], "actor_pid": frame["pid"],
                     "build_wall_ns_context_only": frame["report"]["elapsed_ns"],
                     "private_directory_scope_includes_setup_open_verify_report": True,
                     "private_directory_sync": stats(selected),
                     "classes": {name: stats(group) for name, group in sorted(classes.items())},
                     "sort_workspaces": len(runs), "canonical_sort_run_syncs": sum(map(len, runs.values()))})
    return {"schema": 1, "source_revision": validated["source_revision"], "independent_actors": len(arms),
            "arms": arms, "all_trace_sync": stats(calls),
            "outside_private_directories": stats([call for index, call in enumerate(calls) if index not in covered]),
            "performance_certification": False, "default_eligible": False}


def file_digest(path):
    with open(path, "rb") as stream:
        return sha256_stream(stream).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ["series", "trace", "root"]:
        parser.add_argument(name)
    for name in ["cargo-json", "executable", "revision", "expected-executable-sha256"]:
        parser.add_argument("--" + name, required=True)
    args = parser.parse_args()
    paired.require(re.fullmatch(r"[0-9a-f]{40}", args.revision), "invalid expected revision")
    paired.require(re.fullmatch(r"[0-9a-f]{64}", args.expected_executable_sha256), "invalid expected program hash")
    root = private_root(args.root)
    paired.require(str(Path(root).resolve()) == root, "noncanonical root")
    baseline_entries = baseline_is_clean(root)
    with open(args.cargo_json) as stream:
        artifact = cargo_artifact.select(stream, "cogniviumdb", "lib-test", detailed=True)
    paired.validate_artifact(artifact, args.executable)
    paired.require(file_digest(args.executable) == args.expected_executable_sha256, "actual program differs")
    result = diagnose(paired.load(args.series), parse_sync(bounded_text(args.trace)), root)
    paired.require(result["source_revision"] == args.revision, "compiled revision differs")
    result.update({"executable_sha256": args.expected_executable_sha256,
                   "series_sha256": file_digest(args.series), "trace_sha256": file_digest(args.trace),
                   "baseline_entries_checked": baseline_entries})
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, TypeError, KeyError, UnicodeError) as failure:
        print(f"external sync diagnosis rejected: {failure}")
        raise SystemExit(1)
