#!/usr/bin/env python3
"""Run the frozen native harness and verify every Chinese retrieval observation."""

import argparse
from collections import Counter
import json
import math
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

from lib.file_sha256 import sha256_stream

ROOT = Path(__file__).resolve().parents[1]
GIB = 1 << 30
MODES = ("bm25", "dense", "sparse", "bm25_dense", "hybrid")
PHASES = ("first", "repeat", "reopen")
CASE = "bench::chinese_retrieval_load"
CATEGORIES = (
    "person",
    "case",
    "entity",
    "term",
    "paraphrase",
    "traditional",
    "identity",
    "mixed",
    "repeat",
    "long",
)


def require(value, why):
    if not value:
        raise ValueError(why)


def sha(path):
    with path.open("rb") as f:
        return sha256_stream(f).hexdigest()


def capacity(tmp, reserve):
    for path, needed in (
        (ROOT, 20 * GIB),
        (Path("/var/tmp"), 20 * GIB),
        (tmp, 20 * GIB + reserve),
    ):
        free = shutil.disk_usage(path).free
        require(
            free >= needed, f"low free space {path} available={free} required={needed}"
        )
    fs = subprocess.check_output(["stat", "-f", "-c", "%T", tmp], text=True).strip()
    require(
        fs not in {"tmpfs", "ramfs"},
        f"persistent benchmark directory required, got {fs}",
    )
    return fs


def check_metrics(record, k, rounds):
    n = len(CATEGORIES) * rounds
    samples = record["samples"]
    summary = record["summary"]
    require(len(samples) == summary["n"] == n, "incomplete observations")
    times = sorted(row["us"] for row in samples)
    for offset in range(0, n, len(CATEGORIES)):
        categories = Counter(
            row["category"] for row in samples[offset : offset + len(CATEGORIES)]
        )
        require(categories == Counter(CATEGORIES), "invalid probe categories")
    require(summary["max_us"] == times[-1], "incorrect maximum")
    require(
        summary["top1"] == sum(s["quality"]["ranks"][:1] == [1] for s in samples),
        "incorrect top1",
    )
    for name, pct, minimum in [
        ("p50_us", 500, 1),
        ("p95_us", 950, 1),
        ("p99_us", 990, 100),
        ("p999_us", 999, 1000),
    ]:
        expected = times[math.ceil(n * pct / 1000) - 1] if n >= minimum else None
        require(summary[name] == expected, f"incorrect {name}")
    for name in ("work", "logical_bytes"):
        require(summary[name] == sum(row[name] for row in samples), f"incorrect {name}")
    for name in ("read_bytes", "write_bytes", "rchar", "wchar"):
        require(
            summary[name] == sum(row["io"][name] for row in samples),
            f"incorrect {name}",
        )
    for row in samples:
        check_quality(row, k)
    for name, field in (("recall", "recall"), ("mrr", "reciprocal"), ("ndcg", "ndcg")):
        mean = sum(row["quality"][field] for row in samples) / n
        require(math.isclose(mean, summary[name], abs_tol=1e-12), f"incorrect {name}")


def check_quality(row, k):
    q = row["quality"]
    ranks = q["ranks"]
    require(
        ranks == sorted(set(ranks)) and all(1 <= v <= k for v in ranks),
        "invalid ranks",
    )
    total = q["relevant"]
    require(
        total == (2 if row["category"] == "repeat" else 1) and total >= len(ranks),
        "invalid answer count",
    )

    def discount(rank):
        return 1 / math.log2(1 + rank)

    ideal = sum(map(discount, range(1, min(k, total) + 1)))
    for key, value in (
        ("recall", len(ranks) / total),
        ("reciprocal", 1 / ranks[0] if ranks else 0),
        ("ndcg", sum(map(discount, ranks)) / ideal),
    ):
        require(math.isclose(value, q[key], abs_tol=1e-12), f"invalid {key}")


STUDY_MODES = (*MODES, "hybrid16", "sparse_weight3", "lexical_sparse", "planned")


def expected_rows(category, holdout):
    offset = (2 * CATEGORIES.index(category) + int(holdout)) * 3
    return [offset, offset + 1] if category == "repeat" else [offset]


def check_order(order, rows, maximum):
    require(
        len(order) <= maximum
        and all(type(v) is int and 0 <= v < rows for v in order)
        and len(set(order)) == len(order),
        "invalid corpus order",
    )


def check_oracle(oracle, args, dense):
    require(oracle["rows"] == args.rows and oracle["payload"] > 0, "invalid exact scan")
    truth = oracle["truth"]
    require(
        Counter(t["category"] for t in truth) == Counter(CATEGORIES), "missing truth"
    )
    for t in truth:
        category = t["category"]
        labels = expected_rows(category, args.split == "holdout")
        require(t["relevant"] == labels, "incorrect relevance IDs")
        exact, ann = t["exact"], t["ann"]
        check_order(exact, args.rows, 32)
        check_order(ann, args.rows, 32)
        require(
            len(exact) == 32 and ann[:10] == dense[category], "invalid dense replay"
        )
        for k in (10, 32):
            require(
                len(set(exact[:k]) & set(ann[:k])) == t[f"overlap{k}"],
                "incorrect overlap",
            )
        ranks = [i + 1 for i, row in enumerate(exact[:10]) if row in labels]
        require(ranks == t["quality"]["ranks"], "incorrect exact ranks")
        check_quality({"quality": t["quality"], "category": category}, 10)


def check_fulltext_provider(plan, index, requested):
    provider = {"memory": "builtin.bm25", "paged": "builtin.bm25.paged"}[requested]
    timings = index.get("provider_us", {})
    require(
        plan.get("fulltext") == provider
        and set(timings) == {provider, "builtin.ann", "builtin.sparse.paged"}
        and all(type(value) is int and value > 0 for value in timings.values()),
        "fulltext provider or measured build stages do not match",
    )


def check_writes(writes, slow, args):
    width = partition_width(args.rows, args.layout)
    observations = []
    require(len(writes) == math.ceil(args.rows / width), "missing write sample set")
    expected = {}
    for i, part in enumerate(writes):
        start = i * width
        end = min(args.rows, start + width)
        batch = part["batch_us"]
        require(
            part["end"] == end and len(batch) == math.ceil((end - start) / 64),
            "incomplete write timings",
        )
        for j, us in enumerate(batch):
            require(type(us) is int and us >= 0, "invalid write latency")
            observations.append(us)
            if us >= 500_000:
                expected[start + j * 64] = us
    for event in slow:
        require(
            not event["failed"]
            and expected.pop(event["offset"], None) == event["elapsed_us"],
            "invalid slow batch",
        )
    require(not expected, "missing slow batch")
    observations.sort()
    n = len(observations)
    activity = [part["activity"] for part in writes if "activity" in part]
    require(not activity or len(activity) == len(writes), "missing storage activity")
    for counters in activity:
        require(
            isinstance(counters, dict)
            and all(type(n) is int and n >= 0 for n in counters.values())
            and 0 <= counters.get("durable", -1) <= counters.get("head", -1)
            and counters.get("worker_errors") == 0,
            "invalid storage activity or worker failure",
        )
    return {
        "activity": activity,
        "n": n,
        "max_us": observations[-1],
        "p50_us": observations[math.ceil(n / 2) - 1],
        "p99_us": observations[math.ceil(n * 0.99) - 1] if n >= 100 else None,
        "p999_us": observations[math.ceil(n * 0.999) - 1] if n >= 1000 else None,
        "slow": slow,
    }


def check_study(study, args, events, answers):
    require(
        args.layout == "single" and study["snapshot"] == events["ZH_INDEX"]["snapshot"],
        "invalid study view",
    )
    calibration = study["calibration"]
    plan = events["ZH_PLAN"]
    peaks = calibration["peak_us"]
    require(
        calibration["split"] == "dev"
        and len(peaks) == 3
        and all(isinstance(v, int) and v >= 0 for v in peaks)
        and calibration["target_us"] == max(1, peaks[2], sum(peaks) * 3 // 4)
        and re.fullmatch("[0-9a-f]{64}", calibration["labels"])
        and (calibration["labels"] == plan["labels"]) == (args.split == "dev"),
        "invalid calibration",
    )
    selected = study["channels"]
    require(
        len(selected) == 3
        and selected[2] == 32
        and set(selected) <= {0, 32}
        and sum(t for n, t in zip(selected, peaks) if n) <= calibration["target_us"],
        "invalid route",
    )
    variants = study["variants"]
    require(set(variants) == set(STUDY_MODES), "incomplete study")
    for mode, event in variants.items():
        check_metrics(event, 10, args.repeats)
        orders = event["orders"]
        require(set(orders) == set(CATEGORIES), "missing corpus order")
        stable = {}
        for row in event["samples"]:
            category = row["category"]
            order = orders[category]
            check_order(order, args.rows, 10)
            labels = expected_rows(category, args.split == "holdout")
            ranks = [i + 1 for i, v in enumerate(order) if v in labels]
            require(ranks == row["quality"]["ranks"], "invalid order relevance")
            require(
                0 <= row["work"] <= plan["index_work"]
                and 0 <= row["logical_bytes"] <= plan["index_io_bytes"],
                "study budget exceeded",
            )
            current = row["ordered_ids"], row["quality"]
            require(
                re.fullmatch("[0-9a-f]{64}", current[0])
                and stable.setdefault(category, current) == current
                and (mode not in MODES or answers[mode, category] == current),
                "changed study order",
            )
    check_oracle(study["oracle"], args, variants["dense"]["orders"])
    return {
        **study,
        "variants": {
            mode: {k: v for k, v in event.items() if k != "samples"}
            for mode, event in variants.items()
        },
    }


def check_ann_pair(pair, args, events, answers):
    old = events["ZH_INDEX"]["generations"]
    new = pair["generations"]
    require(
        pair.get("algorithm") == "builtin.vector.graph.stratified"
        and type(new.get("vector")) is int
        and new["vector"] > old["vector"]
        and new == {**old, "vector": new["vector"]}
        and all(
            type(pair.get(k)) is int and pair[k] > 0
            for k in ("rebuild_us", "reopen_us", "lease_us")
        ),
        "invalid ANN generation change",
    )
    plan = events["ZH_PLAN"]
    next_answers = {}
    for phase in ("previous", "first"):
        require(set(pair[phase]) == set(MODES), "incomplete ANN replay")
        for mode, samples in pair[phase].items():
            require(
                Counter(s["category"] for s in samples) == Counter(CATEGORIES),
                "missing ANN replay category",
            )
            for row in samples:
                check_quality(row, plan["k"])
                require(
                    0 <= row["work"] <= plan["index_work"]
                    and 0 <= row["logical_bytes"] <= plan["index_io_bytes"],
                    "ANN replay budget exceeded",
                )
                key = mode, row["category"]
                current = row["ordered_ids"], row["quality"]
                if phase == "previous" or mode in ("bm25", "sparse"):
                    require(answers[key] == current, "changed fixed ANN replay")
                if phase == "first":
                    next_answers[key] = current
    before = events["ZH_INDEX"]["snapshot"]
    after = pair["snapshot"]
    require(
        after == before + 2 and pair["reopened_snapshot"] == after,
        "unexpected ANN catalog change",
    )
    reference = events["study"]["oracle"]["input_digest"]
    require(
        re.fullmatch("[0-9a-f]{64}", reference)
        and reference == pair["study"]["oracle"]["input_digest"],
        "changed dense input",
    )
    migrated = {
        **events,
        "ZH_INDEX": {**events["ZH_INDEX"], "snapshot": after, "generations": new},
    }
    new_study = check_study(pair["study"], args, migrated, next_answers)

    def exact(study):
        return {row["category"]: row["exact"] for row in study["oracle"]["truth"]}

    require(exact(new_study) == exact(events["study"]), "changed exact ANN reference")
    return {
        **{k: v for k, v in pair.items() if k not in ("previous", "first")},
        "study": new_study,
    }


def partition_width(rows, layout):
    if layout == "single":
        require(rows <= 100_000, "single sparse generation exceeds 100000 documents")
        return rows
    require(layout == "sparse-partitions", "unknown layout")
    return min(rows // 2, 10_000)


def check_partitions(events, partitions, args):
    width = partition_width(args.rows, args.layout)
    count = math.ceil(args.rows / width)
    plan = events["ZH_PLAN"]
    require(plan["layout"] == args.layout, "incorrect layout")
    if args.layout == "single":
        require(not partitions, "unexpected partition")
        return 1
    require(
        plan["measurement"] == "sum_of_independent_requests"
        and plan["partitions"] == count
        and plan["partition_rows"] == width,
        "invalid partition plan",
    )
    require(len(partitions) == count, "incomplete partition log")
    for i, shard in enumerate(partitions):
        require(
            shard["id"] == i
            and shard["start"] == i * width
            and shard["end"] == min(args.rows, (i + 1) * width),
            "incorrect partition range",
        )
        require(
            shard["snapshot"] == shard["reopen"]
            and shard["calls"] == len(CATEGORIES) * (args.repeats + 2),
            "incomplete partition execution",
        )
    require(
        events["ZH_INDEX"]["generations"] == [p["generation"] for p in partitions]
        and events["ZH_INDEX"]["snapshot"] == [p["snapshot"] for p in partitions],
        "partition identity mismatch",
    )
    events["partitions"] = partitions
    return count


def parse_result(log, args):
    events = {}
    results = {}
    partitions = []
    writes = []
    slow = []
    passed = 0
    with log.open(encoding="utf8") as lines:
        for line in lines:
            passed += int(
                line.startswith("test result: ok. 1 passed; 0 failed; 0 ignored;")
            )
            if "ZH_" not in line:
                continue
            key, _, data = line[line.index("ZH_") :].partition(" ")
            if key not in {
                "ZH_PLAN",
                "ZH_LOAD",
                "ZH_INDEX",
                "ZH_REOPEN",
                "ZH_RESULT",
                "ZH_PARTITION",
                "ZH_STUDY",
                "ZH_ANN_PAIR",
                "ZH_WRITES",
                "ZH_BATCH",
            }:
                continue
            event = json.loads(data)
            if key == "ZH_WRITES":
                writes.append(event)
            elif key == "ZH_BATCH":
                slow.append(event)
            elif key == "ZH_PARTITION":
                partitions.append(event)
            elif key == "ZH_RESULT":
                pair = (event["phase"], event["mode"])
                require(pair not in results, "duplicate result")
                results[pair] = event
            else:
                require(key not in events, f"duplicate {key}")
                events[key] = event
    require(passed == 1, "missing or duplicate successful test")
    study = events.pop("ZH_STUDY", None)
    pair = events.pop("ZH_ANN_PAIR", None)
    compare_ann = getattr(args, "compare_ann", False)
    require(
        (pair is not None) == compare_ann
        and events.get("ZH_PLAN", {}).get("compare_ann", False) == compare_ann
        and (not compare_ann or study is not None),
        "missing or unexpected ANN pair",
    )
    requested = getattr(args, "study", False)
    require(
        (study is not None) == requested
        and events.get("ZH_PLAN", {}).get("study", False) == requested,
        "missing or unexpected study",
    )
    require(
        set(events) == {"ZH_PLAN", "ZH_LOAD", "ZH_INDEX", "ZH_REOPEN"}, "missing stage"
    )
    plan = events["ZH_PLAN"]
    require(
        events["ZH_INDEX"]["snapshot"] == events["ZH_REOPEN"]["snapshot"],
        "reopen changed snapshot",
    )
    require(
        plan["dimensions"] == (1024 if args.encoder == "bge-m3" else 64),
        "wrong dimensions",
    )
    for digest in (plan["labels"], events["ZH_LOAD"]["source"]):
        require(re.fullmatch("[0-9a-f]{64}", digest), "invalid fixture digest")
    require(
        plan["rows"] == events["ZH_LOAD"]["rows"] == args.rows,
        "inconsistent corpus size",
    )
    require(
        plan["repeats"] == args.repeats
        and plan["holdout"] == (args.split == "holdout")
        and plan["real_bge_m3"] == (args.encoder == "bge-m3"),
        "configuration mismatch",
    )
    count = check_partitions(events, partitions, args)
    if args.layout == "single":
        check_fulltext_provider(plan, events["ZH_INDEX"], args.fulltext)
    modes = MODES if args.layout == "single" else ("sparse",)
    require(
        set(results) == {(phase, mode) for phase in PHASES for mode in modes},
        "missing or extra experiment",
    )
    answers = {}
    for (phase, mode), record in results.items():
        check_metrics(record, plan["k"], args.repeats if phase == "repeat" else 1)
        for row in record["samples"]:
            require(
                0 <= row["work"] <= plan["index_work"] * count
                and 0 <= row["logical_bytes"] <= plan["index_io_bytes"] * count,
                "out of budget",
            )
            key = mode, row["category"]
            require(
                re.fullmatch("[0-9a-f]{64}", row["ordered_ids"]),
                "invalid result digest",
            )
            current = row["ordered_ids"], row["quality"]
            require(
                answers.setdefault(key, current) == current, f"unstable ranking {key}"
            )
    events["results"] = {
        phase: {mode: results[phase, mode]["summary"] for mode in modes}
        for phase in PHASES
    }
    events["peak_rss_kib"] = max(
        events["ZH_LOAD"]["peak_rss_kib"],
        *(r["peak_rss_kib"] for r in results.values()),
    )
    if writes or slow or requested:
        events["writes"] = check_writes(writes, slow, args)
    if study is not None:
        events["study"] = check_study(study, args, events, answers)
        events["peak_rss_kib"] = max(events["peak_rss_kib"], study["peak_rss_kib"])
    if pair is not None:
        events["ann_pair"] = check_ann_pair(pair, args, events, answers)
        events["peak_rss_kib"] = max(
            events["peak_rss_kib"], pair["study"]["peak_rss_kib"]
        )
    return events


def revision(out):
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True)

    modified = git("diff", "--name-only", "-z", "HEAD").split("\0")
    other = git("ls-files", "--others", "--exclude-standard", "-z").split("\0")
    return {
        "head": git("rev-parse", "HEAD").strip(),
        "changes": {
            name: sha(ROOT / name) if (ROOT / name).is_file() else None
            for name in sorted(set(modified + other))
            if name and not (ROOT / name).is_relative_to(out)
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--program", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "--rows",
        type=int,
        choices=[256, 10_000, 100_000, 1_000_000, 10_000_000],
        required=True,
    )
    parser.add_argument("--split", choices=["dev", "holdout"], required=True)
    parser.add_argument("--encoder", choices=["synthetic", "bge-m3"], required=True)
    parser.add_argument(
        "--layout", choices=["single", "sparse-partitions"], default="single"
    )
    parser.add_argument("--repeats", default=10, type=int)
    parser.add_argument("--fulltext", choices=["memory", "paged"], default="memory")
    parser.add_argument(
        "--study",
        action="store_true",
        help="include post-reopen exact dense reference and frozen optimizer comparisons",
    )
    parser.add_argument(
        "--compare-ann",
        action="store_true",
        help="rebuild only the vector generation and repeat the study with stratified graph search",
    )
    args = parser.parse_args()
    require(not args.compare_ann or args.study, "ANN comparison requires --study")
    require(
        args.fulltext == "memory" or args.layout == "single",
        "paged fulltext requires a single database",
    )
    require(
        not args.study or args.layout == "single", "study requires a single database"
    )
    require(1 <= args.repeats <= 100, "repeat count out of bounds")
    width = partition_width(args.rows, args.layout)
    require(sys.platform == "linux", "Linux /proc required")
    exe = args.program.resolve(strict=True)
    require(exe.is_file() and sha(exe) == args.sha256, "harness digest mismatch")
    require(exe.name.startswith("native_hybrid-"), "expected the native_hybrid harness")
    target = exe.parents[2]
    owner = (target / "cognivium-worktree-owner.txt").read_text().strip()
    require(Path(owner).resolve() == ROOT, "harness belongs to a different worktree")
    tmp = Path(os.environ["TMPDIR"]).resolve(strict=True)
    reserve = width * (65536 if args.encoder == "bge-m3" else 16384)
    fs = capacity(tmp, reserve)
    if args.encoder == "bge-m3":
        for key in ("COGNIVIUM_BGE_M3", "COGNIVIUM_BGE_ORT"):
            require(Path(os.environ[key]).exists(), f"missing {key}")
    env = {
        **os.environ,
        "TMPDIR": str(tmp),
        "ORT_DISABLE_TELEMETRY": "1",
        "TOKENIZERS_PARALLELISM": "false",
        "OPENBLAS_NUM_THREADS": "1",
        "COGNIVIUM_ZH_ROWS": str(args.rows),
        "COGNIVIUM_ZH_STUDY": "1" if args.study else "0",
        "COGNIVIUM_ZH_COMPARE_ANN": "1" if args.compare_ann else "0",
        "COGNIVIUM_ZH_LAYOUT": args.layout,
        "COGNIVIUM_ZH_FULLTEXT": args.fulltext,
        "COGNIVIUM_ZH_SPLIT": args.split,
        "COGNIVIUM_ZH_ENCODER": args.encoder,
        "COGNIVIUM_ZH_REPEATS": str(args.repeats),
    }
    inventory = subprocess.check_output([exe, "--list"], cwd=ROOT, env=env)
    require((CASE + ": test").encode() in inventory.splitlines(), "missing benchmark")
    out = args.out.resolve()
    out.mkdir(exist_ok=False, parents=True)
    (out / "inventory").write_bytes(inventory)
    log = out / "raw.log"
    command = [
        str(exe),
        "--exact",
        CASE,
        "--ignored",
        "--nocapture",
        "--test-threads=1",
    ]
    record = {
        "program": args.sha256,
        "profile": exe.parents[1].name,
        "command": command,
        "inventory": sha(out / "inventory"),
        "driver": sha(Path(__file__)),
        "tmp": str(tmp),
        "filesystem": fs,
        "rows": args.rows,
        "layout": args.layout,
        "fulltext": args.fulltext if args.layout == "single" else None,
        "study": args.study,
        "compare_ann": args.compare_ann,
        "repeats": args.repeats,
        "split": args.split,
        "encoder": args.encoder,
        "start_time_ns": time.time_ns(),
        "revision": revision(out),
    }
    (out / "run.json").write_text(json.dumps(record, indent=2))
    start = time.monotonic()
    with log.open("xb") as f:
        process = subprocess.run(
            command, cwd=ROOT, env=env, stdout=f, stderr=subprocess.STDOUT
        )
    record.update(
        elapsed_s=time.monotonic() - start, exit_code=process.returncode, log=sha(log)
    )
    (out / "terminal.json").write_text(json.dumps(record, indent=2))
    require(
        process.returncode == 0 and sha(exe) == args.sha256,
        f"benchmark failed, see {log}",
    )
    require(record["revision"] == revision(out), "source changed during benchmark")
    events = parse_result(log, args)
    (out / "results.json").write_text(json.dumps(events, indent=2))
    print(
        json.dumps(
            {
                "directory": str(out),
                "layout": args.layout,
                "elapsed_s": record["elapsed_s"],
                "source": events["ZH_LOAD"]["source"],
                "repeat": events["results"]["repeat"],
            }
        )
    )


if __name__ == "__main__":
    main()
