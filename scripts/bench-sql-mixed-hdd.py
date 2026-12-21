#!/usr/bin/env python3
"""Linux cold reopen and synchronized SQL/point/recall diagnostic."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
from threading import Barrier
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk/python/src"))
from cogniviumdb import Client, ClientConfig  # noqa: E402


def require(check, message):
    if not check:
        raise RuntimeError(message)


def emit(phase, **values):
    print(json.dumps({"phase": phase, **values}, sort_keys=True), flush=True)


def counters(pid):
    raw = (Path("/proc") / str(pid) / "io").read_text()
    return {k: int(v) for k, v in (s.split(":") for s in raw.splitlines())
            if k in ("syscr", "rchar", "read_bytes", "write_bytes")}


def report(pid, phase, before, start, **extra):
    elapsed = time.perf_counter_ns() - start
    io = counters(pid)
    status = (Path("/proc") / str(pid) / "status").read_text()
    peak = next(int(s.split()[1]) for s in status.splitlines() if s.startswith("VmHWM:"))
    emit(phase, hwm_kib=peak, us=elapsed // 1000,
         io={key: io[key] - before.get(key, 0) for key in io}, **extra)


def pressure_check(root):
    for mount in (Path("/"), root):
        fs = os.statvfs(mount)
        require(fs.f_bavail * fs.f_frsize >= 20 << 30, "low disk capacity")


def release_files(root, known=None):
    # Only our private scratch data. At readiness skip new or changed files,
    # including mutable WAL/manifest generations, and do not sync live data.
    stable = {}
    count, size = 0, 0
    for path in root.rglob("*"):
        entry = path.lstat()
        if stat.S_ISDIR(entry.st_mode):
            continue
        require(stat.S_ISREG(entry.st_mode) and entry.st_nlink == 1, "unsafe data entry")
        identity = (entry.st_dev, entry.st_ino, entry.st_ctime_ns,
                    entry.st_mtime_ns, entry.st_size)
        if known is not None and known.get(path) != identity:
            continue
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
        try:
            require(os.path.samestat(entry, os.fstat(fd)), "file changed during reopen")
            if known is None:
                os.fsync(fd)
            stable[path] = identity
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        finally:
            os.close(fd)
        count += 1
        size += entry.st_size
    require(size > 0, "no persisted database")
    emit("eviction_requested" if known is None else "post_ready_eviction_requested",
         files=count, bytes=size)
    return stable


@contextmanager
def serve(binary, data, phase):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    env = dict(os.environ, COGNIVIUM_API_KEYS="analytics-key=tenant-a",
               COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS="0")
    start = time.perf_counter_ns()
    server = subprocess.Popen(
        [binary, "serve", "--data-dir", data, "--listen", f"127.0.0.1:{port}"],
        env=env, stdout=sys.stderr,
    )
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        deadline = time.monotonic() + 300
        while True:
            require(server.poll() is None, "server exited before readiness")
            try:
                with opener.open(origin + "/health/ready", timeout=2) as response:
                    if response.status == 200:
                        break
            except OSError:
                pass
            require(time.monotonic() < deadline, "server readiness timeout")
            time.sleep(0.1)
        report(server.pid, phase, {}, start)
        yield server.pid, ClientConfig(origin, "analytics-key", request_timeout=30,
                                       allow_insecure_loopback=True)
    finally:
        if server.poll() is None:
            server.terminate()
        server.wait(timeout=120)
    require(server.returncode == 0, "unclean shutdown")


def seed(client, data, n):
    ids = []
    for i in range(n):
        if i % 1000 == 0:
            pressure_check(data)
            emit("progress", committed=i)
        receipt = client.ingest(
            {"subject": f"item-{i}", "predicate": "status",
             "object": {"type": "string", "value": "active"}, "valid_from": 0,
             "confidence": 0.98, "text": f"知识图谱 analytics batch{i % 101}",
             "attributes": {"price": i}, "embedding": [1.0, 0.0],
             "evidence": {"artifact_uri": f"urn:source:{i}",
                          "content_hash": f"sha256:source-{i}",
                          "locator": "line:1", "trust": 0.97}},
            idempotency_key=f"item-{i}",
        )
        require(len(receipt["claimIds"]) == 1, "incorrect insert result")
        ids.extend(receipt["claimIds"])
    require(len(set(ids)) == n, "duplicate claim identity")
    return ids, receipt["commitSeq"]


def quantiles(samples):
    values = sorted(samples)
    return {f"p{p}_us": values[math.ceil(p * len(values) / 100) - 1] // 1000
            for p in (50, 95, 99)}


def exercise(pid, config, ids, head, samples):
    n = len(ids)
    sql = dict(valid_time=1, snapshot_seq=head, max_rows=1, deadline_ms=30000)
    recall = dict(
        sql,
        sql=("SELECT count(*) FROM retrieval_hits h "
             "JOIN claim_evidence e ON e.claim_id=h.id JOIN claims c ON c.id=e.claim_id"),
        max_scan_rows=5,
        retrieval=dict(query="analytics", query_vector=[1.0, 0.0], max_candidates=5,
                       max_evidence=5, deadline_ms=30000),
    )
    window = dict(sql, max_scan_rows=n, sql=(
        "SELECT SUM(visible_count) FROM cdb_visible_counts('claims',-4,9996,1)"))
    price = dict(sql, max_scan_rows=n, claim_attributes={"price": "uint64"},
                 sql='SELECT SUM("attr.price") FROM claims WHERE "attr.price" BETWEEN 1 AND 10')

    def op(client, kind, i):
        if kind == "point":
            key = ids[(7919 * i) % n].replace("'", "''")
            query = dict(cypher=f"MATCH (c:Claim) WHERE c.id = '{key}' RETURN COUNT(*)",
                         valid_time=1, max_rows=1, deadline_ms=30000)
            method, expected = client.query, [{"count": 1}]
        else:
            query, expected = {"recall": (recall, [[5]]), "grid": (window, [[n * 9996]]),
                               "price": (price, [[55]])}[kind]
            method = client.query_sql
        begin = time.perf_counter_ns()
        out = method(query)
        elapsed = time.perf_counter_ns() - begin
        require(out["snapshot_seq"] == head and out["rows"] == expected,
                f"{kind} result or snapshot mismatch")
        return elapsed

    with Client(config) as client:
        for stage in ("first_recall", "warm_recall", "first_grid", "warm_grid", "range"):
            kind = "price" if stage == "range" else stage.split("_")[1]
            before, start = counters(pid), time.perf_counter_ns()
            op(client, kind, 0)
            report(pid, stage, before, start)

    for mode, kinds in [("idle", ["point"]), ("mixed", ["point", "grid", "recall"])]:
        gate = Barrier(len(kinds))
        before, start = counters(pid), time.perf_counter_ns()

        def worker(kind):
            try:
                with Client(config) as client:
                    timings = []
                    for i in range(samples):
                        gate.wait(timeout=30)
                        timings.append(op(client, kind, i))
                    return {"raw_ns": timings, **quantiles(timings)}
            except BaseException:
                gate.abort()
                raise

        with ThreadPoolExecutor(max_workers=len(kinds)) as pool:
            futures = {k: pool.submit(worker, k) for k in kinds}
            results = {k: v.result() for k, v in futures.items()}
        report(pid, mode, before, start, results=results)


def post_measure_checks(config, n, head):
    """Write only after all latency windows have closed."""
    with Client(config) as client:
        if n >= 32:
            count = dict(sql="SELECT COUNT(*) FROM claims", valid_time=1, max_rows=1,
                         max_scan_rows=1, deadline_ms=30000)
            require(client.query_sql(count)["rows"] == [[n]], "cached claim count")
            client.ingest(
                {"subject": "extra", "predicate": "status",
                 "object": {"type": "string", "value": "active"}, "valid_from": 0,
                 "confidence": 0.98, "text": "extra", "embedding": [1.0, 0.0],
                 "evidence": {"artifact_uri": "urn:extra", "content_hash": "sha256:extra",
                              "locator": "line:2", "trust": 0.97}},
                idempotency_key="extra",
            )
            require(client.query_sql(dict(count, max_scan_rows=2))["rows"] == [[n + 1]],
                    "changed claim not incrementally visible")
            require(client.query_sql(dict(count, snapshot_seq=head))["rows"] == [[n]],
                    "historical claim summary changed")
        context = client.register_context(
            {"context_id": "urn:ctx", "document": {"@context": {"label": "urn:label"}},
             "actor": "analytics"}, idempotency_key="ctx")
        for doc, node in [
            ("left-doc", {"@id": "urn:x", "urn:link": {"@id": "urn:y"}}),
            ("right-doc", {"@id": "urn:y", "label": "target"}),
        ]:
            client.upsert_semantic_document(
                {"id": doc, "context_hash": context["resource_id"], "deadline_ms": 30000,
                 "document": {"@id": "urn:g", "@graph": [node]}}, idempotency_key=doc)
        edges = client.query_sql({
            "graph": {"documents": ["left-doc", "right-doc"], "graph": "urn:g"},
            "sql": ("SELECT a.subject, b.object_term, b.document_id, b.document_version "
                    "FROM graph_edges a JOIN graph_edges b ON a.object_iri = b.subject "
                    "WHERE a.document_id <> b.document_id AND a.predicate = 'urn:link' "
                    "AND b.predicate = 'urn:label'"),
            "deadline_ms": 30000,
        })
        require(edges["rows"] == [["urn:x", '"target"', "right-doc", 1]],
                "cross-document graph or provenance mismatch")
        emit("post_measure_checks", graph_rows=len(edges["rows"]), claim_delta_checked=n >= 32)


def compare(program, data, role, ids, head, samples):
    pressure_check(data)
    with program.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    emit("comparison", role=role, sha256=digest, bytes=program.stat().st_size,
         head=head, ids_sha256=hashlib.sha256(json.dumps(ids).encode()).hexdigest())
    stable = release_files(data)
    with serve(program, data, "reopen") as (pid, config):
        release_files(data, stable)
        exercise(pid, config, ids, head, samples)
        post_measure_checks(config, len(ids), head)


def copy_closed_fixture(data, destination):
    """Copy the private stopped database, verifying exact bytes before either run."""
    digest = hashlib.sha256()
    for path in sorted(data.rglob("*")):
        entry = path.lstat()
        if stat.S_ISDIR(entry.st_mode):
            continue
        require(stat.S_ISREG(entry.st_mode) and entry.st_nlink == 1, "unsafe fixture")
    shutil.copytree(data, destination, symlinks=True)
    for path in sorted(data.rglob("*")):
        if path.is_dir():
            continue
        relative = path.relative_to(data)
        with path.open("rb") as src, (destination / relative).open("rb") as dst:
            expected = hashlib.file_digest(src, "sha256").digest()
            require(hashlib.file_digest(dst, "sha256").digest() == expected, "copy mismatch")
        digest.update(os.fsencode(relative) + b"\0" + expected)
    emit("verified_fixture", digest=digest.hexdigest())


def isolated_queries(config, pid, ids, head, kind):
    """A fresh server per workload, with a second probe on the same snapshot."""
    request = dict(valid_time=1, snapshot_seq=head, deadline_ms=30000)
    if kind == "grid":
        request.update(max_scan_rows=len(ids), max_rows=1, sql=(
            "SELECT SUM(visible_count) FROM cdb_visible_counts('claims',-4,9996,1)"))
    else:
        retrieval = dict(query="analytics", query_vector=[1.0, 0.0], max_candidates=5,
                         max_evidence=5, deadline_ms=30000)
        if kind == "fallback":
            retrieval["max_index_work"] = 1
        request.update(max_scan_rows=5, max_rows=5, retrieval=retrieval, sql=(
            "SELECT h.hit_rank,h.id,h.score,h.fulltext,h.vector_exact,e.evidence_id "
            "FROM retrieval_hits h JOIN claim_evidence e ON e.claim_id=h.id "
            "JOIN claims c ON c.id=e.claim_id ORDER BY h.hit_rank"))
    with Client(config) as client:
        expected = None
        for temperature in ("first", "second"):
            before, start = counters(pid), time.perf_counter_ns()
            out = client.query_sql(request)
            report(pid, "isolated_" + temperature, before, start, kind=kind)
            rows = out["rows"]
            require(out["snapshot_seq"] == head, "different snapshot")
            if kind == "grid":
                require(rows == [[len(ids) * 9996]], "different visible count")
            else:
                require(out["retrieval"]["degraded"] == (kind == "fallback"),
                        "unexpected index path")
                require(len(rows) == 5 and [row[0] for row in rows] == list(range(1, 6))
                        and len({row[1] for row in rows}) == 5
                        and all(row[1] in ids and row[3] and row[4] and row[5] for row in rows),
                        "invalid ranking or provenance")
            actual = [rows, out.get("retrieval")]
            require(expected is None or actual == expected, "repeat mismatch")
            expected = actual
    emit("isolated_result", kind=kind, result=expected)
    return expected


def isolated_runs(programs, data, ids, head, repeats):
    expected = {}
    for trial in range(repeats):
        for kind in ("recall", "grid", "fallback"):
            for role, program in programs[::(-1 if trial % 2 else 1)]:
                pressure_check(data)
                with tempfile.TemporaryDirectory(dir=data.parent) as scratch:
                    copy = Path(scratch) / "isolated"
                    emit("isolated", role=role, kind=kind, trial=trial)
                    copy_closed_fixture(data, copy)
                    stable = release_files(copy)
                    with serve(program, copy, "isolated_reopen") as (pid, config):
                        release_files(copy, stable)
                        result = isolated_queries(config, pid, ids, head, kind)
                    require(expected.setdefault(kind, result) == result, "cross-run mismatch")


def run(binary, rows, samples, baseline=None, isolated=0):
    target = ROOT / "target"
    pressure_check(target)
    with binary.open("rb") as program:
        digest = hashlib.file_digest(program, "sha256").hexdigest()
    emit("inputs", sha256=digest, rows=rows, samples=samples, device=os.stat(target).st_dev)
    with tempfile.TemporaryDirectory(prefix="sql-hdd-", dir=target) as scratch:
        data = Path(scratch) / "data"
        with serve(binary, data, "create") as (pid, config):
            before, start = counters(pid), time.perf_counter_ns()
            with Client(config) as writer:
                ids, head = seed(writer, data, rows)
            report(pid, "seed", before, start, head=head)
        pressure_check(data)
        start = time.perf_counter_ns()
        checkpoint = subprocess.check_output([binary, "checkpoint", "--data-dir", data])
        require(isinstance(json.loads(checkpoint), dict), "invalid checkpoint report")
        emit("checkpoint", us=(time.perf_counter_ns()-start)//1000,
             report_sha256=hashlib.sha256(checkpoint).hexdigest())
        if isolated:
            programs = [("candidate", binary)]
            if baseline:
                programs.insert(0, ("baseline", baseline))
            for role, program in programs:
                with program.open("rb") as stream:
                    emit("isolated_program", role=role,
                         sha256=hashlib.file_digest(stream, "sha256").hexdigest())
            isolated_runs(programs, data, ids, head, isolated)
        if baseline:
            pressure_check(data)
            copy = Path(scratch) / "baseline"
            copy_closed_fixture(data, copy)
            compare(baseline, copy, "baseline", ids, head, samples)
        compare(binary, data, "candidate", ids, head, samples)
    emit("completed", rows=rows, samples=samples)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("--baseline", type=Path, help="compare on an identical checkpoint copy")
    parser.add_argument("--rows", type=int, default=10000)
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--isolated", type=int, default=0,
                        help="additional independent reopen trials per workload and binary")
    args = parser.parse_args()
    require(11 <= args.rows <= 1_000_000 and 1 <= args.samples <= 10000, "invalid scale")
    require(0 <= args.isolated <= 100, "invalid trial count")
    run(args.binary.resolve(strict=True), args.rows, args.samples,
        args.baseline.resolve(strict=True) if args.baseline else None, args.isolated)
