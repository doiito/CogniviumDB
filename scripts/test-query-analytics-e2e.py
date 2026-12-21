#!/usr/bin/env python3
"""Ordinary SQL process, SDK, backup and migration smoke test on persistent storage."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request

from lib.file_sha256 import sha256_stream

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk/python/src"))
from cogniviumdb import AsyncClient, Client, ClientConfig  # noqa: E402


def require(check, message):
    if not check:
        raise RuntimeError(message)


def measure_visibility(pid, config, client, head, claim_id):
    """Warm process comparison. One independent point read per analysis."""
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    proc = Path("/proc") / str(pid)
    times = range(-4, 12)
    point = {
        "cypher": f"MATCH (c:Claim) WHERE c.id = '{claim_id}' RETURN COUNT(*)",
        "valid_time": 1,
        "max_rows": 1,
        "deadline_ms": 30000,
    }
    grid = {
        "sql": "SELECT * FROM cdb_visible_counts('claims', -4, 12, 1) ORDER BY valid_time_ms",
        "snapshot_seq": head,
        "max_scan_rows": 101,
        "max_rows": 16,
        "deadline_ms": 30000,
    }
    expected = [[t, 101 if t >= 0 else 0] for t in times]
    requests = [
        dict(
            point,
            cypher=f"MATCH (c:Claim) AS OF SYSTEM TIME {head} RETURN COUNT(*)",
            valid_time=t,
        )
        for t in times
    ]

    def counters():
        values = {}
        for line in (proc / "io").read_text().splitlines():
            key, raw = line.split(":")
            if key in ("syscr", "rchar", "read_bytes", "write_bytes"):
                values[key] = int(raw)
        return values

    def peak_kib():
        return int(
            next(
                line.split()[1]
                for line in (proc / "status").read_text().splitlines()
                if line.startswith("VmHWM:")
            )
        )

    def quantiles(samples):
        sample = sorted(samples)
        require(len(sample) == 100, "incomplete samples")
        return {f"p{i}_us": sample[i - 1] // 1000 for i in [50, 95, 99]}

    results = {}
    with Client(config) as probe, ThreadPoolExecutor(max_workers=1) as worker:

        def point_read(start):
            start.wait(timeout=30)
            begin = time.perf_counter_ns()
            out = probe.query(point)
            elapsed = time.perf_counter_ns() - begin
            require(out["rows"] == [{"count": 1}], "incorrect point read")
            return elapsed

        for mode in ("idle", "native_16", "grid_16"):
            windows, points = [], []
            for i in range(101):
                if i == 1:
                    before = counters()
                start = Barrier(2)
                pending = worker.submit(point_read, start)
                start.wait(timeout=30)
                begin = time.perf_counter_ns()
                if mode == "native_16":
                    rows = [
                        [t, client.query(req)["rows"][0]["count"]]
                        for t, req in zip(times, requests)
                    ]
                elif mode == "grid_16":
                    rows = client.query_sql(grid)["rows"]
                elapsed = time.perf_counter_ns() - begin
                duration = pending.result()
                if mode != "idle":
                    require(rows == expected, f"{mode} count mismatch")
                if i:
                    points.append(duration)
                    windows.append(elapsed)
            after = counters()
            results[mode] = {
                "point": quantiles(points),
                "server_io": {k: after[k] - before[k] for k in after},
                "server_hwm_kib": peak_kib(),
            }
            if mode != "idle":
                results[mode]["window"] = quantiles(windows)

    maximum = client.query_sql(
        dict(
            grid,
            sql="SELECT sum(visible_count) FROM cdb_visible_counts('claims', -4, 9996, 1)",
        )
    )
    require(maximum["rows"] == [[9996 * 101]], "full time grid incorrect")
    return results


def run(binary, root, measure=False):
    source = root / "database"
    backup = root / "backup"
    env = dict(
        os.environ,
        COGNIVIUM_API_KEYS="analytics-key=tenant-a,other-key=tenant-b",
        COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS="0",
    )
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    server = subprocess.Popen(
        [binary, "serve", "--data-dir", source, "--listen", f"127.0.0.1:{port}"],
        env=env,
        stdout=sys.stderr,
    )
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        deadline = time.monotonic() + 120
        while True:
            require(server.poll() is None, "SQL server exited before readiness")
            try:
                with opener.open(origin + "/health/ready", timeout=2) as response:
                    if response.status == 200:
                        break
            except OSError:
                pass
            require(time.monotonic() < deadline, "server readiness timeout")
            time.sleep(0.1)
        config = ClientConfig(origin, "analytics-key", allow_insecure_loopback=True)
        sql = {
            "sql": "SELECT count(*) FROM claims",
            "valid_time": 1,
            "max_rows": 1,
            "deadline_ms": 30000,
        }
        with Client(config) as client:
            claim_ids = []
            for i in range(101):
                receipt = client.ingest(
                    {
                        "subject": f"item-{i}",
                        "predicate": "status",
                        "object": {"type": "string", "value": "active"},
                        "valid_from": 0,
                        "confidence": 0.98,
                        "text": "知识图谱 analytics",
                        "attributes": {"price": i},
                        "embedding": [1.0, 0.0],
                        "evidence": {
                            "artifact_uri": f"urn:source:{i}",
                            "content_hash": f"sha256:source-{i}",
                            "locator": "line:1",
                            "trust": 0.97,
                        },
                    },
                    idempotency_key=f"item-{i}",
                )
                require(
                    len(receipt["claimIds"]) == 1,
                    "ingest did not publish exactly one fact",
                )
                claim_ids.extend(receipt["claimIds"])
                if i == 99:
                    old_head = receipt["commitSeq"]
            head = receipt["commitSeq"]
            native = client.query(
                {
                    "cypher": "MATCH (c:Claim) RETURN COUNT(*)",
                    "valid_time": 1,
                    "max_rows": 1,
                    "deadline_ms": 30000,
                }
            )
            require(native["rows"] == [{"count": 101}], "unexpected native count")
            require(client.query_sql(sql)["rows"] == [[101]], "truncated SQL count")
            require(
                client.query_sql(dict(sql, snapshot_seq=old_head))["rows"] == [[100]],
                "old snapshot",
            )
            history = client.query_sql(
                dict(
                    sql,
                    sql="SELECT * FROM cdb_visible_counts('claims', -1, 2, 1) ORDER BY valid_time_ms",
                    max_scan_rows=101,
                    max_rows=3,
                )
            )
            require(
                history["rows"] == [[-1, 0], [0, 101], [1, 101]],
                "validity series does not match the pinned snapshot",
            )
            # Repeated keys do not consume extra probes. Limit the scan budget,
            # not the aggregate result, so a full table scan cannot pass.
            keys = [claim_ids[i] for i in (91, 2, 91, 53)]
            members = ", ".join("'" + key.replace("'", "''") + "'" for key in keys)
            selected = client.query_sql(
                dict(
                    sql,
                    sql=f"SELECT count(*) FROM claims WHERE id IN ({members})",
                    max_scan_rows=3,
                )
            )
            require(selected["rows"] == [[3]], "distinct primary key lookup")
            totals = client.query_sql(
                dict(
                    sql,
                    claim_attributes={"price": "uint64"},
                    sql='SELECT sum("attr.price") FROM claims WHERE "attr.price" BETWEEN 5 AND 100',
                )
            )
            require(
                totals["rows"] == [[sum(range(5, 101))]], "typed predicate mismatch"
            )
            joined = client.query_sql(
                dict(
                    sql,
                    sql="SELECT count(*) FROM claims a JOIN claims b ON a.predicate=b.predicate",
                )
            )
            require(joined["rows"] == [[10201]], "join truncated before aggregation")
            retrieval_request = dict(
                sql,
                retrieval={
                    "query": "analytics",
                    "query_vector": [1.0, 0.0],
                    "max_candidates": 5,
                    "max_evidence": 5,
                    "deadline_ms": 30000,
                },
                sql="SELECT count(*) FROM retrieval_hits h JOIN claim_evidence e ON h.id=e.claim_id",
            )
            unused = client.query_sql(dict(retrieval_request, sql="SELECT 1"))
            require(unused.get("retrieval") is None, "unused recall ran")
            hits = client.query_sql(retrieval_request)
            require(
                hits["rows"] == [[5]] and hits["retrieval"]["truncated"],
                "invalid finite retrieval scope",
            )

            facts = client.query_sql(
                dict(
                    retrieval_request,
                    sql="SELECT count(*) FROM retrieval_hits h JOIN claims c ON h.id=c.id",
                    max_scan_rows=5,
                )
            )
            require(facts["rows"] == [[5]], "retrieval key lookup exceeded five probes")

            measurements = (
                measure_visibility(server.pid, config, client, head, claim_ids[0])
                if measure
                else None
            )

        async def check_async():
            async with AsyncClient(
                ClientConfig(origin, "other-key", allow_insecure_loopback=True)
            ) as other:
                require(
                    (await other.query_sql(sql))["rows"] == [[0]], "tenant isolation"
                )

        asyncio.run(check_async())
    finally:
        if server.poll() is None:
            server.terminate()
        server.wait(timeout=120)
    require(server.returncode == 0, "unclean server shutdown")

    def command(*args):
        return json.loads(subprocess.check_output([binary, *args]))

    command("backup", "--data-dir", source, "--output", backup)
    before = command("verify-backup", "--directory", backup)
    require(before["commit_seq"] == head, "backup head mismatch")
    for mode in ("restore", "migrate"):
        output = root / mode
        installed = command(
            mode,
            "--source",
            backup,
            "--output",
            output,
            "--expected-commit-seq",
            str(head),
        )
        require(
            installed["source_manifest_digest"] == before["manifest_digest"],
            "manifest mismatch",
        )
        require(installed["checkpointed"] == (mode == "migrate"), "wrong install mode")
        require(
            command("verify", "--data-dir", output)["commit_seq"] == head,
            "output failed verification",
        )
    require(
        command("verify-backup", "--directory", backup) == before,
        "original backup changed",
    )
    return {
        "source_rows": 101,
        "measurements": measurements,
        "visible_counts": history["rows"],
        "old_rows": 100,
        "join_pairs": 10201,
        "distinct_probes_budget": 3,
        "hits": 5,
        "retrieval_probe_budget": 5,
        "verified_head": head,
        "install_modes": ["restore", "migrate"],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "--measure", action="store_true", help="Linux process time-grid diagnostic"
    )
    args = parser.parse_args()
    binary = args.binary.resolve(strict=True)
    with binary.open("rb") as program:
        digest = sha256_stream(program).hexdigest()
    with tempfile.TemporaryDirectory(
        dir=ROOT / "target", prefix="query-e2e-"
    ) as directory:
        result = run(binary, Path(directory), args.measure)
    print(json.dumps({"sha256": digest, **result}, sort_keys=True))
