#!/usr/bin/env python3
"""Real sealed-product workloads for allocator cgroup pressure stages."""

from __future__ import annotations

import argparse
import concurrent.futures
import dataclasses
import hashlib
import http.client
import json
import os
import signal
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Callable

import allocator_cgroup
import allocator_correctness
import allocator_pressure
import musl_allocator_workload as product

ROOT = Path(__file__).resolve().parents[2]
LAUNCHER = ROOT / "scripts" / "lib" / "allocator_cgroup_exec.py"
TOKEN = "allocator-pressure-token"
TENANT = "tenant-allocator-pressure"
MAXIMUM_RESPONSE_BYTES = 16 * 1024 * 1024
MAXIMUM_LOG_BYTES = 64 * 1024 * 1024
PROCESS_SHUTDOWN_SECONDS = 30


class WorkloadError(RuntimeError):
    """A real allocator pressure workload violated its bounded oracle."""


def require(condition: bool, message: str) -> None:
    if not condition:
        raise WorkloadError(message)


def uint(value: Any) -> int:
    require(
        isinstance(value, int) and not isinstance(value, bool) and value >= 0,
        "expected unsigned workload integer",
    )
    require(value <= allocator_cgroup.U64_MAX, "workload integer exceeds u64")
    return value


@dataclasses.dataclass(frozen=True)
class Deadline:
    end: float

    @classmethod
    def from_millis(cls, value: int) -> "Deadline":
        require(isinstance(value, int) and value > 0, "stage deadline differs")
        return cls(time.monotonic() + value / 1000)

    def timeout(self, maximum: float) -> float:
        remaining = self.end - time.monotonic()
        require(remaining > 0, "pressure stage deadline exceeded")
        return max(0.001, min(maximum, remaining))

    def check(self) -> None:
        self.timeout(1.0)


def canonical_new_directory(path: Path) -> Path:
    require(path.is_absolute(), "workload root must be absolute")
    require(
        not any(character in str(path) for character in "\x00\n\r\t"),
        "workload root differs",
    )
    require(
        path.parent.is_dir()
        and not path.parent.is_symlink()
        and path.parent.resolve(strict=True) == path.parent,
        "workload parent differs",
    )
    require(not os.path.lexists(path), "workload root already exists")
    path.mkdir(mode=0o700)
    require(path.resolve(strict=True) == path, "workload root is not canonical")
    return path


def digest(path: Path) -> str:
    return product.digest(path)


def config_evidence(config: allocator_cgroup.CgroupConfig) -> dict[str, Any]:
    return {
        "cpus": config.cpus,
        "mems": config.mems,
        "memory_max_bytes": config.memory_max_bytes,
        "memory_high_bytes": config.memory_high_bytes,
        "pids_max": config.pids_max,
        "swap_max_bytes": 0,
        "oom_group": 1,
    }


def snapshot_evidence(value: allocator_cgroup.CgroupSnapshot) -> dict[str, Any]:
    return dataclasses.asdict(value)


def delta_evidence(
    before: allocator_cgroup.CgroupSnapshot,
    after: allocator_cgroup.CgroupSnapshot,
) -> dict[str, Any]:
    try:
        return dataclasses.asdict(allocator_cgroup.snapshot_delta(before, after))
    except allocator_cgroup.CgroupError as error:
        raise WorkloadError(f"cannot derive workload cgroup delta: {error}") from error


class BoundedCapture:
    """Drain one process pipe into a bounded, durable, exclusive log."""

    def __init__(
        self,
        process: subprocess.Popen[bytes],
        stream: Any,
        path: Path,
        maximum: int,
    ) -> None:
        require(0 < maximum <= MAXIMUM_LOG_BYTES, "capture bound differs")
        self.process = process
        self.stream = stream
        self.path = path
        self.maximum = maximum
        self.total = 0
        self.error: BaseException | None = None
        self.limited = False
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self) -> None:
        try:
            with self.path.open("xb") as target:
                while block := os.read(self.stream.fileno(), 64 * 1024):
                    remaining = max(0, self.maximum - self.total)
                    target.write(block[:remaining])
                    self.total += min(remaining, len(block))
                    if len(block) > remaining:
                        self.limited = True
                        try:
                            os.killpg(self.process.pid, signal.SIGTERM)
                        except ProcessLookupError:
                            pass
                target.flush()
                os.fsync(target.fileno())
        except BaseException as error:  # retained for the owner thread
            self.error = error
            try:
                os.killpg(self.process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        finally:
            try:
                self.stream.close()
            except OSError:
                pass

    def finish(self) -> None:
        self.thread.join(timeout=10)
        require(not self.thread.is_alive(), "bounded process capture did not stop")
        if self.error is not None:
            raise WorkloadError(
                f"bounded process capture failed: {self.error}"
            ) from self.error
        require(not self.limited, f"process output exceeded bound: {self.path.name}")


@dataclasses.dataclass
class DaemonHandle:
    process: subprocess.Popen[bytes]
    capture: BoundedCapture
    membership: str


@dataclasses.dataclass
class PressureHelperHandle:
    process: subprocess.Popen[bytes]
    capture: BoundedCapture
    membership: str


def daemon_environment(parameters: dict[str, Any], temporary: Path) -> dict[str, str]:
    environment = dict(os.environ)
    environment.update(
        {
            "COGNIVIUM_API_KEYS": f"{TOKEN}={TENANT}|subject=allocator-pressure|roles=owner",
            "COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS": "0",
            "COGNIVIUM_QUERY_RESULT_MEMORY_BYTES": str(
                parameters["query_result_hard_limit_bytes"]
            ),
            "COGNIVIUM_QUERY_WIRE_MEMORY_BYTES": str(
                parameters["query_wire_hard_limit_bytes"]
            ),
            "TMPDIR": str(temporary),
        }
    )
    return environment


def start_daemon(
    daemon: Path,
    leaf: allocator_cgroup.CgroupLeaf,
    data_dir: Path,
    temporary: Path,
    port: int,
    log: Path,
    parameters: dict[str, Any],
    deadline: Deadline | None = None,
) -> DaemonHandle:
    require(1024 <= port <= 65535, "daemon port differs")
    command = [
        sys.executable,
        str(LAUNCHER),
        "--mount-root",
        str(leaf.parent.mount_root),
        "--leaf",
        str(leaf.path),
        "--binary",
        str(daemon),
        "--",
        "serve",
        "--data-dir",
        str(data_dir),
        "--listen",
        f"127.0.0.1:{port}",
    ]
    process = subprocess.Popen(
        command,
        cwd=ROOT,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        env=daemon_environment(parameters, temporary),
        start_new_session=True,
    )
    require(process.stdout is not None, "daemon output pipe is absent")
    capture = BoundedCapture(process, process.stdout, log, MAXIMUM_LOG_BYTES)
    try:
        wait_ready(
            process,
            port,
            parameters["request_timeout_millis"],
            stage_deadline=deadline,
        )
        leaf.verify_pid(process.pid)
    except BaseException:
        force_stop(process)
        capture.finish()
        raise
    return DaemonHandle(process, capture, leaf.membership_path())


def force_stop(process: subprocess.Popen[Any]) -> None:
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired as error:
        raise WorkloadError("process group survived SIGKILL") from error


def stop_daemon(handle: DaemonHandle) -> None:
    require(handle.process.poll() is None, "daemon exited before directed shutdown")
    try:
        os.killpg(handle.process.pid, signal.SIGTERM)
    except ProcessLookupError as error:
        raise WorkloadError("daemon disappeared before shutdown") from error
    try:
        return_code = handle.process.wait(timeout=PROCESS_SHUTDOWN_SECONDS)
    except subprocess.TimeoutExpired as error:
        force_stop(handle.process)
        handle.capture.finish()
        raise WorkloadError("daemon shutdown deadline exceeded") from error
    handle.capture.finish()
    require(return_code == 0, f"daemon shutdown return code differs: {return_code}")


def request_json(
    port: int,
    method: str,
    path: str,
    *,
    body: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
    token: str | None = TOKEN,
    maximum: int = MAXIMUM_RESPONSE_BYTES,
    deadline: Deadline | None = None,
) -> tuple[int, Any]:
    require(0 < maximum <= MAXIMUM_RESPONSE_BYTES, "HTTP response bound differs")
    headers = {"accept": "application/json"}
    payload = None
    if token is not None:
        headers["authorization"] = f"Bearer {token}"
    if body is not None:
        payload = json.dumps(body, separators=(",", ":")).encode()
        headers["content-type"] = "application/json"
    if idempotency_key is not None:
        headers["idempotency-key"] = idempotency_key
    timeout = 30.0 if deadline is None else deadline.timeout(30.0)
    client = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        client.request(method, path, body=payload, headers=headers)
        response = client.getresponse()
        data = response.read(maximum + 1)
        require(len(data) <= maximum, f"HTTP response exceeds bound for {path}")
        if path not in {"/health/ready", "/health/live"}:
            require(
                response.getheader("x-cognivium-protocol-version") == "1",
                f"protocol header differs for {path}",
            )
        try:
            value = json.loads(data)
        except (UnicodeError, json.JSONDecodeError) as error:
            raise WorkloadError(
                f"HTTP response is not JSON for {path}: {error}"
            ) from error
        return response.status, value
    finally:
        client.close()


def wait_ready(
    process: subprocess.Popen[Any],
    port: int,
    request_timeout_millis: int,
    *,
    stage_deadline: Deadline | None = None,
) -> None:
    ready_end = time.monotonic() + request_timeout_millis / 1000
    while time.monotonic() < ready_end:
        if stage_deadline is not None:
            stage_deadline.check()
        require(process.poll() is None, "daemon exited before readiness")
        try:
            status, value = request_json(
                port,
                "GET",
                "/health/ready",
                token=None,
                maximum=64 * 1024,
                deadline=stage_deadline,
            )
            if (
                status == 200
                and isinstance(value, dict)
                and value.get("status") == "ready"
            ):
                return
        except (OSError, WorkloadError):
            pass
        time.sleep(0.02)
    raise WorkloadError("daemon readiness deadline exceeded")


def memory_usage(value: Any, label: str) -> dict[str, int]:
    require(isinstance(value, dict), f"{label} memory metrics differ")
    require({"used", "peak", "limit"} <= value.keys(), f"{label} memory fields differ")
    result = {name: uint(value[name]) for name in ("used", "peak", "limit")}
    require(
        result["peak"] >= result["used"] and result["limit"] > 0,
        f"{label} memory values differ",
    )
    return result


def logical_metrics(port: int, *, deadline: Deadline | None = None) -> dict[str, Any]:
    status, value = request_json(port, "GET", "/metrics", deadline=deadline)
    require(
        status == 200 and isinstance(value, dict), "logical metrics response differs"
    )
    result = {
        "commit_seq": uint(value.get("commit_seq")),
        "query_result_memory": memory_usage(
            value.get("query_result_memory"), "query-result"
        ),
        "query_wire_memory": memory_usage(value.get("query_wire_memory"), "query-wire"),
        "query_result_memory_admissions_total": uint(
            value.get("query_result_memory_admissions_total")
        ),
        "query_result_memory_rejections": uint(
            value.get("query_result_memory_rejections")
        ),
        "query_wire_memory_admissions_total": uint(
            value.get("query_wire_memory_admissions_total")
        ),
        "query_wire_memory_rejections": uint(value.get("query_wire_memory_rejections")),
    }
    return result


def logical_used(metrics: dict[str, Any]) -> int:
    return metrics["query_result_memory"]["used"] + metrics["query_wire_memory"]["used"]


def logical_admissions(metrics: dict[str, Any]) -> int:
    return (
        metrics["query_result_memory_admissions_total"]
        + metrics["query_wire_memory_admissions_total"]
    )


def logical_rejections(metrics: dict[str, Any]) -> int:
    return (
        metrics["query_result_memory_rejections"]
        + metrics["query_wire_memory_rejections"]
    )


def create_resource(
    port: int,
    identifier: str,
    payload: dict[str, Any],
    attributes: dict[str, Any],
    *,
    deadline: Deadline | None = None,
) -> dict[str, Any]:
    status, value = request_json(
        port,
        "POST",
        "/v1/resources",
        body={"id": identifier, "payload": payload, "attributes": attributes},
        idempotency_key=identifier,
        deadline=deadline,
    )
    require(
        status == 201 and isinstance(value, dict), "resource creation response differs"
    )
    require(
        value.get("id") == identifier
        and value.get("version") == 1
        and value.get("idempotent_replay") is False,
        "resource creation oracle differs",
    )
    uint(value.get("commit_seq"))
    return value


def preload_chunks(
    port: int,
    count: int,
    payload_bytes: int,
    *,
    deadline: Deadline | None = None,
) -> list[str]:
    artifact = "allocator-pressure-artifact"
    create_resource(
        port,
        artifact,
        {
            "kind": "artifact",
            "uri": "urn:allocator-pressure:artifact",
            "content_digest": "sha256:0123456789abcdef",
            "mime_type": "text/plain",
        },
        {"profile": "allocator-pressure"},
        deadline=deadline,
    )
    text = "p" * payload_bytes
    identifiers = []
    for ordinal in range(count):
        identifier = f"allocator-pressure-chunk-{ordinal:03d}"
        create_resource(
            port,
            identifier,
            {
                "kind": "chunk",
                "artifact_id": artifact,
                "locator": f"part-{ordinal:03d}",
                "text": text,
            },
            {"ordinal": ordinal},
            deadline=deadline,
        )
        identifiers.append(identifier)
    return identifiers


def rejection_request(
    port: int, resources: int, *, deadline: Deadline | None = None
) -> str:
    status, value = request_json(
        port,
        "POST",
        "/v1/query",
        body={
            "cypher": f"MATCH (r:Resource) WHERE r.kind = 'chunk' RETURN r LIMIT {resources}",
            "valid_time": 1,
            "max_rows": resources,
            "max_scan_rows": 1000,
            "deadline_ms": 10_000,
            "consistency": "strict",
        },
        deadline=deadline,
    )
    require(
        status == 503 and isinstance(value, dict), "pressure query was not rejected"
    )
    code = value.get("code")
    require(
        code in {"QUERY_RESULT_MEMORY", "QUERY_WIRE_MEMORY"}
        and value.get("retryable") is True,
        "pressure query rejection differs",
    )
    return code


def run_rejections(
    port: int,
    concurrency: int,
    resources: int,
    *,
    deadline: Deadline | None = None,
) -> list[str]:
    barrier = threading.Barrier(concurrency)

    def worker() -> str:
        barrier.wait(timeout=10)
        return rejection_request(port, resources, deadline=deadline)

    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(worker) for _ in range(concurrency)]
        try:
            return [
                future.result(
                    timeout=30.0 if deadline is None else deadline.timeout(30.0)
                )
                for future in futures
            ]
        except TimeoutError as error:
            raise WorkloadError(
                "logical rejection workers exceeded deadline"
            ) from error


def point_resource(
    port: int, identifier: str, *, deadline: Deadline | None = None
) -> dict[str, Any]:
    status, value = request_json(
        port, "GET", f"/v1/resources/{identifier}", deadline=deadline
    )
    require(
        status == 200 and isinstance(value, dict), "resource point response differs"
    )
    require(
        value.get("id") == identifier and value.get("version") == 1,
        "resource point oracle differs",
    )
    return value


def held_burst_query(
    port: int,
    resources: int,
    *,
    deadline: Deadline,
    headers_ready: threading.Barrier,
    release: threading.Event,
) -> int:
    body = json.dumps(
        {
            "cypher": f"MATCH (r:Resource) WHERE r.kind = 'chunk' RETURN r LIMIT {resources}",
            "valid_time": 1,
            "max_rows": resources,
            "max_scan_rows": 1000,
            "deadline_ms": 30_000,
            "consistency": "strict",
        },
        separators=(",", ":"),
    ).encode()
    headers = {
        "accept": "application/json",
        "authorization": f"Bearer {TOKEN}",
        "content-type": "application/json",
    }
    client = http.client.HTTPConnection(
        "127.0.0.1", port, timeout=deadline.timeout(30.0)
    )
    try:
        client.request("POST", "/v1/query", body=body, headers=headers)
        response = client.getresponse()
        require(response.status == 200, "idle held burst query failed")
        require(
            response.getheader("x-cognivium-protocol-version") == "1",
            "idle held burst protocol header differs",
        )
        try:
            content_length = int(response.getheader("content-length", ""), 10)
        except ValueError as error:
            raise WorkloadError("idle held burst content length differs") from error
        require(
            0 < content_length <= MAXIMUM_RESPONSE_BYTES,
            "idle held burst response exceeds bound",
        )
        headers_ready.wait(timeout=deadline.timeout(30.0))
        require(
            release.wait(timeout=deadline.timeout(30.0)),
            "idle held burst release deadline exceeded",
        )
        data = response.read(MAXIMUM_RESPONSE_BYTES + 1)
        require(
            len(data) == content_length and len(data) <= MAXIMUM_RESPONSE_BYTES,
            "idle held burst body length differs",
        )
        try:
            value = json.loads(data)
        except (UnicodeError, json.JSONDecodeError) as error:
            raise WorkloadError("idle held burst response is not JSON") from error
        require(isinstance(value, dict), "idle held burst response differs")
        rows = value.get("rows")
        require(
            isinstance(rows, list) and len(rows) == resources,
            "idle held burst rows differ",
        )
        return len(rows)
    finally:
        client.close()


def run_burst(
    port: int,
    connections: int,
    resources: int,
    *,
    deadline: Deadline,
    observe: Callable[[], Any],
) -> tuple[int, Any]:
    headers_ready = threading.Barrier(connections + 1)
    release = threading.Event()

    def worker() -> int:
        return held_burst_query(
            port,
            resources,
            deadline=deadline,
            headers_ready=headers_ready,
            release=release,
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=connections) as pool:
        futures = [pool.submit(worker) for _ in range(connections)]
        try:
            headers_ready.wait(timeout=deadline.timeout(30.0))
            observed = observe()
        except threading.BrokenBarrierError as error:
            raise WorkloadError("idle burst headers did not become ready") from error
        finally:
            release.set()
        try:
            completed = sum(
                future.result(timeout=deadline.timeout(30.0)) for future in futures
            )
        except TimeoutError as error:
            raise WorkloadError("idle burst workers exceeded deadline") from error
    require(completed == connections * resources, "idle burst operation count differs")
    return completed, observed


def ready(port: int, *, deadline: Deadline) -> bool:
    status, value = request_json(
        port,
        "GET",
        "/health/ready",
        token=None,
        maximum=64 * 1024,
        deadline=deadline,
    )
    return status == 200 and isinstance(value, dict) and value.get("status") == "ready"


def idle_sample(
    process: subprocess.Popen[Any],
    leaf: allocator_cgroup.CgroupLeaf,
    port: int,
    elapsed_millis: int,
    *,
    deadline: Deadline,
) -> tuple[dict[str, Any], allocator_cgroup.CgroupSnapshot, dict[str, Any]]:
    require(process.poll() is None, "daemon exited during idle sampling")
    cgroup = leaf.snapshot()
    physical = product.proc_snapshot(process.pid)
    status_text = (Path("/proc") / str(process.pid) / "status").read_text(
        encoding="utf-8"
    )
    threads = product.named_integer(status_text, "Threads:")
    metrics = logical_metrics(port, deadline=deadline)
    is_ready = ready(port, deadline=deadline)
    sample = {
        "elapsed_millis": elapsed_millis,
        "memory_current_bytes": cgroup.memory_current_bytes,
        "rss_bytes": physical["rss_bytes"],
        "high_water_bytes": physical["high_water_bytes"],
        "threads": threads,
        "voluntary_context_switches": physical["voluntary_context_switches"],
        "nonvoluntary_context_switches": physical["nonvoluntary_context_switches"],
        "minor_faults": physical["minor_faults"],
        "major_faults": physical["major_faults"],
        "ready": is_ready,
        "logical_result_used_bytes": metrics["query_result_memory"]["used"],
        "logical_wire_used_bytes": metrics["query_wire_memory"]["used"],
    }
    return sample, cgroup, metrics


def collect_idle_samples(
    handle: DaemonHandle,
    leaf: allocator_cgroup.CgroupLeaf,
    port: int,
    parameters: dict[str, Any],
    *,
    deadline: Deadline,
) -> tuple[
    list[dict[str, Any]],
    allocator_cgroup.CgroupSnapshot,
    dict[str, Any],
    int,
]:
    interval_ns = parameters["sample_interval_millis"] * 1_000_000
    started = time.monotonic_ns()
    samples = []
    ordinal = 0
    last_snapshot = None
    last_metrics = None
    while True:
        target = started + ordinal * interval_ns
        while (remaining_ns := target - time.monotonic_ns()) > 0:
            time.sleep(min(remaining_ns / 1_000_000_000, deadline.timeout(1.0)))
        elapsed = 0 if ordinal == 0 else (time.monotonic_ns() - started) // 1_000_000
        sample, last_snapshot, last_metrics = idle_sample(
            handle.process,
            leaf,
            port,
            elapsed,
            deadline=deadline,
        )
        samples.append(sample)
        if (
            elapsed >= parameters["idle_millis"]
            and len(samples) >= parameters["idle_millis"] // 1000 + 1
        ):
            break
        ordinal += 1
    require(
        last_snapshot is not None and last_metrics is not None,
        "idle samples are absent",
    )
    return samples, last_snapshot, last_metrics, len(samples)


def wait_stopped(process: subprocess.Popen[Any], deadline: Deadline) -> None:
    status_path = Path("/proc") / str(process.pid) / "status"
    while True:
        require(process.poll() is None, "pressure helper exited before attachment")
        try:
            status = status_path.read_text(encoding="utf-8")
        except FileNotFoundError:
            continue
        if product.process_state(status) == "T":
            return
        time.sleep(min(0.01, deadline.timeout(0.01)))


def start_pressure_helper(
    leaf: allocator_cgroup.CgroupLeaf,
    chunk_bytes: int,
    log: Path,
    *,
    deadline: Deadline,
) -> PressureHelperHandle:
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        "pressure-helper",
        "--chunk-bytes",
        str(chunk_bytes),
    ]
    process = subprocess.Popen(
        command,
        cwd=ROOT,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    require(process.stdout is not None, "pressure helper output pipe is absent")
    capture = BoundedCapture(process, process.stdout, log, MAXIMUM_LOG_BYTES)
    try:
        wait_stopped(process, deadline)
        leaf.attach_pid(process.pid)
        membership = allocator_cgroup.process_membership(process.pid)
        require(
            membership == leaf.membership_path(),
            "pressure helper entered the wrong cgroup",
        )
        os.kill(process.pid, signal.SIGCONT)
    except BaseException:
        force_stop(process)
        capture.finish()
        raise
    return PressureHelperHandle(process, capture, membership)


def finish_terminal_process(
    process: subprocess.Popen[Any], capture: BoundedCapture
) -> int:
    try:
        return_code = process.wait(timeout=5)
    except subprocess.TimeoutExpired as error:
        force_stop(process)
        return_code = process.returncode
        require(return_code is not None, "terminal process has no return code")
        capture.finish()
        raise WorkloadError("terminal pressure process did not reap") from error
    capture.finish()
    return return_code


def wait_pressure_outcome(
    daemon: DaemonHandle,
    helper: PressureHelperHandle,
    leaf: allocator_cgroup.CgroupLeaf,
    timeout_millis: int,
    *,
    deadline: Deadline,
) -> tuple[allocator_cgroup.CgroupSnapshot, int, int]:
    pressure_end = min(deadline.end, time.monotonic() + timeout_millis / 1000)
    while time.monotonic() < pressure_end:
        if daemon.process.poll() is not None and helper.process.poll() is not None:
            break
        time.sleep(min(0.05, deadline.timeout(0.05)))
    timed_out = daemon.process.poll() is None or helper.process.poll() is None
    if timed_out:
        if daemon.process.poll() is None:
            force_stop(daemon.process)
        if helper.process.poll() is None:
            force_stop(helper.process)
    daemon_returncode = finish_terminal_process(daemon.process, daemon.capture)
    helper_returncode = finish_terminal_process(helper.process, helper.capture)
    require(not timed_out, "pressure processes survived the OOM deadline")
    empty_end = min(deadline.end, time.monotonic() + 5.0)
    while True:
        after = leaf.snapshot()
        if after.pids_current == 0 and after.cgroup_events["populated"] == 0:
            return after, daemon_returncode, helper_returncode
        require(time.monotonic() < empty_end, "pressure leaf did not become empty")
        time.sleep(min(0.02, deadline.timeout(0.02)))


def replay_resource(
    port: int,
    identifier: str,
    payload: dict[str, Any],
    attributes: dict[str, Any],
    *,
    deadline: Deadline,
) -> dict[str, Any]:
    status, value = request_json(
        port,
        "POST",
        "/v1/resources",
        body={"id": identifier, "payload": payload, "attributes": attributes},
        idempotency_key=identifier,
        deadline=deadline,
    )
    require(
        status in {200, 201} and isinstance(value, dict),
        "resource replay response differs",
    )
    require(
        value.get("id") == identifier
        and value.get("version") == 1
        and value.get("idempotent_replay") is True,
        "resource replay oracle differs",
    )
    uint(value.get("commit_seq"))
    return value


def run_leaf_cli(
    daemon: Path,
    leaf: allocator_cgroup.CgroupLeaf,
    arguments: list[str],
    stdout_path: Path,
    stderr_path: Path,
    timeout_seconds: float = 120,
) -> dict[str, Any]:
    command = [
        sys.executable,
        str(LAUNCHER),
        "--mount-root",
        str(leaf.parent.mount_root),
        "--leaf",
        str(leaf.path),
        "--binary",
        str(daemon),
        "--",
        *arguments,
    ]
    process = subprocess.Popen(
        command,
        cwd=ROOT,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        start_new_session=True,
    )
    require(
        process.stdout is not None and process.stderr is not None,
        "CLI pipes are absent",
    )
    stdout_capture = BoundedCapture(
        process, process.stdout, stdout_path, MAXIMUM_RESPONSE_BYTES
    )
    stderr_capture = BoundedCapture(
        process, process.stderr, stderr_path, MAXIMUM_LOG_BYTES
    )
    try:
        return_code = process.wait(timeout=timeout_seconds)
    except subprocess.TimeoutExpired as error:
        force_stop(process)
        stdout_capture.finish()
        stderr_capture.finish()
        raise WorkloadError("sealed CLI deadline exceeded") from error
    stdout_capture.finish()
    stderr_capture.finish()
    require(return_code == 0, f"sealed CLI return code differs: {return_code}")
    try:
        value = json.loads(stdout_path.read_bytes())
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise WorkloadError(f"sealed CLI output is invalid: {error}") from error
    require(isinstance(value, dict), "sealed CLI JSON root differs")
    return value


def log_records(paths: list[Path]) -> list[dict[str, Any]]:
    records = []
    for path in paths:
        metadata = path.lstat()
        require(
            stat.S_ISREG(metadata.st_mode)
            and not stat.S_ISLNK(metadata.st_mode)
            and metadata.st_nlink == 1
            and metadata.st_size <= MAXIMUM_LOG_BYTES,
            f"workload log differs: {path.name}",
        )
        raw = path.read_bytes()
        require(
            TOKEN.encode() not in raw, f"workload log leaked credential: {path.name}"
        )
        records.append(
            {
                "name": path.name,
                "size": len(raw),
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
        )
    require(
        len({record["name"] for record in records}) == len(records),
        "duplicate workload log",
    )
    return sorted(records, key=lambda value: value["name"])


def run_admission(
    *,
    arm: str,
    candidate: dict[str, Any],
    source_tree: str,
    leaf: allocator_cgroup.CgroupLeaf,
    root: Path,
    port: int,
    workload: dict[str, Any],
) -> dict[str, Any]:
    require(arm in allocator_pressure.ARMS, "admission arm differs")
    require(
        isinstance(source_tree, str)
        and allocator_correctness.TREE.fullmatch(source_tree),
        "admission source tree differs",
    )
    allocator_pressure.validate_workload(workload, "admission")
    stage_root = canonical_new_directory(root)
    temporary = stage_root / "tmp"
    temporary.mkdir(mode=0o700)
    data_dir = stage_root / "data"
    parameters = workload["parameters"]
    deadline = Deadline.from_millis(parameters["stage_timeout_millis"])
    identity = allocator_correctness.expected_identity(arm)
    artifact = candidate["artifacts"]["cogniviumd"]
    daemon = product.verify_artifact(artifact["path"], artifact["sha256"], identity)
    deadline.check()
    require(candidate["source_tree"] == source_tree, "admission candidate tree differs")
    driver_before = allocator_cgroup.process_membership(os.getpid())
    handle: DaemonHandle | None = None
    logs = [
        stage_root / "admission-daemon.log",
        stage_root / "admission-verify.stdout",
        stage_root / "admission-verify.stderr",
        stage_root / "admission-reopen.log",
    ]
    try:
        handle = start_daemon(
            daemon=daemon,
            leaf=leaf,
            data_dir=data_dir,
            temporary=temporary,
            port=port,
            log=logs[0],
            parameters=parameters,
            deadline=deadline,
        )
        identifiers = preload_chunks(
            port,
            parameters["preload_resources"],
            parameters["payload_bytes"],
            deadline=deadline,
        )
        before_metrics = logical_metrics(port, deadline=deadline)
        require(
            logical_used(before_metrics) == 0, "logical memory baseline is not zero"
        )
        before = leaf.snapshot()
        codes = run_rejections(
            port,
            parameters["concurrency"],
            parameters["preload_resources"],
            deadline=deadline,
        )
        require(len(set(codes)) == 1, "logical rejection codes differ")
        after_rejection = logical_metrics(port, deadline=deadline)
        require(
            after_rejection["commit_seq"] == before_metrics["commit_seq"]
            and logical_used(after_rejection) == 0,
            "logical rejection changed head or retained memory",
        )
        point_resource(port, identifiers[0], deadline=deadline)
        followup = create_resource(
            port,
            "allocator-pressure-followup",
            {
                "kind": "resource",
                "iri": "urn:allocator-pressure:followup",
                "scope": "followup",
            },
            {"ordinal": parameters["preload_resources"]},
            deadline=deadline,
        )
        after_followup = logical_metrics(port, deadline=deadline)
        require(
            followup["commit_seq"] == before_metrics["commit_seq"] + 1
            and after_followup["commit_seq"] == followup["commit_seq"]
            and logical_used(after_followup) == 0,
            "admission followup oracle differs",
        )
        membership = handle.membership
        stop_daemon(handle)
        handle = None
        verify_value = run_leaf_cli(
            daemon=daemon,
            leaf=leaf,
            arguments=["verify", "--data-dir", str(data_dir)],
            stdout_path=logs[1],
            stderr_path=logs[2],
            timeout_seconds=deadline.timeout(120.0),
        )
        require(
            verify_value.get("valid") is True
            and verify_value.get("commit_seq") == followup["commit_seq"],
            "admission offline verify oracle differs",
        )
        handle = start_daemon(
            daemon=daemon,
            leaf=leaf,
            data_dir=data_dir,
            temporary=temporary,
            port=port,
            log=logs[3],
            parameters=parameters,
            deadline=deadline,
        )
        require(handle.membership == membership, "admission reopen cgroup differs")
        point_resource(port, "allocator-pressure-followup", deadline=deadline)
        reopen_metrics = logical_metrics(port, deadline=deadline)
        require(
            reopen_metrics["commit_seq"] == followup["commit_seq"]
            and logical_used(reopen_metrics) == 0,
            "admission reopen oracle differs",
        )
        stop_daemon(handle)
        handle = None
        after = leaf.snapshot()
        driver_after = allocator_cgroup.process_membership(os.getpid())
        stage = {
            "schema": allocator_pressure.STAGE_SCHEMA,
            "arm": arm,
            "stage": "admission",
            "source_tree": source_tree,
            "artifact_sha256": artifact["sha256"],
            "allocator_build_identity": identity,
            "workload": workload,
            "cgroup_config": config_evidence(leaf.config),
            "oracle": {
                "head_before": before_metrics["commit_seq"],
                "head_after_rejection": after_rejection["commit_seq"],
                "head_after_followup": after_followup["commit_seq"],
                "verify_head": verify_value["commit_seq"],
                "reopen_head": reopen_metrics["commit_seq"],
                "rejected_requests": len(codes),
                "rejection_code": codes[0],
                "logical_rejections_delta": logical_rejections(after_followup)
                - logical_rejections(before_metrics),
                "logical_admissions_delta": logical_admissions(after_followup)
                - logical_admissions(before_metrics),
                "logical_used_before": logical_used(before_metrics),
                "logical_used_after": logical_used(after_followup),
            },
            "measurement": {
                "before": snapshot_evidence(before),
                "after": snapshot_evidence(after),
                "delta": delta_evidence(before, after),
                "memberships": {
                    "driver_before": driver_before,
                    "driver_after": driver_after,
                    "daemon": membership,
                },
            },
            "logs": log_records(logs),
        }
        allocator_pressure.validate_stage(stage)
        require(
            digest(daemon) == artifact["sha256"],
            "daemon changed during admission workload",
        )
        return stage
    finally:
        if handle is not None:
            force_stop(handle.process)
            try:
                handle.capture.finish()
            except WorkloadError:
                pass


def run_idle_reclaim(
    *,
    arm: str,
    candidate: dict[str, Any],
    source_tree: str,
    leaf: allocator_cgroup.CgroupLeaf,
    root: Path,
    port: int,
    workload: dict[str, Any],
) -> dict[str, Any]:
    require(arm in allocator_pressure.ARMS, "idle arm differs")
    require(
        isinstance(source_tree, str)
        and allocator_correctness.TREE.fullmatch(source_tree),
        "idle source tree differs",
    )
    allocator_pressure.validate_workload(workload, "idle-reclaim")
    stage_root = canonical_new_directory(root)
    temporary = stage_root / "tmp"
    temporary.mkdir(mode=0o700)
    data_dir = stage_root / "data"
    parameters = workload["parameters"]
    deadline = Deadline.from_millis(parameters["stage_timeout_millis"])
    identity = allocator_correctness.expected_identity(arm)
    artifact = candidate["artifacts"]["cogniviumd"]
    daemon = product.verify_artifact(artifact["path"], artifact["sha256"], identity)
    deadline.check()
    require(candidate["source_tree"] == source_tree, "idle candidate tree differs")
    driver_before = allocator_cgroup.process_membership(os.getpid())
    handle: DaemonHandle | None = None
    daemon_log = stage_root / "idle-daemon.log"
    try:
        handle = start_daemon(
            daemon=daemon,
            leaf=leaf,
            data_dir=data_dir,
            temporary=temporary,
            port=port,
            log=daemon_log,
            parameters=parameters,
            deadline=deadline,
        )
        preload_chunks(
            port,
            parameters["preload_resources"],
            parameters["payload_bytes"],
            deadline=deadline,
        )
        before_metrics = logical_metrics(port, deadline=deadline)
        require(logical_used(before_metrics) == 0, "idle logical baseline is not zero")
        before = leaf.snapshot()
        completed, burst = run_burst(
            port,
            parameters["connections"],
            parameters["preload_resources"],
            deadline=deadline,
            observe=leaf.snapshot,
        )
        require(
            completed == parameters["connections"] * parameters["preload_resources"],
            "idle burst count differs",
        )
        burst_metrics = logical_metrics(port, deadline=deadline)
        require(
            burst_metrics["commit_seq"] == before_metrics["commit_seq"]
            and logical_used(burst_metrics) == 0
            and logical_rejections(burst_metrics) == logical_rejections(before_metrics),
            "idle burst changed head, retained memory, or rejection counters",
        )
        samples, after, after_metrics, ready_probes = collect_idle_samples(
            handle,
            leaf,
            port,
            parameters,
            deadline=deadline,
        )
        require(
            after_metrics["commit_seq"] == before_metrics["commit_seq"]
            and logical_used(after_metrics) == 0,
            "idle final logical oracle differs",
        )
        membership = handle.membership
        stop_daemon(handle)
        handle = None
        cleanup = leaf.snapshot()
        driver_after = allocator_cgroup.process_membership(os.getpid())
        stage = {
            "schema": allocator_pressure.STAGE_SCHEMA,
            "arm": arm,
            "stage": "idle-reclaim",
            "source_tree": source_tree,
            "artifact_sha256": artifact["sha256"],
            "allocator_build_identity": identity,
            "workload": workload,
            "cgroup_config": config_evidence(leaf.config),
            "oracle": {
                "head_before": before_metrics["commit_seq"],
                "head_after": after_metrics["commit_seq"],
                "ready_probes": ready_probes,
                "logical_result_used_after": after_metrics["query_result_memory"][
                    "used"
                ],
                "logical_wire_used_after": after_metrics["query_wire_memory"]["used"],
            },
            "measurement": {
                "before": snapshot_evidence(before),
                "burst": snapshot_evidence(burst),
                "after": snapshot_evidence(after),
                "cleanup": snapshot_evidence(cleanup),
                "delta": delta_evidence(before, cleanup),
                "idle_samples": samples,
                "memberships": {
                    "driver_before": driver_before,
                    "driver_after": driver_after,
                    "daemon": membership,
                },
            },
            "logs": log_records([daemon_log]),
        }
        allocator_pressure.validate_stage(stage)
        require(
            digest(daemon) == artifact["sha256"],
            "daemon changed during idle workload",
        )
        return stage
    finally:
        if handle is not None:
            force_stop(handle.process)
            try:
                handle.capture.finish()
            except WorkloadError:
                pass


def run_oom_recovery(
    *,
    arm: str,
    candidate: dict[str, Any],
    source_tree: str,
    pressure_leaf: allocator_cgroup.CgroupLeaf,
    recovery_leaf: allocator_cgroup.CgroupLeaf,
    root: Path,
    port: int,
    workload: dict[str, Any],
) -> dict[str, Any]:
    require(arm in allocator_pressure.ARMS, "OOM arm differs")
    require(
        isinstance(source_tree, str)
        and allocator_correctness.TREE.fullmatch(source_tree),
        "OOM source tree differs",
    )
    allocator_pressure.validate_workload(workload, "oom-recovery")
    stage_root = canonical_new_directory(root)
    temporary = stage_root / "tmp"
    temporary.mkdir(mode=0o700)
    data_dir = stage_root / "data"
    parameters = workload["parameters"]
    deadline = Deadline.from_millis(parameters["stage_timeout_millis"])
    identity = allocator_correctness.expected_identity(arm)
    artifact = candidate["artifacts"]["cogniviumd"]
    daemon = product.verify_artifact(artifact["path"], artifact["sha256"], identity)
    deadline.check()
    require(candidate["source_tree"] == source_tree, "OOM candidate tree differs")
    driver_before = allocator_cgroup.process_membership(os.getpid())
    seed_handle: DaemonHandle | None = None
    pressure_handle: DaemonHandle | None = None
    helper_handle: PressureHelperHandle | None = None
    recovery_handle: DaemonHandle | None = None
    logs = {
        "seed": stage_root / "oom-seed-daemon.log",
        "pressure": stage_root / "oom-pressure-daemon.log",
        "helper": stage_root / "oom-pressure-helper.log",
        "offline_stdout": stage_root / "oom-offline-verify.stdout",
        "offline_stderr": stage_root / "oom-offline-verify.stderr",
        "recovery": stage_root / "oom-recovery-daemon.log",
        "checkpoint_stdout": stage_root / "oom-checkpoint.stdout",
        "checkpoint_stderr": stage_root / "oom-checkpoint.stderr",
        "verify_stdout": stage_root / "oom-final-verify.stdout",
        "verify_stderr": stage_root / "oom-final-verify.stderr",
    }
    durable_payload = {
        "kind": "resource",
        "iri": "urn:allocator-pressure:durable",
        "scope": "expected-oom-recovery",
    }
    durable_attributes = {"ordinal": 1}
    try:
        seed_handle = start_daemon(
            daemon=daemon,
            leaf=pressure_leaf,
            data_dir=data_dir,
            temporary=temporary,
            port=port,
            log=logs["seed"],
            parameters=parameters,
            deadline=deadline,
        )
        seed = create_resource(
            port,
            "allocator-pressure-durable",
            durable_payload,
            durable_attributes,
            deadline=deadline,
        )
        seed_metrics = logical_metrics(port, deadline=deadline)
        require(
            seed["commit_seq"] == seed_metrics["commit_seq"] == 1
            and logical_used(seed_metrics) == 0,
            "OOM seed oracle differs",
        )
        stop_daemon(seed_handle)
        seed_handle = None
        pressure_before = pressure_leaf.snapshot()

        pressure_handle = start_daemon(
            daemon=daemon,
            leaf=pressure_leaf,
            data_dir=data_dir,
            temporary=temporary,
            port=port,
            log=logs["pressure"],
            parameters=parameters,
            deadline=deadline,
        )
        point_resource(port, "allocator-pressure-durable", deadline=deadline)
        pressure_ready = logical_metrics(port, deadline=deadline)
        require(
            pressure_ready["commit_seq"] == seed["commit_seq"],
            "OOM pressure reopen head differs",
        )
        pressure_membership = pressure_handle.membership
        helper_handle = start_pressure_helper(
            pressure_leaf,
            parameters["pressure_chunk_bytes"],
            logs["helper"],
            deadline=deadline,
        )
        helper_membership = helper_handle.membership
        pressure_after, daemon_returncode, helper_returncode = wait_pressure_outcome(
            pressure_handle,
            helper_handle,
            pressure_leaf,
            parameters["pressure_timeout_millis"],
            deadline=deadline,
        )
        pressure_handle = None
        helper_handle = None

        offline = run_leaf_cli(
            daemon=daemon,
            leaf=recovery_leaf,
            arguments=["verify", "--data-dir", str(data_dir)],
            stdout_path=logs["offline_stdout"],
            stderr_path=logs["offline_stderr"],
            timeout_seconds=deadline.timeout(120.0),
        )
        require(
            offline.get("valid") is True
            and offline.get("commit_seq") == seed["commit_seq"],
            "OOM offline verify oracle differs",
        )
        recovery_before = recovery_leaf.snapshot()
        recovery_handle = start_daemon(
            daemon=daemon,
            leaf=recovery_leaf,
            data_dir=data_dir,
            temporary=temporary,
            port=port,
            log=logs["recovery"],
            parameters=parameters,
            deadline=deadline,
        )
        recovery_membership = recovery_handle.membership
        point_resource(port, "allocator-pressure-durable", deadline=deadline)
        reopen_metrics = logical_metrics(port, deadline=deadline)
        replay = replay_resource(
            port,
            "allocator-pressure-durable",
            durable_payload,
            durable_attributes,
            deadline=deadline,
        )
        followup = create_resource(
            port,
            "allocator-pressure-successor",
            {
                "kind": "resource",
                "iri": "urn:allocator-pressure:successor",
                "scope": "post-oom-recovery",
            },
            {"ordinal": 2},
            deadline=deadline,
        )
        require(
            reopen_metrics["commit_seq"] == replay["commit_seq"] == seed["commit_seq"]
            and followup["commit_seq"] == seed["commit_seq"] + 1,
            "OOM replay or successor oracle differs",
        )
        stop_daemon(recovery_handle)
        recovery_handle = None
        checkpoint = run_leaf_cli(
            daemon=daemon,
            leaf=recovery_leaf,
            arguments=["checkpoint", "--data-dir", str(data_dir)],
            stdout_path=logs["checkpoint_stdout"],
            stderr_path=logs["checkpoint_stderr"],
            timeout_seconds=deadline.timeout(120.0),
        )
        require(
            checkpoint.get("commit_seq") == followup["commit_seq"],
            "OOM checkpoint oracle differs",
        )
        final_verify = run_leaf_cli(
            daemon=daemon,
            leaf=recovery_leaf,
            arguments=["verify", "--data-dir", str(data_dir)],
            stdout_path=logs["verify_stdout"],
            stderr_path=logs["verify_stderr"],
            timeout_seconds=deadline.timeout(120.0),
        )
        require(
            final_verify.get("valid") is True
            and final_verify.get("commit_seq") == followup["commit_seq"],
            "OOM final verify oracle differs",
        )
        recovery_after = recovery_leaf.snapshot()
        driver_after = allocator_cgroup.process_membership(os.getpid())
        stage = {
            "schema": allocator_pressure.STAGE_SCHEMA,
            "arm": arm,
            "stage": "oom-recovery",
            "source_tree": source_tree,
            "artifact_sha256": artifact["sha256"],
            "allocator_build_identity": identity,
            "workload": workload,
            "cgroup_config": {
                "pressure": config_evidence(pressure_leaf.config),
                "recovery": config_evidence(recovery_leaf.config),
            },
            "oracle": {
                "head_before": seed["commit_seq"],
                "offline_verify_head": offline["commit_seq"],
                "reopen_head": reopen_metrics["commit_seq"],
                "replay_head": replay["commit_seq"],
                "followup_head": followup["commit_seq"],
                "checkpoint_head": checkpoint["commit_seq"],
                "final_verify_head": final_verify["commit_seq"],
                "daemon_returncode": daemon_returncode,
                "helper_returncode": helper_returncode,
            },
            "measurement": {
                "pressure_before": snapshot_evidence(pressure_before),
                "pressure_after": snapshot_evidence(pressure_after),
                "pressure_delta": delta_evidence(pressure_before, pressure_after),
                "recovery_before": snapshot_evidence(recovery_before),
                "recovery_after": snapshot_evidence(recovery_after),
                "recovery_delta": delta_evidence(recovery_before, recovery_after),
                "memberships": {
                    "driver_before": driver_before,
                    "driver_after": driver_after,
                    "daemon": pressure_membership,
                    "helper": helper_membership,
                    "recovery_daemon": recovery_membership,
                },
            },
            "logs": log_records(list(logs.values())),
        }
        allocator_pressure.validate_stage(stage)
        require(
            digest(daemon) == artifact["sha256"],
            "daemon changed during OOM workload",
        )
        return stage
    finally:
        for handle in (seed_handle, pressure_handle, recovery_handle):
            if handle is not None:
                force_stop(handle.process)
                try:
                    handle.capture.finish()
                except WorkloadError:
                    pass
        if helper_handle is not None:
            force_stop(helper_handle.process)
            try:
                helper_handle.capture.finish()
            except WorkloadError:
                pass


def pressure_helper(chunk_bytes: int) -> None:
    require(
        1024 * 1024 <= chunk_bytes <= 16 * 1024 * 1024,
        "pressure helper chunk differs",
    )
    os.kill(os.getpid(), signal.SIGSTOP)
    allocations: list[bytearray] = []
    while True:
        block = bytearray(chunk_bytes)
        for offset in range(0, chunk_bytes, 4096):
            block[offset] = 1
        block[-1] = 1
        allocations.append(block)


def cli() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Internal allocator pressure workload helper"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    pressure = commands.add_parser("pressure-helper")
    pressure.add_argument("--chunk-bytes", required=True, type=int)
    return parser


def main() -> None:
    arguments = cli().parse_args()
    if arguments.command == "pressure-helper":
        pressure_helper(arguments.chunk_bytes)
        return
    raise WorkloadError("unknown allocator pressure workload command")


if __name__ == "__main__":
    try:
        main()
    except (WorkloadError, allocator_cgroup.CgroupError) as error:
        print(f"allocator pressure workload failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
