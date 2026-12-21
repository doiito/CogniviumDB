#!/usr/bin/env python3
"""One deterministic sealed allocator runtime-performance sample."""

from __future__ import annotations

import concurrent.futures
import hashlib
import http.client
import json
import os
import signal
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Protocol

import allocator_correctness
import allocator_performance

TOKEN = "allocator-performance-token"
TENANT = "tenant-allocator-performance"
PRELOAD_RESOURCES = 32
WRITES_PER_WORKER = 32
READS_PER_WORKER = 32
MCP_REQUESTS = 64
MAXIMUM_RESPONSE_BYTES = 16 * 1024 * 1024
PROCESS_TIMEOUT_SECONDS = 30
SAMPLE_LOG_LIMIT_BYTES = 64 * 1024 * 1024


class WorkloadError(RuntimeError):
    """The real product workload did not satisfy its bounded oracle."""


class ProductExecution(Protocol):
    """Provide one fixed launch authority without exposing cgroup policy here."""

    def command(self, role: str, binary: Path, arguments: list[str]) -> list[str]: ...

    def started(self, role: str, process: subprocess.Popen[Any]) -> None: ...


def require(condition: bool, message: str) -> None:
    if not condition:
        raise WorkloadError(message)


def digest(path: Path) -> str:
    value = hashlib.sha256()
    with path.open("rb") as source:
        while block := source.read(1024 * 1024):
            value.update(block)
    return value.hexdigest()


def product_command(
    execution: ProductExecution | None,
    role: str,
    binary: Path,
    arguments: list[str],
) -> list[str]:
    if execution is None:
        return [str(binary), *arguments]
    command = execution.command(role, binary, arguments)
    require(
        isinstance(command, list)
        and command
        and all(
            isinstance(argument, str) and "\x00" not in argument for argument in command
        ),
        "product execution command differs",
    )
    return command


def verify_artifact(
    path: str,
    expected_sha256: str,
    expected_identity: str,
    *,
    execution: ProductExecution | None = None,
    role: str = "identity",
) -> Path:
    artifact = Path(path)
    require(
        artifact.is_absolute() and artifact.is_file() and not artifact.is_symlink(),
        "artifact path differs",
    )
    require(
        digest(artifact) == expected_sha256, "artifact digest differs before workload"
    )
    result = subprocess.run(
        product_command(execution, role, artifact, ["--allocator-build-info"]),
        check=False,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=10,
    )
    require(
        result.returncode == 0 and not result.stderr, "artifact identity command failed"
    )
    require(
        result.stdout.decode().strip() == expected_identity, "artifact identity differs"
    )
    require(
        digest(artifact) == expected_sha256,
        "artifact digest changed during identity check",
    )
    return artifact


def named_kib(text: str, name: str) -> int:
    matches = [line for line in text.splitlines() if line.startswith(name)]
    require(len(matches) == 1, f"process status field differs: {name}")
    fields = matches[0].split()
    require(
        len(fields) == 3 and fields[0] == name and fields[2] == "kB",
        f"process status field invalid: {name}",
    )
    return int(fields[1]) * 1024


def named_integer(text: str, name: str) -> int:
    matches = [line for line in text.splitlines() if line.startswith(name)]
    require(len(matches) == 1, f"process field differs: {name}")
    fields = matches[0].split()
    require(len(fields) == 2 and fields[0] == name, f"process field invalid: {name}")
    return int(fields[1])


def process_state(text: str) -> str:
    matches = [line for line in text.splitlines() if line.startswith("State:")]
    require(len(matches) == 1, "process state field differs")
    fields = matches[0].split()
    require(
        len(fields) >= 2 and fields[0] == "State:", "process state field is invalid"
    )
    return fields[1]


def proc_snapshot(pid: int) -> dict[str, int]:
    root = Path("/proc") / str(pid)
    status = (root / "status").read_text(encoding="utf-8")
    if process_state(status) in {"Z", "X", "x"}:
        raise ProcessLookupError("process is terminal")
    io_text = (root / "io").read_text(encoding="utf-8")
    stat_text = (root / "stat").read_text(encoding="utf-8")
    close = stat_text.rfind(")")
    require(close > 0, "process stat command boundary is absent")
    fields = stat_text[close + 2 :].split()
    require(len(fields) >= 13, "process stat is truncated")
    io_value = {}
    for name in ("read_bytes:", "write_bytes:", "syscr:", "syscw:"):
        io_value[name] = named_integer(io_text, name)
    return {
        "rss_bytes": named_kib(status, "VmRSS:"),
        "high_water_bytes": named_kib(status, "VmHWM:"),
        "voluntary_context_switches": named_integer(status, "voluntary_ctxt_switches:"),
        "nonvoluntary_context_switches": named_integer(
            status, "nonvoluntary_ctxt_switches:"
        ),
        "minor_faults": int(fields[7]),
        "major_faults": int(fields[9]),
        "user_ticks": int(fields[11]),
        "system_ticks": int(fields[12]),
        "read_bytes": io_value["read_bytes:"],
        "write_bytes": io_value["write_bytes:"],
        "read_calls": io_value["syscr:"],
        "write_calls": io_value["syscw:"],
    }


class ProcessSampler:
    def __init__(self, process: subprocess.Popen[Any]) -> None:
        self.process = process
        self.stop_event = threading.Event()
        self.snapshots: list[dict[str, int]] = [proc_snapshot(process.pid)]
        self.error: BaseException | None = None
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()

    def _run(self) -> None:
        while not self.stop_event.is_set():
            try:
                self.snapshots.append(proc_snapshot(self.process.pid))
            except (FileNotFoundError, ProcessLookupError):
                if self.process.poll() is not None:
                    break
            except WorkloadError as error:
                if self.process.poll() is None:
                    self.stop_event.wait(0.01)
                if self.process.poll() is not None:
                    break
                self.error = error
                break
            except BaseException as error:  # retained and raised on the owner thread
                self.error = error
                break
            self.stop_event.wait(0.01)

    def finish(self) -> dict[str, int]:
        self.stop_event.set()
        self.thread.join(timeout=5)
        require(not self.thread.is_alive(), "process resource sampler did not stop")
        if self.error is not None:
            raise WorkloadError(
                f"process resource sampler failed: {self.error}"
            ) from self.error
        require(self.snapshots, "process resource sampler produced no samples")
        first = self.snapshots[0]
        last = self.snapshots[-1]
        cumulative = (
            "user_ticks",
            "system_ticks",
            "voluntary_context_switches",
            "nonvoluntary_context_switches",
            "minor_faults",
            "major_faults",
            "read_bytes",
            "write_bytes",
            "read_calls",
            "write_calls",
        )
        result = {
            "samples": len(self.snapshots),
            "peak_rss_bytes": max(value["rss_bytes"] for value in self.snapshots),
            "high_water_bytes": max(
                value["high_water_bytes"] for value in self.snapshots
            ),
        }
        for name in cumulative:
            require(last[name] >= first[name], f"process counter regressed: {name}")
            result[name] = last[name] - first[name]
        return result


def merge_resources(values: list[dict[str, int]]) -> dict[str, int]:
    require(values, "process resource list is empty")
    return {
        "samples": sum(value["samples"] for value in values),
        "peak_rss_bytes": max(value["peak_rss_bytes"] for value in values),
        "high_water_bytes": max(value["high_water_bytes"] for value in values),
        **{
            name: sum(value[name] for value in values)
            for name in (
                "user_ticks",
                "system_ticks",
                "voluntary_context_switches",
                "nonvoluntary_context_switches",
                "minor_faults",
                "major_faults",
                "read_bytes",
                "write_bytes",
                "read_calls",
                "write_calls",
            )
        },
    }


def json_request(
    connection: http.client.HTTPConnection,
    method: str,
    path: str,
    *,
    token: str | None = TOKEN,
    body: dict[str, Any] | None = None,
    idempotency_key: str | None = None,
    expected_status: int = 200,
) -> Any:
    headers = {"accept": "application/json"}
    payload = None
    if token is not None:
        headers["authorization"] = f"Bearer {token}"
    if body is not None:
        payload = json.dumps(body, separators=(",", ":")).encode()
        headers["content-type"] = "application/json"
    if idempotency_key is not None:
        headers["idempotency-key"] = idempotency_key
    connection.request(method, path, body=payload, headers=headers)
    response = connection.getresponse()
    require(
        response.status == expected_status,
        f"HTTP status differs for {path}: {response.status}",
    )
    protocol = response.getheader("x-cognivium-protocol-version")
    if path not in ("/health/ready", "/health/live"):
        require(protocol == "1", f"protocol header differs for {path}")
    data = response.read(MAXIMUM_RESPONSE_BYTES + 1)
    require(
        len(data) <= MAXIMUM_RESPONSE_BYTES, f"HTTP response exceeds bound for {path}"
    )
    try:
        value = json.loads(data)
    except json.JSONDecodeError as error:
        raise WorkloadError(f"HTTP response is not JSON for {path}: {error}") from error
    return value


def connection(port: int) -> http.client.HTTPConnection:
    return http.client.HTTPConnection("127.0.0.1", port, timeout=10)


def wait_ready(process: subprocess.Popen[Any], port: int) -> None:
    deadline = time.monotonic() + PROCESS_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        require(process.poll() is None, "daemon exited before readiness")
        client = connection(port)
        try:
            response = json_request(client, "GET", "/health/ready", token=None)
            if isinstance(response, dict) and response.get("status") == "ready":
                return
        except (OSError, WorkloadError):
            pass
        finally:
            client.close()
        time.sleep(0.02)
    raise WorkloadError("daemon readiness deadline exceeded")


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
        raise WorkloadError("failed product process did not terminate") from error


def start_daemon(
    binary: Path,
    data_dir: Path,
    port: int,
    log: Path,
    *,
    execution: ProductExecution | None = None,
    role: str = "daemon",
) -> tuple[subprocess.Popen[Any], ProcessSampler]:
    output = log.open("xb")
    environment = dict(os.environ)
    environment["COGNIVIUM_API_KEYS"] = (
        f"{TOKEN}={TENANT}|subject=allocator-performance|roles=owner"
    )
    environment["COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS"] = "0"
    process = subprocess.Popen(
        product_command(
            execution,
            role,
            binary,
            ["serve", "--data-dir", str(data_dir), "--listen", f"127.0.0.1:{port}"],
        ),
        stdin=subprocess.DEVNULL,
        stdout=output,
        stderr=subprocess.STDOUT,
        env=environment,
        start_new_session=True,
    )
    output.close()
    sampler = None
    try:
        if execution is not None:
            execution.started(role, process)
        sampler = ProcessSampler(process)
        wait_ready(process, port)
        return process, sampler
    except BaseException:
        force_stop(process)
        if sampler is not None:
            try:
                sampler.finish()
            except WorkloadError:
                pass
        raise


def stop_process(process: subprocess.Popen[Any]) -> None:
    require(process.poll() is None, "process exited before directed shutdown")
    os.kill(process.pid, signal.SIGTERM)
    try:
        return_code = process.wait(timeout=PROCESS_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        os.kill(process.pid, signal.SIGKILL)
        process.wait(timeout=5)
        raise WorkloadError("process shutdown deadline exceeded")
    require(return_code == 0, f"process exited nonzero during shutdown: {return_code}")


def resource_payload(identifier: str, scope: str) -> dict[str, Any]:
    return {
        "id": identifier,
        "payload": {
            "kind": "resource",
            "iri": f"urn:allocator-performance:{identifier}",
            "scope": scope,
        },
        "attributes": {"ordinal": int(identifier.rsplit("-", 1)[-1])},
    }


def preload(port: int, ordinal: int) -> None:
    client = connection(port)
    try:
        for index in range(PRELOAD_RESOURCES):
            identifier = f"perf-{ordinal}-seed-{index}"
            value = json_request(
                client,
                "POST",
                "/v1/resources",
                body=resource_payload(identifier, "seed"),
                idempotency_key=identifier,
                expected_status=201,
            )
            require(isinstance(value, dict), "preload response root differs")
            require(
                value.get("id") == identifier and value.get("version") == 1,
                "preload resource oracle differs",
            )
    finally:
        client.close()


def mixed_worker(
    port: int, ordinal: int, kind: str, worker: int, barrier: threading.Barrier
) -> dict[str, Any]:
    client = connection(port)
    latencies = []
    statuses = 0
    try:
        barrier.wait(timeout=10)
        started = time.monotonic_ns()
        count = WRITES_PER_WORKER if kind == "write" else READS_PER_WORKER
        for index in range(count):
            before = time.monotonic_ns()
            if kind == "write":
                identifier = f"perf-{ordinal}-write-{worker}-{index}"
                value = json_request(
                    client,
                    "POST",
                    "/v1/resources",
                    body=resource_payload(identifier, "write"),
                    idempotency_key=identifier,
                    expected_status=201,
                )
                require(isinstance(value, dict), "write response root differs")
                require(
                    value.get("id") == identifier and value.get("version") == 1,
                    "write resource oracle differs",
                )
            elif kind == "search":
                value = json_request(
                    client,
                    "POST",
                    "/v1/resources/search",
                    body={
                        "filter": {
                            "operator": "exact",
                            "field": "kind",
                            "value": "resource",
                        },
                        "limit": 100,
                    },
                )
                require(isinstance(value, list), "search response oracle differs")
            else:
                value = json_request(
                    client,
                    "POST",
                    "/v1/query",
                    body={
                        "cypher": "MATCH (r:Resource) WHERE r.kind = 'resource' RETURN r.id LIMIT 100",
                        "valid_time": 1,
                        "max_rows": 100,
                        "max_scan_rows": 1000,
                        "deadline_ms": 5000,
                        "consistency": "strict",
                    },
                )
                require(
                    isinstance(value, dict) and isinstance(value.get("rows"), list),
                    "query response oracle differs",
                )
            latencies.append(time.monotonic_ns() - before)
            statuses += 1
        ended = time.monotonic_ns()
        return {
            "started": started,
            "ended": ended,
            "latencies": latencies,
            "completed": statuses,
        }
    finally:
        client.close()


def run_mixed(port: int, ordinal: int) -> dict[str, Any]:
    barrier = threading.Barrier(4)
    kinds = ("write", "write", "search", "query")
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = [
            pool.submit(mixed_worker, port, ordinal, kind, worker, barrier)
            for worker, kind in enumerate(kinds)
        ]
        try:
            results = [
                future.result(timeout=PROCESS_TIMEOUT_SECONDS) for future in futures
            ]
        except TimeoutError as error:
            raise WorkloadError("mixed worker deadline exceeded") from error
    latencies = [latency for result in results for latency in result["latencies"]]
    completed = sum(result["completed"] for result in results)
    wall = max(result["ended"] for result in results) - min(
        result["started"] for result in results
    )
    require(
        completed == len(latencies) == 4 * READS_PER_WORKER,
        "mixed operation count differs",
    )
    return {
        "operations": completed,
        "wall_ns": wall,
        "latencies_ns": latencies,
        "throughput_milli": completed * 1_000_000_000_000 // wall,
    }


def mcp_request(identifier: int, query: bool) -> dict[str, Any]:
    meta = {
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {
            "name": "allocator-performance",
            "version": "1",
        },
    }
    if query:
        return {
            "jsonrpc": "2.0",
            "id": identifier,
            "method": "tools/call",
            "params": {
                "_meta": meta,
                "name": "cognivium_query",
                "arguments": {
                    "request": {
                        "cypher": "EXPLAIN MATCH (r:Resource) RETURN r.id LIMIT 1",
                        "valid_time": 1,
                    }
                },
            },
        }
    return {
        "jsonrpc": "2.0",
        "id": identifier,
        "method": "tools/list",
        "params": {"_meta": meta},
    }


def send_mcp(
    process: subprocess.Popen[str], request: dict[str, Any]
) -> tuple[int, dict[str, Any]]:
    require(
        process.stdin is not None and process.stdout is not None, "MCP pipes are absent"
    )
    started = time.monotonic_ns()
    process.stdin.write(json.dumps(request, separators=(",", ":")) + "\n")
    process.stdin.flush()
    line = process.stdout.readline(MAXIMUM_RESPONSE_BYTES + 1)
    elapsed = time.monotonic_ns() - started
    require(
        line and len(line.encode()) <= MAXIMUM_RESPONSE_BYTES,
        "MCP response is absent or oversized",
    )
    response = json.loads(line)
    require(
        isinstance(response, dict) and response.get("id") == request["id"],
        "MCP response id differs",
    )
    require("error" not in response, "MCP response reported an error")
    return elapsed, response


def run_mcp(
    binary: Path,
    port: int,
    log: Path,
    *,
    execution: ProductExecution | None = None,
) -> tuple[dict[str, Any], dict[str, int]]:
    environment = dict(os.environ)
    environment["COGNIVIUM_API_TOKEN"] = TOKEN
    process = subprocess.Popen(
        product_command(
            execution,
            "mcp",
            binary,
            [
                "--base-url",
                f"http://127.0.0.1:{port}",
                "--allow-insecure-loopback",
                "--tools",
                "cognivium_query",
            ],
        ),
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=log.open("xb"),
        text=True,
        encoding="utf-8",
        bufsize=1,
        env=environment,
        start_new_session=True,
    )
    sampler = None
    try:
        if execution is not None:
            execution.started("mcp", process)
        sampler = ProcessSampler(process)
        for identifier in (-2, -1):
            send_mcp(process, mcp_request(identifier, identifier == -1))
        latencies = []
        started = time.monotonic_ns()
        for index in range(MCP_REQUESTS):
            elapsed, response = send_mcp(
                process, mcp_request(index + 1, index % 2 == 1)
            )
            if index % 2 == 0:
                tools = response.get("result", {}).get("tools")
                require(
                    isinstance(tools, list)
                    and any(item.get("name") == "cognivium_query" for item in tools),
                    "MCP tool list differs",
                )
            else:
                result = response.get("result", {})
                require(result.get("isError") is False, "MCP query result differs")
            latencies.append(elapsed)
        wall = time.monotonic_ns() - started
        require(process.stdin is not None, "MCP stdin is absent")
        process.stdin.close()
        return_code = process.wait(timeout=PROCESS_TIMEOUT_SECONDS)
        require(return_code == 0, f"MCP process exited nonzero: {return_code}")
        resources = sampler.finish()
        return (
            {
                "operations": MCP_REQUESTS,
                "wall_ns": wall,
                "latencies_ns": latencies,
                "throughput_milli": MCP_REQUESTS * 1_000_000_000_000 // wall,
            },
            resources,
        )
    except BaseException:
        force_stop(process)
        if sampler is not None:
            try:
                sampler.finish()
            except WorkloadError:
                pass
        raise


def run_cli(
    binary: Path,
    arguments: list[str],
    log: Path,
    *,
    execution: ProductExecution | None = None,
    role: str,
) -> tuple[int, dict[str, int], bytes]:
    started = time.monotonic_ns()
    process = subprocess.Popen(
        product_command(execution, role, binary, arguments),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=log.open("xb"),
        start_new_session=True,
    )
    sampler = None
    try:
        sampler = ProcessSampler(process)
        stdout, _ = process.communicate(timeout=PROCESS_TIMEOUT_SECONDS)
        elapsed = time.monotonic_ns() - started
        require(process.returncode == 0, f"CLI process exited nonzero: {arguments[0]}")
        return elapsed, sampler.finish(), stdout
    except BaseException:
        force_stop(process)
        if sampler is not None:
            try:
                sampler.finish()
            except WorkloadError:
                pass
        raise


def selected_metrics(value: dict[str, Any]) -> dict[str, Any]:
    keys = (
        "commit_seq",
        "resources",
        "queries_total",
        "query_result_memory_admissions_total",
        "query_result_memory_rejections",
        "query_wire_memory_admissions_total",
        "query_wire_memory_rejections",
        "query_wire_encoded_responses_total",
    )
    result = {key: value.get(key) for key in keys}
    require(
        all(
            isinstance(item, int) and not isinstance(item, bool)
            for item in result.values()
        ),
        "logical metrics oracle differs",
    )
    return result


def percentile(values: list[int], rank: int) -> int:
    return allocator_performance.nearest_rank(sorted(values), rank)


def check_logs(root: Path) -> None:
    for path in root.glob("*.log"):
        require(path.is_file() and not path.is_symlink(), "sample log differs")
        require(
            path.stat().st_size <= SAMPLE_LOG_LIMIT_BYTES,
            f"sample log exceeds bound: {path.name}",
        )
        require(
            TOKEN.encode() not in path.read_bytes(),
            f"sample log leaked credential: {path.name}",
        )


def run_sample(
    *,
    arm: str,
    candidate: dict[str, Any],
    source_tree: str,
    ordinal: int,
    root: Path,
    port: int,
    execution: ProductExecution | None = None,
) -> dict[str, Any]:
    require(arm in allocator_performance.ARMS, "workload arm differs")
    require(ordinal >= -1, "workload ordinal differs")
    require(
        root.is_absolute() and root.parent.is_dir() and not root.exists(),
        "workload root differs",
    )
    root.mkdir(mode=0o700)
    data_dir = root / "data"
    identity = allocator_correctness.expected_identity(arm)
    daemon_record = candidate["artifacts"]["cogniviumd"]
    mcp_record = candidate["artifacts"]["cognivium-mcp"]
    daemon = verify_artifact(
        daemon_record["path"],
        daemon_record["sha256"],
        identity,
        execution=execution,
        role="daemon-identity",
    )
    mcp = verify_artifact(
        mcp_record["path"],
        mcp_record["sha256"],
        identity,
        execution=execution,
        role="mcp-identity",
    )
    daemon_resources = []
    process = None
    sampler = None
    try:
        process, sampler = start_daemon(
            daemon,
            data_dir,
            port,
            root / "daemon.log",
            execution=execution,
            role="daemon",
        )
        preload(port, ordinal)
        mixed = run_mixed(port, ordinal)
        mcp_result, mcp_resources = run_mcp(
            mcp, port, root / "mcp.log", execution=execution
        )
        metrics_client = connection(port)
        try:
            metrics_before = json_request(metrics_client, "GET", "/metrics")
        finally:
            metrics_client.close()
        require(isinstance(metrics_before, dict), "metrics response root differs")
        stop_process(process)
        daemon_resources.append(sampler.finish())
        process = None
        sampler = None

        checkpoint_ns, checkpoint_resources, _ = run_cli(
            daemon,
            ["checkpoint", "--data-dir", str(data_dir)],
            root / "checkpoint.log",
            execution=execution,
            role="checkpoint",
        )
        daemon_resources.append(checkpoint_resources)
        _, verify_resources, verify_stdout = run_cli(
            daemon,
            ["verify", "--data-dir", str(data_dir)],
            root / "verify.log",
            execution=execution,
            role="verify",
        )
        daemon_resources.append(verify_resources)
        verify_value = json.loads(verify_stdout)
        require(verify_value.get("valid") is True, "offline verify oracle differs")

        reopen_started = time.monotonic_ns()
        process, sampler = start_daemon(
            daemon,
            data_dir,
            port,
            root / "reopen.log",
            execution=execution,
            role="reopen-daemon",
        )
        reopen_ready_ns = time.monotonic_ns() - reopen_started
        client = connection(port)
        try:
            final_id = f"perf-{ordinal}-write-1-{WRITES_PER_WORKER - 1}"
            final = json_request(client, "GET", f"/v1/resources/{final_id}")
            metrics_after = json_request(client, "GET", "/metrics")
        finally:
            client.close()
        require(
            isinstance(final, dict) and isinstance(metrics_after, dict),
            "reopen response root differs",
        )
        require(
            final.get("id") == final_id and final.get("version") == 1,
            "reopen resource oracle differs",
        )
        stop_process(process)
        daemon_resources.append(sampler.finish())
        process = None
        sampler = None
        check_logs(root)
        mixed_latencies = mixed["latencies_ns"]
        mcp_latencies = mcp_result["latencies_ns"]
        daemon_resource = merge_resources(daemon_resources)
        sample = {
            "schema": allocator_performance.SAMPLE_SCHEMA,
            "arm": arm,
            "ordinal": ordinal,
            "warmup": ordinal == -1,
            "source_tree": source_tree,
            "artifact_sha256": {
                "cogniviumd": daemon_record["sha256"],
                "cognivium-mcp": mcp_record["sha256"],
            },
            "oracle": {
                "preloaded_resources": PRELOAD_RESOURCES,
                "written_resources": 2 * WRITES_PER_WORKER,
                "verify_commit_seq": verify_value.get("commit_seq"),
                "final_resource_id": final_id,
                "final_resource_version": final.get("version"),
                "metrics_before": selected_metrics(metrics_before),
                "metrics_after": selected_metrics(metrics_after),
            },
            "metrics": {
                "mixed_throughput_milli": mixed["throughput_milli"],
                "mixed_p95_ns": percentile(mixed_latencies, 95),
                "mixed_p99_ns": percentile(mixed_latencies, 99),
                "mcp_throughput_milli": mcp_result["throughput_milli"],
                "mcp_p95_ns": percentile(mcp_latencies, 95),
                "mcp_p99_ns": percentile(mcp_latencies, 99),
                "checkpoint_ns": checkpoint_ns,
                "reopen_ready_ns": reopen_ready_ns,
                "daemon_peak_rss_bytes": daemon_resource["peak_rss_bytes"],
                "mcp_peak_rss_bytes": mcp_resources["peak_rss_bytes"],
            },
            "resources": {"daemon": daemon_resource, "mcp": mcp_resources},
            "cgroup": None,
        }
        allocator_performance.sample_metrics(sample)
        require(
            digest(daemon) == daemon_record["sha256"], "daemon changed during workload"
        )
        require(digest(mcp) == mcp_record["sha256"], "MCP changed during workload")
        return sample
    finally:
        if process is not None and process.poll() is None:
            os.kill(process.pid, signal.SIGKILL)
            process.wait(timeout=5)
        if sampler is not None:
            try:
                sampler.finish()
            except WorkloadError:
                pass
