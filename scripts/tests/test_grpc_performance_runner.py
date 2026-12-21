#!/usr/bin/env python3
from __future__ import annotations

import hashlib
import importlib.util
import json
import shutil
import stat
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
LIB = ROOT / "scripts" / "lib"
sys.path.insert(0, str(LIB))
SPEC = importlib.util.spec_from_file_location(
    "grpc_performance_runner_test", LIB / "grpc_performance_runner.py"
)
assert SPEC is not None and SPEC.loader is not None
RUNNER = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = RUNNER
SPEC.loader.exec_module(RUNNER)


class GrpcPerformanceRunnerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = Path(tempfile.mkdtemp()).resolve()
        self.root = self.temporary / "fixture"
        self.root.mkdir(mode=0o700)
        self.ordinal = 7
        self.fixture_digest = "a" * 64
        self.token = "grpc-performance-" + "b" * 64
        self.expires = time.time_ns() // 1_000_000 + 47 * 60 * 60 * 1000
        self.build_fixture()

    def tearDown(self) -> None:
        for path in self.temporary.rglob("*"):
            try:
                path.chmod(0o700 if path.is_dir() else 0o600)
            except FileNotFoundError:
                pass
        shutil.rmtree(self.temporary)

    def private(self, relative: str, payload: bytes) -> None:
        path = self.root / relative
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        path.write_bytes(payload)
        path.chmod(0o600)

    def build_fixture(self) -> None:
        for relative in (
            "shared",
            "http/database",
            "http/security-source",
            "grpc/database",
            "grpc/security-source",
        ):
            (self.root / relative).mkdir(mode=0o700, parents=True, exist_ok=True)
        for name in (
            "server-ca.pem",
            "client-ca.pem",
            "server.pem",
            "server.key",
            "client.pem",
            "client.key",
        ):
            self.private(f"shared/{name}", f"fixture-{name}".encode())
        api_key = (
            f"{self.token}=tenant-a|subject=reader|"
            "allow=resource.read+query.execute+metrics.read+audit.read|"
            "workspaces=space-a|purposes=research|resources=resource+query+metrics|"
            f"policy_generation=7|expires_at_ms={self.expires}"
        )
        self.private("shared/api-keys.txt", api_key.encode())
        secrets = {
            "schema": RUNNER.CLIENT_SECRETS_SCHEMA,
            "bearer_token": self.token,
            "server_ca_file": str(self.root / "shared/server-ca.pem"),
            "client_certificate_file": str(self.root / "shared/client.pem"),
            "client_private_key_file": str(self.root / "shared/client.key"),
            "server_name": "localhost",
            "expires_at_ms": self.expires,
        }
        self.private("shared/client-secrets.json", json.dumps(secrets).encode())
        tls = {
            "format": "cognivium.transport-tls.v1",
            "generation": 1,
            "mode": "mutual-spiffe",
            "certificateChainFile": str(self.root / "shared/server.pem"),
            "privateKeyFile": str(self.root / "shared/server.key"),
            "clientCaFile": str(self.root / "shared/client-ca.pem"),
            "trustDomains": ["example.org"],
            "bindings": [
                {
                    "identity": "spiffe://example.org/agents/performance-reader",
                    "tenants": ["tenant-a"],
                    "subjects": ["reader"],
                    "actions": [
                        "audit.read",
                        "metrics.read",
                        "query.execute",
                        "resource.read",
                    ],
                }
            ],
            "connections": {"maximumConcurrent": 64, "maximumPerIp": 64},
            "handshake": {
                "timeoutMillis": 3000,
                "maximumConcurrent": 16,
                "acceptedQueue": 16,
            },
        }
        self.private("shared/transport-tls.json", json.dumps(tls).encode())
        for arm in RUNNER.grpc_performance.ARMS:
            control = {
                "format": "cognivium.security-anchor-control.v1",
                "source": str(self.root / arm / "security-source"),
                "authority": "grpc-performance-fixture",
                "mode": "publish",
                "refresh_interval_ms": 1000,
                "work_timeout_ms": 30000,
                "work_candidates": 65536,
                "work_io_bytes": 268435456,
                "tenants": [
                    {
                        "tenant": "tenant-a",
                        "subject": "admin",
                        "identity_generation": 7,
                    }
                ],
            }
            self.private(f"{arm}/security-control.json", json.dumps(control).encode())
            self.private(f"{arm}/database/CURRENT", b"fixture")
        self.publish_manifest()

    def publish_manifest(self) -> None:
        directories = []
        files = []
        for path in sorted(self.root.rglob("*")):
            if path.name == "fixture-manifest.json":
                continue
            relative = path.relative_to(self.root).as_posix()
            metadata = path.lstat()
            if path.is_dir():
                directories.append(
                    {"path": relative, "mode": stat.S_IMODE(metadata.st_mode)}
                )
            else:
                raw = path.read_bytes()
                files.append(
                    {
                        "path": relative,
                        "bytes": len(raw),
                        "mode": stat.S_IMODE(metadata.st_mode),
                        "sha256": hashlib.sha256(raw).hexdigest(),
                    }
                )
        manifest = {
            "schema": RUNNER.FIXTURE_SCHEMA,
            "ordinal": self.ordinal,
            "fixture_digest": self.fixture_digest,
            "shape": RUNNER.SHAPE,
            "base_head_seq": 8193,
            "arm_head_seq": 8194,
            "arms": {
                arm: {
                    "database": f"{arm}/database",
                    "security_source": f"{arm}/security-source",
                    "security_control_file": f"{arm}/security-control.json",
                }
                for arm in RUNNER.grpc_performance.ARMS
            },
            "shared": {
                "api_keys_file": "shared/api-keys.txt",
                "client_secrets_file": "shared/client-secrets.json",
                "transport_tls_file": "shared/transport-tls.json",
            },
            "directories": directories,
            "files": files,
        }
        path = self.root / "fixture-manifest.json"
        if path.exists():
            path.chmod(0o600)
        path.write_bytes(json.dumps(manifest, separators=(",", ":")).encode())
        path.chmod(0o400)

    @staticmethod
    def workload(name: str) -> dict:
        shape = RUNNER.grpc_performance.WORKLOAD_SHAPES[name]
        completed = shape["completed_queries"]
        pages = shape["pages"]
        payload = shape["payload_bytes"]
        elapsed = completed * 1_000_000

        def process(cpu: int, rss: int) -> dict:
            return {
                "user_cpu_ns": cpu * 3 // 4,
                "system_cpu_ns": cpu // 4,
                "sched_runtime_ns": cpu,
                "run_delay_ns": 0,
                "timeslices": completed,
                "peak_rss_bytes": rss,
                "hwm_bytes": rss,
                "fd_start": 4,
                "fd_peak": 5,
                "fd_end": 4,
                "threads_start": 2,
                "threads_peak": 3,
                "threads_end": 2,
                "io_delta": {
                    "rchar": payload,
                    "wchar": 0,
                    "syscr": pages,
                    "syscw": 0,
                    "read_bytes": 0,
                    "write_bytes": 0,
                },
            }

        return {
            "latencies_ns": [1_000_000] * completed,
            "elapsed_ns": elapsed,
            **shape,
            "wire_bytes": payload + pages * 64,
            "consumer": process(elapsed // 4, 64 * 1024 * 1024),
            "daemon": process(elapsed // 2, 128 * 1024 * 1024),
            "daemon_query": {
                "encoded_responses": pages,
                "encoded_bytes": payload + pages * 32,
                "issued_sessions": completed,
                "issued_tokens": pages - completed,
            },
            "errors": 0,
            "deadline_misses": 0,
            "retries": 0,
            "reconnects": 0,
            "ownership_clean": True,
            "fresh_query": True,
            "oracle_digest": "c" * 64,
        }

    def consumer_output(self, arm: str = "grpc") -> dict:
        return {
            "schema": RUNNER.CONSUMER_SCHEMA,
            "arm": arm,
            "fixture_digest": self.fixture_digest,
            "workloads": {
                name: self.workload(name) for name in RUNNER.grpc_performance.WORKLOADS
            },
        }

    def test_fixture_verification_binds_closure_permissions_and_secrets(self) -> None:
        verified = RUNNER.verify_fixture(str(self.root), expected_ordinal=self.ordinal)
        self.assertEqual(verified.fixture_digest, self.fixture_digest)
        self.assertEqual(verified.bearer_token, self.token)
        self.assertNotIn(self.token, repr(verified))
        arguments = RUNNER.daemon_arguments(verified, "grpc", 19443)
        self.assertEqual(arguments[0], "serve")
        self.assertIn(str(self.root / "grpc/database"), arguments)
        self.assertNotIn(self.token, arguments)

    def test_fixture_rejects_content_tamper_and_extra_member(self) -> None:
        path = self.root / "grpc/database/CURRENT"
        path.write_bytes(b"tampered")
        with self.assertRaises(RUNNER.RunnerError):
            RUNNER.verify_fixture(str(self.root))

        self.build_fixture_reset()
        self.private("unmanaged", b"extra")
        with self.assertRaises(RUNNER.RunnerError):
            RUNNER.verify_fixture(str(self.root))

    def build_fixture_reset(self) -> None:
        for path in sorted(self.root.rglob("*"), reverse=True):
            if path.is_dir():
                path.rmdir()
            else:
                path.chmod(0o600)
                path.unlink()
        self.build_fixture()

    def test_fixture_rejects_duplicate_json_and_public_secret_mode(self) -> None:
        manifest = self.root / "fixture-manifest.json"
        manifest.chmod(0o600)
        manifest.write_bytes(b'{"schema":"first","schema":"second"}')
        manifest.chmod(0o400)
        with self.assertRaisesRegex(RUNNER.RunnerError, "duplicate JSON field"):
            RUNNER.verify_fixture(str(self.root))

        self.build_fixture_reset()
        (self.root / "shared/client-secrets.json").chmod(0o640)
        with self.assertRaises(RUNNER.RunnerError):
            RUNNER.verify_fixture(str(self.root))

    def test_fixture_rejects_expired_credentials(self) -> None:
        secrets_path = self.root / "shared/client-secrets.json"
        secrets = json.loads(secrets_path.read_text())
        secrets["expires_at_ms"] = time.time_ns() // 1_000_000 - 1
        secrets_path.write_text(json.dumps(secrets))
        self.publish_manifest()
        with self.assertRaisesRegex(RUNNER.RunnerError, "credential lifetime"):
            RUNNER.verify_fixture(str(self.root))

    def test_consumer_output_is_wrapped_and_fail_closed(self) -> None:
        fixture = RUNNER.verify_fixture(str(self.root))
        raw = json.dumps(self.consumer_output(), separators=(",", ":")).encode()
        sample = RUNNER.sample_from_consumer(
            raw,
            fixture=fixture,
            arm="grpc",
            source_tree="d" * 40,
            daemon_claim={"manifest_sha256": "e" * 64, "cogniviumd_sha256": "f" * 64},
            consumer_claim={"manifest_sha256": "1" * 64, "binary_sha256": "2" * 64},
        )
        self.assertIsNone(sample["cgroups"])
        self.assertEqual(sample["ordinal"], self.ordinal)

        malformed = self.consumer_output()
        malformed["workloads"]["small-three-page"]["errors"] = 1
        with self.assertRaises(RUNNER.RunnerError):
            RUNNER.sample_from_consumer(
                json.dumps(malformed).encode(),
                fixture=fixture,
                arm="grpc",
                source_tree="d" * 40,
                daemon_claim=sample["daemon_bundle"],
                consumer_claim=sample["consumer_bundle"],
            )

    def test_sealed_bundles_require_exact_members_and_one_allocator(self) -> None:
        tree = "d" * 40

        def executable(name: str) -> Path:
            path = self.temporary / name
            path.write_text(
                "#!/bin/sh\n"
                'if [ "$1" = --allocator-build-info ]; then\n'
                "  echo 'cognivium-process-allocator-v1 family=system "
                "wrapper=none source=rust-std tls=system target-env=gnu'\n"
                "  exit 0\n"
                "fi\n"
                "exit 0\n"
            )
            path.chmod(0o700)
            return path

        daemon = executable("daemon")
        fixture = executable("fixture-bin")
        live = executable("live-bin")
        daemon_root = self.temporary / "daemon-bundle"
        tool_root = self.temporary / "tool-bundle"
        RUNNER.sealed_artifacts.seal(
            str(daemon_root),
            tree,
            [f"cogniviumd={daemon}"],
            require_allocator_build_identity=True,
        )
        RUNNER.sealed_artifacts.seal(
            str(tool_root),
            tree,
            [
                f"grpc_performance_fixture={fixture}",
                f"grpc_performance_live={live}",
            ],
            require_allocator_build_identity=True,
        )
        bundles = RUNNER.verify_bundles(str(daemon_root), str(tool_root), tree)
        self.assertEqual(bundles.daemon.name, "cogniviumd")
        self.assertEqual(bundles.live.name, "grpc_performance_live")

    def test_direct_lifecycle_starts_and_gracefully_stops_products(self) -> None:
        fixture = RUNNER.verify_fixture(str(self.root))
        daemon = self.temporary / "fake-daemon.py"
        daemon.write_text(
            """#!/usr/bin/env python3
import signal, time
running = True
def stop(_signal, _frame):
    global running
    running = False
signal.signal(signal.SIGTERM, stop)
while running:
    time.sleep(0.01)
"""
        )
        daemon.chmod(0o700)
        live = self.temporary / "fake-live.py"
        live.write_text(
            """#!/usr/bin/env python3
import json, sys
scenario = json.load(open(sys.argv[1], encoding='utf-8'))
template = json.loads(sys.stdin.read() or '{}')
template['arm'] = scenario['arm']
template['fixture_digest'] = scenario['fixture_digest']
print(json.dumps(template, separators=(',', ':')))
"""
        )
        live.chmod(0o700)
        # The fake consumer reads no stdin in the runner, so bake the output into it.
        payload = json.dumps(self.consumer_output(), separators=(",", ":"))
        live.write_text(
            live.read_text().replace(
                "template = json.loads(sys.stdin.read() or '{}')",
                f"template = json.loads({payload!r})",
            )
        )
        live.chmod(0o700)
        snapshots = {
            "manifest_sha256": "3" * 64,
            "artifacts": {
                "cogniviumd": {"sha256": "4" * 64},
                "grpc_performance_live": {"sha256": "5" * 64},
            },
        }
        bundles = RUNNER.BundleSet(
            daemon_snapshot=snapshots,
            tool_snapshot=snapshots,
            daemon=daemon,
            fixture=live,
            live=live,
        )
        scratch = self.temporary / "scratch"
        scratch.mkdir(mode=0o700)
        with mock.patch.object(RUNNER, "_wait_ready", return_value=None):
            sample = RUNNER.run_arm(
                fixture=fixture,
                arm="grpc",
                port=19444,
                bundles=bundles,
                source_tree="6" * 40,
                scratch=scratch,
                execution=RUNNER.DirectExecution(),
            )
        self.assertEqual(sample["arm"], "grpc")
        self.assertEqual((scratch / "consumer.stderr").read_bytes(), b"")
        self.assertNotIn(self.token.encode(), (scratch / "daemon.log").read_bytes())
        scenario = json.loads((scratch / "scenario.json").read_text())
        self.assertEqual(scenario["base_url"], "https://localhost:19444")

    def test_wait_ready_requires_authenticated_security_health(self) -> None:
        process = mock.Mock()
        process.poll.return_value = None
        log = self.temporary / "readiness.log"
        log.write_bytes(b"")
        context = mock.sentinel.tls_context
        with (
            mock.patch.object(
                RUNNER, "_readiness_tls_context", return_value=context
            ) as build_context,
            mock.patch.object(
                RUNNER, "_security_ready", side_effect=[False, False, True]
            ) as security_ready,
            mock.patch.object(RUNNER.time, "sleep") as sleep,
        ):
            RUNNER._wait_ready(process, 19444, log, mock.sentinel.fixture)
        build_context.assert_called_once_with(mock.sentinel.fixture)
        self.assertEqual(security_ready.call_count, 3)
        security_ready.assert_called_with(mock.sentinel.fixture, 19444, context)
        self.assertEqual(sleep.call_count, 2)
        self.assertEqual(process.poll.call_count, 3)

    def test_security_readiness_binds_fixture_tls_and_bearer(self) -> None:
        fixture = mock.Mock()
        fixture.server_ca_file = self.root / "shared/server-ca.pem"
        fixture.client_certificate_file = self.root / "shared/client.pem"
        fixture.client_private_key_file = self.root / "shared/client.key"
        fixture.server_name = "localhost"
        fixture.bearer_token = self.token
        context = mock.Mock()
        with mock.patch.object(
            RUNNER.ssl, "create_default_context", return_value=context
        ) as create_context:
            self.assertIs(RUNNER._readiness_tls_context(fixture), context)
        create_context.assert_called_once_with(cafile=str(fixture.server_ca_file))
        context.load_cert_chain.assert_called_once_with(
            certfile=str(fixture.client_certificate_file),
            keyfile=str(fixture.client_private_key_file),
        )

        response = mock.Mock()
        response.status = 200
        response.read.return_value = b'{"status":"ready"}'
        connection = mock.Mock()
        connection.getresponse.return_value = response
        with mock.patch.object(
            RUNNER.http.client, "HTTPSConnection", return_value=connection
        ) as connect:
            self.assertTrue(RUNNER._security_ready(fixture, 19444, context))
        connect.assert_called_once_with(
            "localhost",
            19444,
            timeout=RUNNER.READINESS_PROBE_TIMEOUT_SECONDS,
            context=context,
        )
        connection.request.assert_called_once_with(
            "GET",
            "/health/security",
            headers={
                "Accept": "application/json",
                "Authorization": f"Bearer {self.token}",
                "Connection": "close",
                "X-Cognivium-Purpose": RUNNER.FIXTURE_PURPOSE,
                "X-Cognivium-Workspace": RUNNER.FIXTURE_WORKSPACE,
            },
        )
        response.read.assert_called_once_with(RUNNER.MAXIMUM_READINESS_BYTES + 1)
        connection.close.assert_called_once_with()

    def test_security_readiness_only_retries_exact_not_ready(self) -> None:
        fixture = mock.Mock()
        fixture.server_name = "localhost"
        fixture.bearer_token = self.token
        context = mock.sentinel.tls_context
        response = mock.Mock(status=503)
        response.read.return_value = b'{"status":"not_ready"}'
        connection = mock.Mock()
        connection.getresponse.return_value = response
        with mock.patch.object(
            RUNNER.http.client, "HTTPSConnection", return_value=connection
        ):
            self.assertFalse(RUNNER._security_ready(fixture, 19444, context))
        connection.close.assert_called_once_with()

        response.status = 403
        response.read.return_value = b'{"code":"AUTHORIZATION_CONSTRAINT_DENIED"}'
        connection = mock.Mock()
        connection.getresponse.return_value = response
        with (
            mock.patch.object(
                RUNNER.http.client, "HTTPSConnection", return_value=connection
            ),
            self.assertRaisesRegex(
                RUNNER.RunnerError,
                r"daemon security readiness HTTP status differs: 403",
            ),
        ):
            RUNNER._security_ready(fixture, 19444, context)
        connection.close.assert_called_once_with()

        response.status = 503
        response.read.return_value = b'{"status":"ready"}'
        connection = mock.Mock()
        connection.getresponse.return_value = response
        with (
            mock.patch.object(
                RUNNER.http.client, "HTTPSConnection", return_value=connection
            ),
            self.assertRaisesRegex(
                RUNNER.RunnerError,
                r"daemon security readiness response differs",
            ),
        ):
            RUNNER._security_ready(fixture, 19444, context)
        connection.close.assert_called_once_with()

    def test_production_plan_is_fixed_warmup_plus_thirty_abba_pairs(self) -> None:
        plan = RUNNER.production_execution_plan(20_000)
        self.assertEqual(len(plan), 31)
        self.assertEqual(
            plan[0],
            {
                "ordinal": -1,
                "fixture_seed": RUNNER.WARMUP_FIXTURE_SEED,
                "order": ("http", "grpc"),
                "ports": {"http": 20_000, "grpc": 20_001},
            },
        )
        self.assertEqual(plan[1]["order"], ("http", "grpc"))
        self.assertEqual(plan[2]["order"], ("grpc", "http"))
        self.assertEqual(plan[-1]["ordinal"], 29)
        self.assertEqual(plan[-1]["fixture_seed"], 29)
        ports = [port for item in plan for port in item["ports"].values()]
        self.assertEqual(len(ports), len(set(ports)))
        self.assertEqual(ports[-1], 20_061)
        with self.assertRaisesRegex(RUNNER.RunnerError, "exceeds 65535"):
            RUNNER.production_execution_plan(65_500)

    def test_production_dual_leaf_configs_cover_parent_without_overlap(self) -> None:
        parent = mock.Mock(cpus_effective=(0, 1, 2, 3), mems_effective=(0,))
        configs = RUNNER.production_cgroup_configs(parent, "0-1", "2-3", "0")
        self.assertEqual(
            configs["server"].memory_max_bytes,
            RUNNER.grpc_performance.SERVER_MEMORY_MAX_BYTES,
        )
        self.assertEqual(
            configs["load"].pids_max,
            RUNNER.grpc_performance.LOAD_PIDS_MAX,
        )
        with self.assertRaisesRegex(RUNNER.RunnerError, "overlap"):
            RUNNER.production_cgroup_configs(parent, "0-2", "2-3", "0")
        with self.assertRaisesRegex(RUNNER.RunnerError, "do not cover"):
            RUNNER.production_cgroup_configs(parent, "0", "2-3", "0")
        with self.assertRaisesRegex(RUNNER.RunnerError, "memory nodes"):
            RUNNER.production_cgroup_configs(parent, "0-1", "2-3", "1")

    def test_production_requires_exact_locked_musl_mimalloc_identity(self) -> None:
        identity = RUNNER.allocator_correctness.MIMALLOC_IDENTITY

        def bundles(value: str) -> RUNNER.BundleSet:
            return RUNNER.BundleSet(
                daemon_snapshot={
                    "artifacts": {"cogniviumd": {"allocator_build_identity": value}}
                },
                tool_snapshot={
                    "artifacts": {
                        "grpc_performance_fixture": {"allocator_build_identity": value},
                        "grpc_performance_live": {"allocator_build_identity": value},
                    }
                },
                daemon=self.temporary / "daemon",
                fixture=self.temporary / "fixture-bin",
                live=self.temporary / "live",
            )

        RUNNER._production_allocator(bundles(identity))
        with self.assertRaisesRegex(RUNNER.RunnerError, "musl mimalloc"):
            RUNNER._production_allocator(
                bundles(
                    "cognivium-process-allocator-v1 family=system wrapper=none "
                    "source=rust-std tls=system target-env=gnu"
                )
            )

    def test_production_pressure_uses_cpu_some_and_memory_io_full(self) -> None:
        def pressure(cpu: str, memory: str, io: str) -> dict[str, str]:
            def record(some: str, full: str) -> str:
                return (
                    f"some avg10={some} avg60={some} avg300=0.00 total=0\n"
                    f"full avg10={full} avg60={full} avg300=0.00 total=0\n"
                )

            return {
                "cpu": record(cpu, "99.00"),
                "memory": record("99.00", memory),
                "io": record("99.00", io),
            }

        self.assertTrue(RUNNER.pressure_admissible(pressure("5.00", "5.00", "5.00")))
        self.assertFalse(RUNNER.pressure_admissible(pressure("5.01", "0.00", "0.00")))
        self.assertFalse(RUNNER.pressure_admissible(pressure("0.00", "5.01", "0.00")))
        self.assertFalse(RUNNER.pressure_admissible(pressure("0.00", "0.00", "5.01")))

    def test_fixture_receipt_binds_verified_manifest_and_shape(self) -> None:
        fixture = RUNNER.verify_fixture(str(self.root))
        receipt = {
            "schema": "cognivium.grpc-performance-fixture-receipt.v1",
            "ordinal": self.ordinal,
            "fixture_digest": self.fixture_digest,
            "manifest_sha256": fixture.manifest_sha256,
            "resources": RUNNER.SHAPE["resources"],
        }
        self.assertEqual(
            RUNNER._verify_fixture_receipt(
                json.dumps(receipt, separators=(",", ":")).encode(), fixture
            ),
            receipt,
        )
        receipt["resources"] -= 1
        with self.assertRaisesRegex(RUNNER.RunnerError, "receipt differs"):
            RUNNER._verify_fixture_receipt(json.dumps(receipt).encode(), fixture)

    def test_cgroup_execution_separates_server_and_load_launchers(self) -> None:
        parent = mock.Mock(mount_root=Path("/sys/fs/cgroup"))
        server = mock.Mock()
        server.parent = parent
        server.path = Path("/sys/fs/cgroup/delegated/server")
        load = mock.Mock()
        load.parent = parent
        load.path = Path("/sys/fs/cgroup/delegated/load")
        server.membership_path.return_value = "/delegated/server"
        load.membership_path.return_value = "/delegated/load"
        binary = self.temporary / "product"
        binary.write_text("#!/bin/sh\nexit 0\n")
        binary.chmod(0o700)
        execution = RUNNER.CgroupProductExecution(server, load)
        server_command = execution.command("server", binary, ["serve"])
        load_command = execution.command("load", binary, ["scenario"])
        self.assertIn(str(server.path), server_command)
        self.assertIn(str(load.path), load_command)
        self.assertNotEqual(server_command, load_command)
        server_process = mock.Mock(pid=101)
        server_process.poll.return_value = None
        load_process = mock.Mock(pid=102)
        load_process.poll.return_value = None
        execution.started("server", server_process)
        execution.started("load", load_process)
        server.verify_pid.assert_called_once_with(101)
        load.verify_pid.assert_called_once_with(102)
        self.assertEqual(
            execution.evidence("server"), (["server"], "/delegated/server")
        )
        self.assertEqual(execution.evidence("load"), (["load"], "/delegated/load"))

    def test_production_cli_has_no_pair_count_override(self) -> None:
        parsed = RUNNER.parser().parse_args(
            [
                "production-certification",
                "--daemon-root",
                "/daemon",
                "--tool-root",
                "/tools",
                "--source-tree",
                "d" * 40,
                "--output",
                "/output",
                "--scratch-parent",
                "/scratch",
                "--cgroup-mount",
                "/sys/fs/cgroup",
                "--delegated-parent",
                "/sys/fs/cgroup/delegated",
                "--server-cpus",
                "0-1",
                "--load-cpus",
                "2-3",
                "--mems",
                "0",
            ]
        )
        self.assertEqual(parsed.command, "production-certification")
        self.assertFalse(hasattr(parsed, "pairs"))

    def test_production_orchestrator_runs_62_arms_and_cleans_pair_fixtures(
        self,
    ) -> None:
        identity = RUNNER.allocator_correctness.MIMALLOC_IDENTITY
        bundles = RUNNER.BundleSet(
            daemon_snapshot={
                "root": str(self.temporary / "daemon-bundle"),
                "artifacts": {"cogniviumd": {"allocator_build_identity": identity}},
            },
            tool_snapshot={
                "root": str(self.temporary / "tool-bundle"),
                "artifacts": {
                    "grpc_performance_fixture": {"allocator_build_identity": identity},
                    "grpc_performance_live": {"allocator_build_identity": identity},
                },
            },
            daemon=self.temporary / "daemon",
            fixture=self.temporary / "fixture-bin",
            live=self.temporary / "live",
        )
        mount = self.temporary / "cgroup"
        delegated = mount / "delegated"
        delegated.mkdir(parents=True)
        scratch_parent = self.temporary / "production-scratch"
        scratch_parent.mkdir()
        output = self.temporary / "evidence"
        parent = mock.Mock(
            path=delegated,
            cpus_effective=(0, 1, 2, 3),
            mems_effective=(0,),
        )
        leaves = []

        def leaf(*_args: object) -> mock.Mock:
            value = mock.Mock()
            leaves.append(value)
            return value

        parent.create_leaf.side_effect = leaf
        pressure = {
            resource: (
                "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
                "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            )
            for resource in ("cpu", "io", "memory")
        }
        finalized: dict[str, object] = {}

        def finalize(**arguments: object) -> dict:
            finalized.update(arguments)
            shutil.rmtree(Path(str(arguments["staging"])))
            Path(str(arguments["output"])).mkdir()
            return {"decision": {"certification_pass": True}}

        with (
            mock.patch.object(RUNNER.allocator_correctness, "clean_tree"),
            mock.patch.object(RUNNER, "verify_bundles", return_value=bundles),
            mock.patch.object(
                RUNNER.allocator_cgroup.DelegatedParent,
                "open",
                return_value=parent,
            ),
            mock.patch.object(
                RUNNER.cgroup_common,
                "capture_environment",
                return_value={"architecture": "x86_64"},
            ),
            mock.patch.object(
                RUNNER.allocator_pressure,
                "environment_preconditions",
                return_value=True,
            ),
            mock.patch.object(RUNNER.cgroup_common, "verify_parent"),
            mock.patch.object(RUNNER.cgroup_common, "stable_environment"),
            mock.patch.object(
                RUNNER.cgroup_common, "filesystem_type", return_value="ext4"
            ),
            mock.patch.object(RUNNER, "_pressure_capture", return_value=pressure),
            mock.patch.object(
                RUNNER, "generate_fixture", return_value=mock.sentinel.fixture
            ) as generate,
            mock.patch.object(
                RUNNER, "run_cgroup_arm", return_value={"schema": "sample"}
            ) as run_arm,
            mock.patch.object(RUNNER, "_write_production_sample") as write_sample,
            mock.patch.object(
                RUNNER.grpc_performance, "finalize", side_effect=finalize
            ),
            mock.patch.object(
                RUNNER.grpc_performance,
                "verify",
                return_value={
                    "source_tree": "d" * 40,
                    "pairs": 30,
                    "certification_eligible": True,
                    "certification_pass": True,
                },
            ),
        ):
            result = RUNNER.production_certification(
                daemon_root=str(self.temporary),
                tool_root=str(self.temporary),
                source_tree="d" * 40,
                output=str(output),
                scratch_parent=str(scratch_parent),
                cgroup_mount=str(mount),
                delegated_parent=str(delegated),
                server_cpus="0-1",
                load_cpus="2-3",
                mems="0",
                base_port=20_000,
            )
        self.assertTrue(result["decision"]["certification_pass"])
        self.assertEqual(generate.call_count, 31)
        self.assertEqual(run_arm.call_count, 62)
        self.assertEqual(write_sample.call_count, 62)
        self.assertEqual(len(leaves), 124)
        self.assertTrue(all(item.remove_empty.call_count == 1 for item in leaves))
        self.assertEqual(
            [call.kwargs["arm"] for call in run_arm.call_args_list[:6]],
            ["http", "grpc", "http", "grpc", "grpc", "http"],
        )
        self.assertEqual(
            [call.kwargs["sample_ordinal"] for call in run_arm.call_args_list[:6]],
            [-1, -1, 0, 0, 1, 1],
        )
        self.assertEqual(len(finalized["environment"]["pair_admission"]), 30)
        self.assertFalse(any(scratch_parent.iterdir()))
        self.assertTrue(output.is_dir())

    def test_production_failure_preserves_staging_scratch_and_leaves(self) -> None:
        identity = RUNNER.allocator_correctness.MIMALLOC_IDENTITY
        bundles = RUNNER.BundleSet(
            daemon_snapshot={
                "root": str(self.temporary / "daemon-bundle"),
                "artifacts": {"cogniviumd": {"allocator_build_identity": identity}},
            },
            tool_snapshot={
                "root": str(self.temporary / "tool-bundle"),
                "artifacts": {
                    "grpc_performance_fixture": {"allocator_build_identity": identity},
                    "grpc_performance_live": {"allocator_build_identity": identity},
                },
            },
            daemon=self.temporary / "daemon",
            fixture=self.temporary / "fixture-bin",
            live=self.temporary / "live",
        )
        mount = self.temporary / "failure-cgroup"
        delegated = mount / "delegated"
        delegated.mkdir(parents=True)
        scratch_parent = self.temporary / "failure-scratch"
        scratch_parent.mkdir()
        output = self.temporary / "failed-evidence"
        parent = mock.Mock(
            path=delegated,
            cpus_effective=(0, 1, 2, 3),
            mems_effective=(0,),
        )
        leaves = [mock.Mock(), mock.Mock()]
        parent.create_leaf.side_effect = leaves
        pressure = {
            resource: (
                "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
                "full avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"
            )
            for resource in ("cpu", "io", "memory")
        }
        with (
            mock.patch.object(RUNNER.allocator_correctness, "clean_tree"),
            mock.patch.object(RUNNER, "verify_bundles", return_value=bundles),
            mock.patch.object(
                RUNNER.allocator_cgroup.DelegatedParent,
                "open",
                return_value=parent,
            ),
            mock.patch.object(
                RUNNER.cgroup_common,
                "capture_environment",
                return_value={"architecture": "x86_64"},
            ),
            mock.patch.object(
                RUNNER.allocator_pressure,
                "environment_preconditions",
                return_value=True,
            ),
            mock.patch.object(RUNNER.cgroup_common, "verify_parent"),
            mock.patch.object(RUNNER.cgroup_common, "stable_environment"),
            mock.patch.object(
                RUNNER.cgroup_common, "filesystem_type", return_value="ext4"
            ),
            mock.patch.object(RUNNER, "_pressure_capture", return_value=pressure),
            mock.patch.object(
                RUNNER, "generate_fixture", return_value=mock.sentinel.fixture
            ),
            mock.patch.object(
                RUNNER,
                "run_cgroup_arm",
                side_effect=RUNNER.RunnerError("injected arm failure"),
            ),
            self.assertRaisesRegex(RUNNER.RunnerError, "injected arm failure"),
        ):
            RUNNER.production_certification(
                daemon_root=str(self.temporary),
                tool_root=str(self.temporary),
                source_tree="d" * 40,
                output=str(output),
                scratch_parent=str(scratch_parent),
                cgroup_mount=str(mount),
                delegated_parent=str(delegated),
                server_cpus="0-1",
                load_cpus="2-3",
                mems="0",
                base_port=20_000,
            )
        retained = list(scratch_parent.glob(".grpc-performance-production.*"))
        self.assertEqual(len(retained), 1)
        self.assertTrue((retained[0] / "warmup" / "fixture").is_dir())
        staging = list(self.temporary.glob(".failed-evidence.staging.*"))
        self.assertEqual(len(staging), 1)
        self.assertFalse(output.exists())
        self.assertTrue(all(leaf.remove_empty.call_count == 0 for leaf in leaves))


if __name__ == "__main__":
    unittest.main()
