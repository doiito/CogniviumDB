#!/usr/bin/env python3
"""Actual daemon/CLI/HTTP/restart contracts; no performance certification."""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request

from file_sha256 import sha256_stream


def sha(path):
    with Path(path).open("rb") as stream:
        return sha256_stream(stream).hexdigest()


def private(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False) + "\n")
    path.chmod(0o600)


def run(program, output):
    records = []
    loopback = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    result = {"program": str(program), "programSha256": sha(program), "contracts": [], "commands": records}
    output.mkdir(parents=True, exist_ok=True)
    def persist():
        (output / "process-progress.json").write_text(json.dumps(result, indent=2) + "\n")
    def command(args, expected=0):
        log = output / f"command-{len(records):02d}.log"
        start = time.monotonic()
        with log.open("wb") as stream:
            child = subprocess.run([str(program), *map(str, args)], stdout=stream, stderr=subprocess.STDOUT, timeout=60)
        records.append({"argv": [str(program), *map(str, args)], "exitCode": child.returncode,
                        "seconds": time.monotonic() - start, "log": str(log), "logSha256": sha(log)})
        persist()
        assert child.returncode == expected, f"CLI {child.returncode}: {log}"
    def http(port, path, token=None):
        request = urllib.request.Request(f"http://127.0.0.1:{port}{path}")
        if token:
            request.add_header("Authorization", "Bearer " + token)
        try:
            with loopback.open(request, timeout=2) as response:
                return response.status
        except urllib.error.HTTPError as error:
            return error.code
        except (OSError, TimeoutError):
            return None
    class Daemon:
        def __init__(self, data, config, readonly=False):
            with socket.socket() as reserved:
                reserved.bind(("127.0.0.1", 0))
                self.port = reserved.getsockname()[1]
            log = output / f"daemon-{len(records):02d}.log"
            self.stream = log.open("wb")
            args = ["serve", "--data-dir", data, "--listen", f"127.0.0.1:{self.port}",
                    "--security-anchor-control-file", config, "--index-maintenance-interval-ms", "0"]
            if readonly:
                args += ["--access-mode", "read-only-replica"]
            env = os.environ.copy()
            for key in ("COGNIVIUM_API_KEYS_FILE", "COGNIVIUM_SIGNED_TOKEN_TRUST_FILE", "COGNIVIUM_OIDC_AUTHORIZATION_FILE"):
                env.pop(key, None)
            env["COGNIVIUM_API_KEYS"] = "health-a=tenant-a|allow=metrics.read,health-b=tenant-b|allow=metrics.read"
            self.child = subprocess.Popen([str(program), *map(str, args)], env=env, stdout=self.stream, stderr=subprocess.STDOUT)
            self.record = {"argv": [str(program), *map(str, args)], "pid": self.child.pid, "log": str(log)}
            records.append(self.record)
            persist()
        def wait(self, path, status, token=None):
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                assert self.child.poll() is None, f"daemon stopped: {self.record['log']}"
                if http(self.port, path, token) == status:
                    return
                time.sleep(0.05)
            raise AssertionError(f"expected {status} for {path}: {self.record['log']}")
        def stop(self):
            if self.child.poll() is None:
                self.child.send_signal(signal.SIGTERM)
            try:
                code = self.child.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.child.kill()
                self.child.wait()
                raise AssertionError("daemon did not settle owned operations during shutdown")
            finally:
                self.stream.close()
            self.record.update(exitCode=code, logSha256=sha(self.record["log"]))
            persist()
            assert code == 0, self.record

    active = None
    with tempfile.TemporaryDirectory(prefix="security-anchor-daemon-", dir=os.environ["TMPDIR"]) as scratch:
        root = Path(scratch)
        data, source = root / "db", root / "source"
        source.mkdir(mode=0o700)
        config = root / "control.json"
        config_value = {"format": "cognivium.security-anchor-control.v1", "source": str(source),
                        "authority": "control-a", "mode": "publish", "refresh_interval_ms": 250,
                        "tenants": [{"tenant": "tenant-a", "subject": "admin", "identity_generation": 7}]}
        private(config, config_value)
        result["configuration"] = {"value": config_value, "sha256": sha(config)}
        policy = root / "policy.json"
        def publish(generation):
            value = {"format": "cognivium.object-policy.v1", "tenant": "tenant-a", "generation": generation,
                     "rules": [{"id": "manage", "effect": "allow", "actions": ["security.policy.manage", "security.labels.manage", "security.labels.read"],
                                "selector": {"subjects": ["admin"]}, "fields": {"all": True, "names": []}}]}
            private(policy, value)
            args = ["security-anchor", "--data-dir", data, "--control-file", config,
                    "publish-policy", "--tenant", "tenant-a", "--document", policy,
                    "--idempotency-key", f"policy-{generation}"]
            args += ["--bootstrap"] if generation == 1 else ["--expected-generation", str(generation - 1)]
            result.setdefault("policies", []).append({"value": value, "sha256": sha(policy)})
            command(args)
        try:
            publish(1)
            for args in [["bind-tenant", "--tenant", "tenant-a", "--idempotency-key", "bind"],
                         ["initialize-source"], ["bootstrap-tenant", "--tenant", "tenant-a"]]:
                command(["security-anchor", "--data-dir", data, "--control-file", config, *args])
            active = Daemon(data, config)
            active.wait("/health/ready", 200)
            active.wait("/health/security", 200, "health-a")
            assert http(active.port, "/health/security") == 401
            assert http(active.port, "/health/security", "health-b") == 503
            head = next(path / "HEAD" for path in source.iterdir() if path.is_dir())
            saved = root / "saved-head"
            head.rename(saved)
            active.wait("/health/ready", 503)
            active.wait("/health/security", 503, "health-a")
            active.wait("/health/live", 200)
            saved.rename(head)
            active.wait("/health/ready", 200)
            active.stop()
            active = None
            result["contracts"].append("actual CLI bootstrap, daemon health gates, source failure/recovery and settled SIGTERM")
            before = sha(head)
            publish(2)
            assert sha(head) == before, "native policy publication implicitly changed independent source"
            active = Daemon(data, config)
            active.wait("/health/ready", 200)
            assert sha(head) != before, "actual daemon did not publish the staged native successor"
            result["publishedHead"] = {"sha256": sha(head), "revision": int.from_bytes(head.read_bytes()[80:88], "little")}
            active.stop()
            active = None
            result["contracts"].append("actual native policy advance while stopped, restart forward-CAS activation")
            publish(3)
            before = {str(path.relative_to(source)): sha(path) for path in source.rglob("*") if path.is_file()}
            observe = root / "observe.json"
            private(observe, {**config_value, "mode": "observe"})
            active = Daemon(data, observe, True)
            active.wait("/health/live", 200)
            active.wait("/health/ready", 503)
            active.wait("/health/security", 503, "health-a")
            time.sleep(0.6)
            active.stop()
            active = None
            after = {str(path.relative_to(source)): sha(path) for path in source.rglob("*") if path.is_file()}
            assert before == after, "readonly observer modified an independent head or bootstrap file"
            result["readonlySourceFiles"] = after
            result["contracts"].append("actual readonly daemon stays staged and never publishes or bootstraps")
            result["passed"] = True
        except BaseException as error:
            result.update(passed=False, failure=f"{type(error).__name__}: {error}")
            raise
        finally:
            try:
                if active is not None:
                    active.stop()
            finally:
                (output / "process-terminal.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps({"passed": result["passed"], "contracts": len(result["contracts"]), "output": str(output)}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--daemon", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run(args.daemon.resolve(), args.output.resolve())
