"""Focused source-bound delivery gate; no production credential or AWS is needed."""

from pathlib import Path
import gzip
import hashlib
import io
import json
import os
import shutil
import signal
import subprocess
import sys
import tarfile
import time

ROOT_TEST = (
    "engine::encrypted_database::retention::tests::http::clients::"
    "actual_existing_sdks_and_mcp_replay_encrypted_receipts_after_service_process_restart"
)
CHILD_TEST = "engine::encrypted_database::retention::tests::http::clients::service::encrypted_retention_service_child"


def digest(path):
    with Path(os.fsdecode(path)).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def main():
    workspace = Path.cwd().resolve()
    evidence = Path(sys.argv[1]).resolve()
    assert evidence.is_relative_to(workspace / "target/verification")
    assert os.environ["CC"] == "/usr/local/gcc-14.2.0/bin/gcc"
    assert os.environ["RUSTUP_TOOLCHAIN"] == "1.98.1"
    assert os.environ["CARGO_BUILD_JOBS"] == "2"
    assert os.environ["CARGO_INCREMENTAL"] == "0"

    def git(*args):
        return subprocess.check_output(["git", *args])

    assert not git("status", "--porcelain=v1", "--untracked-files=all")
    head = git("rev-parse", "HEAD").decode().strip()
    sources = {
        os.fsdecode(p): digest(p) for p in git("ls-files", "-z").split(b"\0") if p
    }
    stages = []
    active = None
    env = dict(
        os.environ,
        GOCACHE=os.environ.get(
            "GOCACHE", str(workspace / "target/client-sdk/go-cache")
        ),
        GOPROXY="off",
        MYPYPATH=str(workspace / "sdk/python/src"),
    )

    def save(name, value):
        (evidence / name).write_text(json.dumps(value, indent=2) + "\n")

    def frozen():
        assert git("rev-parse", "HEAD").decode().strip() == head
        assert not git("status", "--porcelain=v1", "--untracked-files=all")
        assert all(digest(path) == sha for path, sha in sources.items())

    def run(name, argv, cwd=workspace, extra_env=None):
        nonlocal active
        frozen()
        report = evidence / (name + ".stdout")
        claim = None
        if argv[0] == "cargo":
            claim = subprocess.check_output(
                [
                    sys.executable,
                    "scripts/lib/cargo_target_owner.py",
                    "prepare",
                    str(report),
                    "--",
                    *argv,
                ],
                text=True,
            ).strip()
        guard = [
            sys.executable,
            "scripts/lib/capacity_guard.py",
            "--min-free-bytes",
            "21474836480",
        ]
        for path in [
            workspace,
            evidence,
            Path(env.get("CARGO_TARGET_DIR", str(workspace / "target"))),
            Path(env["TMPDIR"]),
            Path(env.get("CARGO_HOME", str(Path.home() / ".cargo"))),
        ]:
            guard += ["--path", str(path)]
        # The guard is addressed absolutely because Go builds run in sdk/go.
        guard[1] = str(workspace / guard[1])
        started = time.monotonic()
        print("START", name, flush=True)
        with (
            report.open("xb") as stdout,
            (evidence / (name + ".stderr")).open("xb") as stderr,
        ):
            active = subprocess.Popen(
                [*guard, "--", *argv],
                cwd=cwd,
                env=env | (extra_env or {}),
                stdout=stdout,
                stderr=stderr,
                start_new_session=True,
            )
            code = active.wait()
            active = None
        verify = None
        if claim is not None:
            verify = subprocess.run(
                [
                    sys.executable,
                    "scripts/lib/cargo_target_owner.py",
                    "verify",
                    claim,
                    str(report),
                ]
            ).returncode
        stages.append(
            dict(
                name=name,
                argv=argv,
                cwd=str(cwd),
                exit=code,
                owner_verify_exit=verify,
                seconds=time.monotonic() - started,
            )
        )
        save("stages.json", stages)
        frozen()
        print("END", name, code, flush=True)
        assert code == 0 and verify in (None, 0), (name, code, verify)
        return report

    def stop(number, _frame):
        if active is None:
            raise SystemExit(128 + number)
        try:
            os.killpg(active.pid, number)
        except ProcessLookupError:
            pass

    for number in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
        signal.signal(number, stop)

    def artifact(report, name, kind):
        rows = []
        for line in report.read_text().splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if value.get("reason") == "compiler-artifact" and value.get("executable"):
                target = value["target"]
                if target["name"] == name and kind in target["kind"]:
                    rows.append(value)
        assert len(rows) == 1, (name, rows)
        result = Path(rows[0]["executable"])
        save(name + "-artifact.json", dict(cargo=rows[0], actual_sha256=digest(result)))
        return result

    try:
        save(
            "source.json",
            dict(
                head=head,
                sources=sources,
                environment={
                    k: env.get(k)
                    for k in [
                        "CC",
                        "CXX",
                        "RUSTUP_TOOLCHAIN",
                        "CARGO_TARGET_DIR",
                        "TMPDIR",
                        "CARGO_BUILD_JOBS",
                    ]
                },
            ),
        )
        tools = {
            tool: {"path": shutil.which(tool), "sha256": digest(shutil.which(tool))}
            for tool in ["cargo", "rustc", "go", "java", "javac", "node", "python3"]
        }
        tools["native-gcc"] = {"path": env["CC"], "sha256": digest(env["CC"])}
        save("tools.json", tools)
        for name, argv in [
            ("cargo-version", ["cargo", "--version"]),
            ("rust-version", ["rustc", "--version"]),
            ("go-version", ["go", "version"]),
            ("java-version", ["java", "-version"]),
            ("javac-version", ["javac", "-version"]),
            ("node-version", ["node", "--version"]),
        ]:
            run(name, argv)
        common = [
            "--locked",
            "--offline",
            "--message-format=json-render-diagnostics",
            "-j",
            "2",
        ]
        engine = artifact(
            run(
                "engine-build",
                ["cargo", "test", "-p", "cogniviumdb", "--lib", "--no-run", *common],
            ),
            "cogniviumdb",
            "lib",
        )
        mcp_target = artifact(
            run(
                "mcp-build",
                [
                    "cargo",
                    "build",
                    "-p",
                    "cognivium-mcp",
                    "--bin",
                    "cognivium-mcp",
                    *common,
                ],
            ),
            "cognivium-mcp",
            "bin",
        )
        # SDK execution is outside Cargo's target lock. Execute an immutable
        # evidence-owned copy and retain its actual bytes after future builds.
        mcp = evidence / "cognivium-mcp"
        shutil.copy2(mcp_target, mcp)
        assert digest(mcp) == digest(mcp_target)
        save(
            "mcp-execution-binding.json",
            {
                "cargo_target": str(mcp_target),
                "retained_program": str(mcp),
                "sha256": digest(mcp),
            },
        )
        inventory = run("actual-native-inventory", [str(engine), "--list"]).read_text()
        assert ROOT_TEST + ": test" in inventory and CHILD_TEST + ": test" in inventory
        engine_sha = digest(engine)
        with (
            engine.open("rb") as source,
            (evidence / "engine.gz").open("xb") as destination,
        ):
            with gzip.GzipFile(
                fileobj=destination, mode="wb", mtime=0, compresslevel=1
            ) as compressed:
                shutil.copyfileobj(source, compressed)
        with gzip.open(evidence / "engine.gz", "rb") as restored:
            assert hashlib.file_digest(restored, "sha256").hexdigest() == engine_sha
        archive = git("archive", "--format=tar", head, "sdk")
        (evidence / "sdk-inputs.tar").write_bytes(archive)
        with tarfile.open(fileobj=io.BytesIO(archive)) as bundle:
            bundle.extractall(evidence, filter="data")
        compiler = workspace / "sdk/typescript/node_modules/.bin/tsc"
        assert compiler.is_file(), (
            "install locked TypeScript dependencies before this gate"
        )
        assert (
            json.loads(
                (compiler.parent.parent / "typescript/package.json").read_text()
            )["version"]
            == "5.9.3"
        )
        run(
            "go-build",
            [
                "go",
                "build",
                "-buildvcs=false",
                "-o",
                str(evidence / "encrypted-retention-go"),
                "./cmd/encrypted-retention-live",
            ],
            workspace / "sdk/go",
        )
        run("java-build", ["./scripts/compile-java-sdk.sh", str(evidence / "classes")])
        run(
            "typescript-build",
            [
                str(compiler),
                "--project",
                "sdk/typescript/tsconfig.test.json",
                "--outDir",
                str(evidence / "sdk/typescript/dist-tests"),
            ],
        )
        run(
            "python-lint",
            ["ruff", "check", "sdk/python/tests/encrypted_retention_live.py"],
        )
        run(
            "python-types",
            [
                "mypy",
                "--strict",
                "--follow-imports=silent",
                "--no-incremental",
                "sdk/python/tests/encrypted_retention_live.py",
            ],
        )
        jars = workspace / "target/client-sdk/java-deps"
        commands = [
            dict(
                name="python",
                argv=[
                    sys.executable,
                    str(evidence / "sdk/python/tests/encrypted_retention_live.py"),
                ],
                env={
                    "PYTHONPATH": str(evidence / "sdk/python/src"),
                    "PYTHONDONTWRITEBYTECODE": "1",
                },
            ),
            dict(
                name="typescript",
                argv=[
                    shutil.which("node"),
                    str(
                        evidence
                        / "sdk/typescript/dist-tests/tests/encrypted-retention-live.js"
                    ),
                ],
                env={},
            ),
            dict(name="go", argv=[str(evidence / "encrypted-retention-go")], env={}),
            dict(
                name="java",
                argv=[
                    shutil.which("java"),
                    "-cp",
                    str(evidence / "classes") + ":" + str(jars / "*"),
                    "io.cogniviumdb.EncryptedRetentionLiveTest",
                ],
                env={},
            ),
        ]
        programs = {str(engine): engine_sha, str(mcp): digest(mcp)}
        for entry in commands:
            programs[entry["argv"][0]] = digest(entry["argv"][0])
        inputs = dict(programs)
        for tree in [evidence / "sdk", evidence / "classes", jars]:
            inputs.update({str(p): digest(p) for p in tree.rglob("*") if p.is_file()})
        save(
            "manifest.json",
            dict(head=head, commands=commands, inputs=inputs, mcp=str(mcp)),
        )
        live = evidence / "live"
        live.mkdir()
        report = run(
            "actual-live",
            [str(engine), "--ignored", "--exact", ROOT_TEST, "--nocapture"],
            extra_env={
                "COGNIVIUM_ENCRYPTED_RETENTION_LIVE_EVIDENCE": str(live),
                "COGNIVIUM_ENCRYPTED_RETENTION_LIVE_MANIFEST": str(
                    evidence / "manifest.json"
                ),
            },
        )
        assert "1 passed; 0 failed; 0 ignored" in report.read_text()
        assert all(digest(p) == sha for p, sha in inputs.items())
        save(
            "terminal.json",
            dict(
                terminal=True,
                exit=0,
                head=head,
                stages=stages,
                actual_programs=programs,
                actual_native_parents=1,
                full_product_complete=False,
            ),
        )
    except BaseException as error:
        save(
            "terminal.json",
            dict(
                terminal=True,
                exit=1,
                head=head,
                stages=stages,
                error=repr(error),
                full_product_complete=False,
            ),
        )
        raise


if __name__ == "__main__":
    try:
        main()
    except BaseException as error:
        # Source discovery/tool checks can fail before the stage recorder is
        # initialized. Preserve a terminal record for that failure as well.
        if len(sys.argv) == 2:
            evidence = Path(sys.argv[1]).resolve()
            terminal = evidence / "terminal.json"
            if (
                evidence.is_relative_to(Path.cwd().resolve() / "target/verification")
                and evidence.is_dir()
                and not terminal.exists()
            ):
                terminal.write_text(
                    json.dumps(
                        {
                            "terminal": True,
                            "exit": 1,
                            "phase": "initialization",
                            "error": repr(error),
                            "actual_native_parents": 0,
                            "full_product_complete": False,
                        },
                        indent=2,
                    )
                    + "\n"
                )
        raise
