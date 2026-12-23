"""Boot the installed DeepSeek Harness and check its real MCP tool pipeline."""
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent


def main():
    if not os.environ.get("DEMO") or not os.environ.get("COGNIVIUM_DEMO_TOKEN"):
        sys.exit("Source the running demo's env.sh first")
    binary = shutil.which("dsh")
    if not binary:
        sys.exit("Install @deepseek-ai/dsh and add dsh to PATH")
    demo = Path(os.environ["DEMO"]).resolve()
    config = demo / "deepseek-harness/cordis.patch.yml"
    if not config.is_file():
        sys.exit("Restart the demo using the current integrations/demo.py")
    for invalid in (False, True):
        with tempfile.TemporaryDirectory(prefix="harness-check-", dir=demo) as tmp:
            root = Path(tmp)
            output = root / "result.json"
            patch = root / "check.yml"
            # JSON string literals are also valid YAML scalars; no shell interpolation.
            patch.write_text("- insert:\n    - id: cognivium-check\n      name: "
                             + json.dumps((HERE / "verify.mjs").as_uri())
                             + "\n      config:\n        output: " + json.dumps(str(output))
                             + "\n        invalidCredential: " + str(invalid).lower() + "\n")
            env = {k: os.environ[k] for k in ("PATH", "HOME", "TMPDIR") if k in os.environ}
            env.update(DSH_HOME=str(root / "home"), COGNIVIUM_DEMO_TOKEN=(
                secrets.token_hex(32) if invalid else os.environ["COGNIVIUM_DEMO_TOKEN"]))
            for key in ("CONFIG", "DATA", "CACHE", "STATE"):
                env[f"XDG_{key}_HOME"] = str(root / key.lower())
            with (root / "runtime.log").open("w") as log:
                process = subprocess.Popen([binary, "--profile", "sdk-minimal", "--patch",
                                            str(config), "--patch", str(patch)], cwd=tmp, env=env,
                                           stdin=subprocess.PIPE, stdout=log, stderr=log)
                try:
                    deadline = time.monotonic() + 60
                    while not output.is_file():
                        if process.poll() is not None:
                            raise RuntimeError("Harness exited before the tool check completed")
                        if time.monotonic() >= deadline:
                            raise TimeoutError("Harness tool check timed out")
                        time.sleep(0.05)
                    # The SDK profile owns stdin; EOF is its documented shutdown signal.
                    process.stdin.close()
                    code = process.wait(timeout=max(0.1, deadline - time.monotonic()))
                    if code or not output.is_file():
                        raise RuntimeError("Harness did not complete its real tool check")
                    report = json.loads(output.read_bytes())
                    if report.get("error"):
                        raise RuntimeError(report["error"])
                except BaseException:
                    failure_log = demo / "harness-last-failure.log"
                    shutil.copyfile(root / "runtime.log", failure_log)
                    failure_log.chmod(0o600)
                    print(f"Harness diagnostics: {failure_log}", file=sys.stderr)
                    raise
                finally:
                    if process.poll() is None:
                        process.terminate()
                        try:
                            process.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait()
                    process.stdin.close()
            results = report.get("results", [])
            if invalid:
                if (len(results) != 1 or not results[0].get("isError")
                        or "401" not in json.dumps(results[0].get("error"))):
                    raise RuntimeError("Harness did not reject the invalid database credential")
                print("DeepSeek Harness PASS invalid-token", flush=True)
            else:
                expected = [("aurora", ["demo-aurora"]), ("comet", ["demo-comet"]), ("nebula", [])]
                if len(results) != 4:
                    raise RuntimeError("Unexpected Harness result count")
                for result, (query, ids) in zip(results, expected):
                    if result.get("isError") or result.get("query") != query or result.get("ids") != ids:
                        raise RuntimeError("Unexpected Harness memory search result")
                    print("DeepSeek Harness PASS", query, flush=True)
                if not results[-1].get("isError"):
                    raise RuntimeError("Harness did not reject the invalid query")
                print("DeepSeek Harness PASS invalid-query", flush=True)


if __name__ == "__main__":
    main()
