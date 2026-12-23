"""Start a disposable database and generate isolated client profiles."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import time

from memory_tool import AGENT, HOST, PORT, request, search

HERE = Path(__file__).resolve().parent
NOTES = {
    "aurora": "aurora deploy --dry-run",
    "comet": "comet test --offline",
}


def configure(root, reader):
    for name in ("codex/config.toml", "opencode/opencode.json", "deepseek-harness/cordis.patch.yml"):
        dest = root / name
        dest.parent.mkdir()
        template = (HERE / (name + ".in")).read_text(encoding="utf-8")
        dest.write_text(template.replace("@PYTHON@", json.dumps(sys.executable, ensure_ascii=False))
                        .replace("@BRIDGE@", json.dumps(str(HERE / "memory_tool.py"), ensure_ascii=False)),
                        encoding="utf-8")
    (root / "env.sh").write_text(f"export DEMO={shlex.quote(str(root))}\n"
                                 f"export COGNIVIUM_DEMO_TOKEN={reader}\n")


def verify(server, writer, reader):
    for _ in range(150):
        if server.poll() is not None:
            raise SystemExit("cogniviumd exited. Check the log and port availability.")
        try:
            if request("/health/ready")[0] == 200:
                break
        except OSError:
            pass
        time.sleep(0.1)
    else:
        raise SystemExit("Database readiness timed out")
    for name, command in NOTES.items():
        text = f"{name} 开发命令 {command}"
        note = {"id": "demo-" + name, "kind": "episodic", "agent_id": AGENT,
                "content": {"command": command}, "text": text,
                "source_digest": "sha256:" + hashlib.sha256(text.encode()).hexdigest()}
        for _ in range(2):
            code, data = request("/v1/memories", writer, note, note["id"])
            if code not in (200, 201) or data["id"] != note["id"] or data["version"] != 1:
                raise SystemExit(f"Seed or idempotent replay failed (HTTP {code})")
        code, data = search(reader, name)
        if code != 200 or len(data["records"]) != 1 or data["records"][0]["content"]["command"] != command:
            raise SystemExit(f"Search failed for {name} (HTTP {code})")
    if search(reader, "nebula")[1]["records"]:
        raise SystemExit("Unexpected match")
    if search(secrets.token_hex(32), "aurora")[0] != 401:
        raise SystemExit("Invalid token was not rejected")
    if request("/v1/memories", reader, note, "forbidden-write")[0] != 403:
        raise SystemExit("Read-only access check failed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="verify the API and exit")
    args = parser.parse_args()
    binary = shutil.which("cogniviumd")
    if not binary:
        parser.error("Add the directory containing cogniviumd to PATH")
    os.umask(0o077)
    writer, reader = secrets.token_hex(32), secrets.token_hex(32)
    keys = (f"{writer}=demo|subject=seed|allow=memory.write,"
            f"{reader}=demo|subject=search|allow=memory.read")
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    with tempfile.TemporaryDirectory(prefix="cognivium-demo-") as tmp:
        root = Path(tmp).resolve()
        configure(root, reader)
        env = {k: os.environ[k] for k in ("PATH", "HOME", "TMPDIR") if k in os.environ}
        env.update(COGNIVIUM_API_KEYS=keys, COGNIVIUM_INDEX_MAINTENANCE_INTERVAL_MS="0")
        server = subprocess.Popen([binary, "serve", "--listen", f"{HOST}:{PORT}",
                                   "--data-dir", str(root / "db")], env=env)
        try:
            verify(server, writer, reader)
            print("PASS: aurora, comet, empty result, idempotency, 401 and 403", flush=True)
            if not args.check:
                print("Run in another terminal (Ctrl+C here to stop and clean up):", flush=True)
                print(". " + shlex.quote(str(root / "env.sh")), flush=True)
                raise SystemExit(server.wait())
        except KeyboardInterrupt:
            pass
        finally:
            if server.poll() is None:
                server.terminate()
                server.wait(timeout=15)


if __name__ == "__main__":
    main()
