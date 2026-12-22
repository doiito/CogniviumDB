"""Call the real OpenCode MCP client without an external model request."""
import base64
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import time


class Starting(OSError):
    pass


def main():
    if not os.environ.get("DEMO") or not os.environ.get("COGNIVIUM_DEMO_TOKEN"):
        sys.exit("Source the running demo's env.sh first")
    demo = Path(os.environ["DEMO"])
    password = secrets.token_urlsafe(32)
    auth = "Basic " + base64.b64encode(("opencode:" + password).encode()).decode()

    def api(method, path, data=None):
        conn = HTTPConnection("127.0.0.1", 18433, timeout=20)
        try:
            conn.request(method, path, None if data is None else json.dumps(data),
                         {"Content-Type": "application/json", "Authorization": auth})
            response = conn.getresponse()
            body = response.read(2 * 1024 * 1024)
            if path == "/api/info" and response.status == 503:
                raise Starting("OpenCode is starting")
            if response.status >= 300:
                raise RuntimeError(f"OpenCode request failed (HTTP {response.status})")
            return json.loads(body) if body else None
        finally:
            conn.close()

    with tempfile.TemporaryDirectory(prefix="opencode-check-", dir=demo) as tmp:
        root = Path(tmp)
        config = json.loads((demo / "opencode/opencode.json").read_text())
        config["experimental"] = {"mcp_apps": True}
        config_path = root / "opencode.json"
        config_path.write_text(json.dumps(config))
        config_path.chmod(0o600)
        env = dict(os.environ, HOME=tmp, OPENCODE_CONFIG=str(config_path),
                   OPENCODE_SERVER_PASSWORD=password, OPENCODE_DISABLE_AUTOUPDATE="true",
                   OPENCODE_DISABLE_MODELS_FETCH="true")
        for key in ("CONFIG", "DATA", "CACHE", "STATE"):
            env[f"XDG_{key}_HOME"] = str(root / key.lower())
        with (root / "server.log").open("w") as log:
            process = subprocess.Popen(["opencode", "serve", "--hostname", "127.0.0.1",
                                        "--port", "18433"], cwd=tmp, env=env,
                                       stdout=log, stderr=log)
            try:
                for _ in range(150):
                    if process.poll() is not None:
                        raise RuntimeError("OpenCode exited before readiness")
                    try:
                        api("GET", "/api/info")
                        break
                    except OSError:
                        time.sleep(0.1)
                else:
                    raise RuntimeError("OpenCode readiness timed out")
                session = api("POST", "/api/session", {"title": "CogniviumDB integration check"})
                for _ in range(80):
                    servers = api("GET", "/api/mcp")["data"]
                    if any(s.get("name") == "cognivium" and s.get("status", {}).get("status")
                           == "connected" for s in servers):
                        break
                    time.sleep(0.25)
                else:
                    raise RuntimeError("OpenCode did not connect using the demo MCP configuration")
                for query, expected in (("aurora", ["demo-aurora"]),
                                        ("comet", ["demo-comet"]), ("nebula", [])):
                    result = api("POST", "/api/experimental/mcp/cognivium/app/call", {
                        "sessionID": session["data"]["id"], "name": "search_memory",
                        "arguments": {"query": query}})["data"]
                    if result.get("isError"):
                        raise RuntimeError("OpenCode tool invocation failed")
                    records = json.loads(result["content"][0]["text"])["records"]
                    if [r["id"] for r in records] != expected:
                        raise RuntimeError(f"Unexpected matches for {query}")
                    print("OpenCode PASS", query, flush=True)
            finally:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


if __name__ == "__main__":
    main()
