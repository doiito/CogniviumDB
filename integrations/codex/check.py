"""Exercise the installed Codex MCP client without a model request."""
import json
import os
import subprocess
import sys


def rpc(client, seq, method, **params):
    msg = {"method": method, "params": params}
    if seq is not None:
        msg["id"] = seq
    print(json.dumps(msg), file=client.stdin, flush=True)
    if seq is not None:
        for line in client.stdout:
            reply = json.loads(line)
            if reply.get("id") == seq:
                if "error" in reply:
                    raise RuntimeError(reply["error"]["message"])
                return reply["result"]
        raise RuntimeError("Codex disconnected")


def check(client):
    rpc(client, 1, "initialize", clientInfo={"name": "cognivium_demo", "version": "1.0"},
        capabilities={"experimentalApi": True})
    rpc(client, None, "initialized")
    thread = rpc(client, 2, "thread/start", ephemeral=True)["thread"]["id"]
    servers = rpc(client, 3, "mcpServerStatus/list", threadId=thread)["data"]
    if not any(s["name"] == "cognivium" and "search_memory" in s["tools"] for s in servers):
        raise RuntimeError("Codex did not discover the demo tool")
    for seq, (query, expected) in enumerate([("aurora", ["demo-aurora"]),
                                            ("comet", ["demo-comet"]), ("nebula", [])], 4):
        result = rpc(client, seq, "mcpServer/tool/call", threadId=thread, server="cognivium",
                     tool="search_memory", arguments={"query": query})
        if result.get("isError"):
            raise RuntimeError(result["content"][0]["text"])
        response = json.loads(result["content"][0]["text"])
        actual = [r["id"] for r in response["records"]]
        if actual != expected:
            raise RuntimeError(f"Unexpected matches for {query}")
        print("Codex", query, actual)


if __name__ == "__main__":
    if "DEMO" not in os.environ or "COGNIVIUM_DEMO_TOKEN" not in os.environ:
        sys.exit("Source the running demo's env.sh first")
    with subprocess.Popen(["codex", "app-server"], env=dict(os.environ, CODEX_HOME=os.path.join(
            os.environ["DEMO"], "codex")), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            text=True, cwd=os.environ["DEMO"]) as process:
        try:
            check(process)
        finally:
            process.terminate()
