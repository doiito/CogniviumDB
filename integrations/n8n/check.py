"""Import and execute the workflow in a disposable, dedicated n8n container."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--container", required=True, help="dedicated disposable n8n container")
    args = parser.parse_args()
    token = os.environ.get("COGNIVIUM_DEMO_TOKEN")
    if not token:
        parser.error("Source the running demo's env.sh first")
    identity = secrets.token_hex(8)
    credential_id, workflow_id = "cred" + identity, "flow" + identity
    remote = "/tmp/cognivium-" + identity + ".json"

    def docker(*command, **kwargs):
        return subprocess.run(["docker", "exec", "-i", args.container, *command],
                              capture_output=True, text=True, timeout=90, **kwargs)

    def send(document, kind):
        try:
            docker("sh", "-c", 'umask 077; cat > "$1"', "sh", remote,
                   input=json.dumps(document), check=True)
            result = docker("n8n", "import:" + kind, "--input=" + remote)
            if result.returncode:
                raise RuntimeError("n8n import failed: " + kind)
        finally:
            docker("rm", "-f", remote, check=True)

    for query, expected in (("aurora", ["demo-aurora"]), ("comet", ["demo-comet"]),
                            ("nebula", []), ("invalid-token", None)):
        read_token = token if expected is not None else secrets.token_hex(32)
        send([{"name": "Cognivium read", "id": credential_id, "type": "httpHeaderAuth",
               "data": {"name": "Authorization", "value": "Bearer " + read_token}}], "credentials")
        workflow = json.loads(Path(__file__).with_name("search.json").read_text())
        workflow["id"] = workflow_id
        workflow["nodes"][1]["parameters"]["assignments"]["assignments"][0]["value"] = (
            query if expected is not None else "aurora")
        workflow["nodes"][2]["credentials"] = {
            "httpHeaderAuth": {"id": credential_id, "name": "Cognivium read"}}
        send([workflow], "workflow")
        result = docker("n8n", "execute", "--id=" + workflow_id, "--rawOutput")
        if expected is None:
            if not result.returncode or "401" not in result.stdout + result.stderr:
                raise RuntimeError("n8n did not reject the invalid database token")
        else:
            if result.returncode:
                raise RuntimeError("n8n workflow execution failed")
            data = json.loads(result.stdout[result.stdout.index("{"):])
            output = data["data"]["resultData"]["runData"]["Search memory"][0]
            records = output["data"]["main"][0][0]["json"]["records"]
            if [r["id"] for r in records] != expected:
                raise RuntimeError(f"Unexpected matches for {query}")
        print("n8n PASS", query, flush=True)
    print("Remove the dedicated container to delete its imported workflow and credentials.")


if __name__ == "__main__":
    main()
