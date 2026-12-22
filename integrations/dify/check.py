"""Import, publish, and run the DSL on a disposable local Dify installation."""
import argparse
import base64
from http.client import HTTPConnection
from http.cookies import SimpleCookie
import json
import os
from pathlib import Path
import secrets
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", action="store_true", help="initialize a fresh demo installation")
    args = parser.parse_args()
    password, token = os.environ.get("DIFY_DEMO_PASSWORD"), os.environ.get("COGNIVIUM_DEMO_TOKEN")
    if not password or not token:
        parser.error("Set DIFY_DEMO_PASSWORD and source the running demo's env.sh")
    email = os.environ.get("DIFY_DEMO_EMAIL", "demo@example.com")
    cookies = {}

    def api(method, path, data=None, app_key=None):
        headers = {"Content-Type": "application/json"}
        if app_key:
            headers["Authorization"] = "Bearer " + app_key
        elif cookies:
            headers["Cookie"] = "; ".join(f"{k}={v}" for k, v in cookies.items())
            headers["X-CSRF-Token"] = cookies["csrf_token"]
        conn = HTTPConnection("127.0.0.1", 5001, timeout=60)
        try:
            conn.request(method, path, None if data is None else json.dumps(data), headers)
            response = conn.getresponse()
            for key, value in response.getheaders():
                if key.lower() == "set-cookie":
                    jar = SimpleCookie()
                    jar.load(value)
                    cookies.update({k: v.value for k, v in jar.items()})
            body = response.read(2 * 1024 * 1024)
            if response.status >= 300:
                raise RuntimeError(f"Dify request failed (HTTP {response.status})")
            return json.loads(body) if body else None
        finally:
            conn.close()

    for _ in range(120):
        try:
            setup = api("GET", "/console/api/setup")
            break
        except OSError:
            time.sleep(0.5)
    else:
        raise RuntimeError("Dify readiness timed out")
    if args.bootstrap and setup["step"] == "not_started":
        api("POST", "/console/api/setup", {"email": email, "password": password,
                                            "name": "Demo", "language": "en-US"})
    api("POST", "/console/api/login", {
        "email": email, "password": base64.b64encode(password.encode()).decode()})
    apps = []
    try:
        for invalid in (False, True):
            read_token = secrets.token_hex(32) if invalid else token
            dsl = Path(__file__).with_name("search.yml").read_text().replace("__READ_TOKEN__", read_token)
            imported = api("POST", "/console/api/apps/imports", {
                "mode": "yaml-content", "yaml_content": dsl, "name": "CogniviumDB demo check"})
            app = imported.get("app_id")
            if app:
                apps.append(app)
            if imported["status"] != "completed" or imported.get("warnings"):
                raise RuntimeError("Dify DSL import was not completed cleanly")
            api("POST", f"/console/api/apps/{app}/workflows/publish", {})
            app_key = api("POST", f"/console/api/apps/{app}/api-keys", {})["token"]
            cases = [("aurora", None)] if invalid else [
                ("aurora", ["demo-aurora"]), ("comet", ["demo-comet"]),
                ("nebula", []), ('comma "quoted"', [])]
            for query, expected in cases:
                result = api("POST", "/v1/workflows/run", {
                    "inputs": {"query": query}, "response_mode": "blocking", "user": "demo-user"}, app_key)
                data = result["data"]
                if invalid:
                    outputs = data.get("outputs") or {}
                    if not ((data["status"] == "failed" and "401" in (data.get("error") or ""))
                            or outputs.get("status_code") == 401):
                        raise RuntimeError("Dify did not reject the invalid database token")
                else:
                    outputs = data.get("outputs") or {}
                    if data["status"] != "succeeded" or outputs.get("status_code") != 200:
                        raise RuntimeError("Dify workflow execution failed")
                    records = json.loads(outputs["body"])["records"]
                    if [r["id"] for r in records] != expected:
                        raise RuntimeError(f"Unexpected matches for {query}")
                print("Dify PASS", "invalid-token" if invalid else query, flush=True)
    finally:
        for app in apps:
            api("DELETE", f"/console/api/apps/{app}")


if __name__ == "__main__":
    main()
