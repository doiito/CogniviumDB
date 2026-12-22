"""Select a Linux release from trusted GitHub state. Empty output skips a preview."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

REPO = "doiito/CogniviumDB"
REQUIRED = {
    "audit", "quality-arm64", "quality-x86-64", "production-arm64", "production-x86-64",
    "portable-arm64-to-x86-64", "portable-x86-64-to-arm64",
}


class Refused(ValueError):
    pass


def api(route, pages=False):
    args = ["gh", "api", "repos/" + REPO + "/" + route]
    if pages:
        args.extend(["--paginate", "--slurp"])
    body = json.loads(subprocess.check_output(args, timeout=90))
    return [item for page in body for item in page] if pages else body


def require_ci(sha, trigger):
    # Query the workflow by filename as well as checking the event. A workflow
    # with the same display name or a successful pull request is insufficient.
    latest = api("actions/workflows/ci.yml/runs?branch=main&event=push&head_sha=" + sha +
                 "&per_page=1")["workflow_runs"]
    if len(latest) != 1:
        raise Refused("Missing main push CI")
    run = latest[0]
    for item in ([run] if trigger is None else [run, trigger]):
        if (item["id"] != run["id"] or item["run_attempt"] != run["run_attempt"]
                or item["event"] != "push" or item["head_branch"] != "main"
                or item["path"] != ".github/workflows/ci.yml" or item["head_sha"] != sha
                or item["head_repository"]["full_name"] != REPO
                or item["status"] != "completed" or item["conclusion"] != "success"):
            raise Refused("Expected the latest successful main push from this repository")
    result = api(f"actions/runs/{run['id']}/jobs?filter=latest&per_page=100")
    jobs = result["jobs"]
    if (result["total_count"] != len(REQUIRED) or len(jobs) != len(REQUIRED)
            or {j["name"] for j in jobs} != REQUIRED
            or any(j["run_id"] != run["id"] or j["head_sha"] != sha
                   or j["status"] != "completed" or j["conclusion"] != "success" for j in jobs)):
        raise Refused("Incomplete or unsuccessful native CI")


def select(event, payload, ref, sha, base):
    auto = event == "workflow_run"
    publish = True
    if event == "push" and ref.startswith("refs/tags/") and payload.get("deleted") is False:
        version = ref.removeprefix("refs/tags/")
    elif event == "workflow_dispatch" and ref == "refs/heads/main":
        mode = payload["inputs"]["mode"]
        if mode not in ("verify", "publish", "check-public"):
            raise Refused("Unknown release mode")
        publish = mode == "publish"
        version = payload["inputs"]["version"]
        if publish and version == base:
            raise Refused("Push the matching version tag for a stable release")
    elif (auto and ref == "refs/heads/main" and payload.get("action") == "completed"
          and isinstance(payload.get("workflow_run"), dict)):
        version = None
    else:
        raise Refused("Invalid release trigger")

    preview = re.compile(re.escape(base) + r"-preview\.([1-9][0-9]*)")
    if not auto and version != base and not preview.fullmatch(version):
        raise Refused("Version does not match the workspace")
    if api("branches/main")["commit"]["sha"] != sha:
        if auto:
            return ""
        raise Refused("Only release the current main revision")
    if not publish:
        return version

    require_ci(sha, payload["workflow_run"] if auto else None)
    tags = {t["name"]: t["commit"]["sha"] for t in api("tags?per_page=100", pages=True)}
    released = {r["tag_name"] for r in api("releases?per_page=100", pages=True)}
    numbers = {tag: int(m[1]) for tag in tags.keys() | released if (m := preview.fullmatch(tag))}
    last = max(numbers.values(), default=0)
    if auto:
        # An explicit tag for this revision already owns its release.
        if any(tags.get(tag) == sha for tag in [base, *numbers]):
            return ""
        return f"{base}-preview.{last + 1}"
    if event == "push" and tags.get(version) != sha:
        raise Refused("The pushed tag is no longer on this commit")
    if version in released or tags.get(version, sha) != sha:
        raise Refused("Version already published or bound to a different commit")
    if version != base and int(preview.fullmatch(version)[1]) < last:
        raise Refused("Refusing to move the preview channel backwards")
    return version


def main():
    sha = os.environ["GITHUB_SHA"]
    if (os.environ["GITHUB_REPOSITORY"] != REPO or not re.fullmatch("[0-9a-f]{40}", sha)
            or subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() != sha):
        raise Refused("Wrong repository or checkout")
    base = "v" + tomllib.loads(Path("Cargo.toml").read_text())["package"]["version"]
    if not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", base):
        raise Refused("Invalid workspace version")
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_bytes())
    version = select(os.environ["GITHUB_EVENT_NAME"], event, os.environ["GITHUB_REF"], sha, base)
    if sys.argv[1:] == ["prepare"]:
        print(version)
    elif sys.argv[1:] != ["publish"] or not version or version != os.environ["VERSION"]:
        raise Refused("Release eligibility or selected version changed during build")


if __name__ == "__main__":
    try:
        main()
    except Refused as error:
        sys.exit(str(error))
