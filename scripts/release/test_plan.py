"""Network-free tests for the GitHub release gate."""
import unittest
from unittest.mock import patch

import plan


SHA = "a" * 40
OLD = "b" * 40
BASE = "v0.1.0"
PREFIX = BASE + "-preview."


class ReleaseTest(unittest.TestCase):
    def setUp(self):
        self.run_info = dict(id=12, run_attempt=1, head_sha=SHA, head_branch="main",
                             path=".github/workflows/ci.yml", event="push",
                             head_repository={"full_name": plan.REPO},
                             status="completed", conclusion="success")
        self.event = {"action": "completed", "workflow_run": self.run_info.copy()}
        self.jobs = [dict(run_id=12, head_sha=SHA, name=name, status="completed",
                          conclusion="success") for name in plan.REQUIRED]
        self.main = SHA
        self.tags = {}
        self.releases = []
        api = patch.object(plan, "api", self.api)
        api.start()
        self.addCleanup(api.stop)

    def api(self, route, pages=False):
        if route == "branches/main":
            return {"commit": {"sha": self.main}}
        if route == "actions/workflows/ci.yml/runs?branch=main&event=push&head_sha=" + SHA + "&per_page=1":
            return {"workflow_runs": [self.run_info]}
        if route == "actions/runs/12/jobs?filter=latest&per_page=100":
            return {"total_count": len(self.jobs), "jobs": self.jobs}
        if pages and route == "tags?per_page=100":
            return [{"name": k, "commit": {"sha": v}} for k, v in self.tags.items()]
        if pages and route == "releases?per_page=100":
            return [{"tag_name": name} for name in self.releases]
        self.fail("unexpected request " + route)

    def auto(self):
        return plan.select("workflow_run", self.event, "refs/heads/main", SHA, BASE)

    def test_numbering_uses_both_tags_and_releases(self):
        self.assertEqual(len(plan.REQUIRED), 7)
        self.assertEqual(self.auto(), PREFIX + "1")
        self.tags = {PREFIX + "9": OLD, PREFIX + "10": OLD, BASE + "-other.30": OLD,
                     PREFIX + "023": OLD, "v0.2.0-preview.70": OLD}
        self.assertEqual(self.auto(), PREFIX + "11")
        self.releases = [PREFIX + "12"]
        self.assertEqual(self.auto(), PREFIX + "13")

    def test_duplicate_and_superseded(self):
        self.tags[PREFIX + "2"] = SHA
        self.releases = [PREFIX + "2"]
        self.assertEqual(self.auto(), "")
        self.tags.clear()
        self.main = OLD
        self.assertEqual(self.auto(), "")

    def test_wrong_trigger_or_run(self):
        for key, value in (("id", 13), ("run_attempt", 2), ("event", "pull_request"),
                           ("head_branch", "other"), ("head_sha", OLD),
                           ("status", "queued"), ("conclusion", "failure"),
                           ("path", ".github/workflows/other.yml"),
                           ("head_repository", {"full_name": "other/project"})):
            with self.subTest(key=key), patch.dict(self.event["workflow_run"], {key: value}):
                with self.assertRaises(plan.Refused):
                    self.auto()
        with self.assertRaises(plan.Refused):
            plan.select("pull_request", {}, "refs/heads/main", SHA, BASE)
        with patch.dict(self.event, workflow_run=None), self.assertRaises(plan.Refused):
            self.auto()

    def test_all_jobs_required(self):
        for reason in ("skipped", "cancelled", "failure", "timed_out", None):
            for job in self.jobs:
                with patch.dict(job, conclusion=reason), self.assertRaises(plan.Refused):
                    self.auto()
        for bad in (dict(head_sha=OLD), dict(run_id=13), dict(name="unknown"),
                    dict(status="queued"), dict(name=self.jobs[-1]["name"])):
            with patch.dict(self.jobs[0], bad), self.assertRaises(plan.Refused):
                self.auto()
        self.jobs.pop()
        with self.assertRaises(plan.Refused):
            self.auto()

    def test_manual_and_tag_paths(self):
        def manual(mode, version):
            return plan.select("workflow_dispatch", {"inputs": {"mode": mode, "version": version}},
                               "refs/heads/main", SHA, BASE)
        def tag(version):
            return plan.select("push", {"deleted": False}, "refs/tags/" + version, SHA, BASE)
        with self.assertRaises(plan.Refused):
            tag(BASE)
        self.tags = {BASE: SHA, PREFIX + "2": SHA}
        self.assertEqual(tag(BASE), BASE)
        self.assertEqual(manual("publish", PREFIX + "3"), PREFIX + "3")
        self.assertEqual(tag(PREFIX + "2"), PREFIX + "2")
        with self.assertRaises(plan.Refused):
            manual("publish", BASE)
        with self.assertRaises(plan.Refused):
            tag("v9.9.9")
        with self.assertRaises(plan.Refused):
            plan.select("push", {"deleted": True}, "refs/tags/" + BASE, SHA, BASE)
        self.run_info["conclusion"] = "failure"
        with self.assertRaises(plan.Refused):
            tag(BASE)
        with self.assertRaises(plan.Refused):
            manual("publish", PREFIX + "4")
        with self.assertRaises(plan.Refused):
            self.auto()
        self.assertEqual(manual("verify", BASE), BASE)
        self.assertEqual(manual("check-public", PREFIX + "1"), PREFIX + "1")

    def test_conflicts_and_downgrade(self):
        self.tags = {PREFIX + "5": OLD, PREFIX + "1": SHA}
        for n in ("1", "5", "01", "0", "6\n"):
            with self.assertRaises(plan.Refused):
                plan.select("push", {"deleted": False}, "refs/tags/" + PREFIX + n, SHA, BASE)
        self.tags[PREFIX + "5"] = SHA
        self.assertEqual(plan.select("push", {"deleted": False}, "refs/tags/" + PREFIX + "5",
                                    SHA, BASE), PREFIX + "5")


if __name__ == "__main__":
    unittest.main()
