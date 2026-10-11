import copy
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import retention_external_sync as diagnosis
from retention_deadline_trace import Sync, parse_sync
from test_retention_pair_acceptance import fixture


def evidence():
    frames = fixture()
    calls = []
    for frame in frames:
        if frame.get("kind") != "arm":
            continue
        frame["report"]["configuration"]["sort_policy"]["fan_in"] = 16
        root = f'/owned/{frame["case"]}/pair-00-{frame["arm"]}'
        names = [f"{table}.{suffix}" for table in ["schedule", "chunk", "evidence", "claim"] for suffix in ["data", "tree"]]
        frame["report"]["manifest"]["body"]["files"] = dict.fromkeys(names, {})
        def add(path):
            # TGID is not the libtest worker TID. Keep this distinct intentionally.
            calls.append(Sync(frame["pid"] + 10000, (len(calls) + 1) * 1000, 100, "fsync", path, 0))
        for name in names:
            add(root + "/staging/build-1/" + name)
        if frame["case"] == "linked-external":
            for ordinal in range(4):
                workspace = root + f"/sort/.cognivium-sort-00000000-0000-0000-0000-{ordinal:012}"
                add(workspace + "/owner.cgm.tmp")
                for run in range(1, 18):
                    add(workspace + f"/run-{run:020}.cgs")
        add(root + "/result.json")
    return frames, calls


class ExternalSyncTests(unittest.TestCase):
    def test_exact_six_arms_four_workspaces_and_sixty_eight_runs(self):
        frames, calls = evidence()
        value = diagnosis.diagnose(frames, calls, "/owned")
        self.assertEqual([arm["canonical_sort_run_syncs"] for arm in value["arms"]], [0, 0, 0, 0, 68, 68])
        self.assertFalse(value["performance_certification"])
        self.assertFalse(value["default_eligible"])
        self.assertTrue(all(arm["private_directory_scope_includes_setup_open_verify_report"] for arm in value["arms"]))

    def test_missing_run_owner_final_and_wrong_run_shape_fail(self):
        frames, calls = evidence()
        for needle in ["run-00000000000000000001.cgs", "owner.cgm.tmp", "schedule.data"]:
            changed = [call for call in calls if not call.path.endswith(needle)]
            with self.subTest(needle=needle), self.assertRaises(ValueError):
                diagnosis.diagnose(frames, changed, "/owned")
        changed = [Sync(call.tid, call.start_ns, call.duration_ns, call.operation,
                        call.path.replace("run-00000000000000000001.cgs", "run-1.cgs"), call.result) for call in calls]
        with self.assertRaises(ValueError):
            diagnosis.diagnose(frames, changed, "/owned")

    def test_errors_duplicates_and_same_tid_overlap_fail(self):
        frames, calls = evidence()
        bad = Sync(calls[0].tid, calls[0].start_ns, 100, "fsync", calls[0].path, -1)
        for changed in [[bad, *calls[1:]], [calls[0], *calls],
                        [Sync(calls[0].tid, calls[0].start_ns + 1, 100, "fsync", "/outside", 0), *calls]]:
            with self.assertRaises(ValueError):
                diagnosis.diagnose(frames, changed, "/owned")

    def test_other_paths_are_counted_not_attributed_and_prefix_is_exact(self):
        frames, calls = evidence()
        outside = Sync(99, 1, 100, "fsync", "/owned-other/empty/pair-00-immediate/file", 0)
        value = diagnosis.diagnose(frames, [*calls, outside], "/owned")
        self.assertEqual(value["outside_private_directories"]["calls"], 1)
        self.assertEqual(value["all_trace_sync"]["calls"], len(calls) + 1)

    def test_series_mode_fan_in_and_unknown_identity_fail(self):
        frames, calls = evidence()
        for change in [lambda f: f[0].update(mode="formal"), lambda f: f.pop(),
                       lambda f: f[0].update(source_dirty="true"),
                       lambda f: f[1]["report"]["configuration"]["sort_policy"].update(fan_in=8)]:
            changed = copy.deepcopy(frames)
            change(changed)
            with self.assertRaises(ValueError):
                diagnosis.diagnose(changed, calls, "/owned")

    def test_paths_do_not_normalize_away_ambiguity(self):
        for value in ["/", "/owned/", "/owned/../other", "relative", "/owned//x", "//owned", "/owned\nother"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                diagnosis.private_root(value)

    def test_baseline_scan_is_bounded_and_rejects_runs_and_links(self):
        with tempfile.TemporaryDirectory() as directory:
            for case in diagnosis.paired.CASES:
                (Path(directory) / case / "baseline").mkdir(parents=True)
            self.assertEqual(diagnosis.baseline_is_clean(directory), 0)
            path = Path(directory) / "empty/baseline/run-1.cgs"
            path.touch()
            with self.assertRaises(ValueError):
                diagnosis.baseline_is_clean(directory)
            path.unlink()
            path.symlink_to("/does-not-exist")
            with self.assertRaises(ValueError):
                diagnosis.baseline_is_clean(directory)

    def test_unfinished_trace_is_not_silently_dropped(self):
        with self.assertRaises(ValueError):
            parse_sync("12 1.000000 fsync(3</owned/file> <unfinished ...>\n")

    def test_baseline_depth_limit_refuses_before_unbounded_recursion(self):
        with tempfile.TemporaryDirectory() as directory:
            for case in diagnosis.paired.CASES:
                (Path(directory) / case / "baseline").mkdir(parents=True)
            nested = Path(directory) / "empty/baseline"
            for _ in range(17):
                nested = nested / "nested"
                nested.mkdir()
            with self.assertRaises(ValueError):
                diagnosis.baseline_is_clean(directory)


if __name__ == "__main__":
    unittest.main()
