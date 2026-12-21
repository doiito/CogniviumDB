import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import retention_pair_acceptance as acceptance


def fixture(mode="smoke"):
    count = 30 if mode == "formal" else 1
    request = {name: 1_000_000 for name in acceptance.REQUEST}
    request["deadline_ms"] = 30_000
    environment = {key: "observed" for key in ["timestamp", "kernel", "cpu", "compiler", "devices", "cache_state", "hardware_counters"]}
    environment.update(architecture="x86_64", mount="fixture-device ext4 /srv/cognivium-fixture", host_exclusive=False)
    frames = [{"kind": "provenance", "schema": 1, "mode": mode, "pairs": count,
               "cases": acceptance.CASES, "candidate_participants": 4, "parent_pid": 100,
               "environment": environment, "topology": {"mount_major_minor": "1:2", "devices": [{"name": "fixture-device"}]},
               "default_eligible": False, "opt_level": "3", "debug_assertions": False,
               "source_revision": "a" * 40, "source_dirty": "false", "request": request, "actor_timeout_seconds": 120}]
    for case in acceptance.CASES:
        samples = {"immediate": [], "batched4": []}
        for pair in range(count):
            for arm in (["immediate", "batched4"] if pair % 2 == 0 else ["batched4", "immediate"]):
                elapsed = 100 if arm == "immediate" else 50
                samples[arm].append(elapsed)
                pid = len(frames) + 1000
                io = {key: 0 for key in acceptance.IO}
                io.update(completed_read_bytes=3, completed_write_bytes=4, completed_data_bytes=7, admitted_data_bytes=8, metadata_operations=8)
                manifest = {"body": {"files": {str(i): {} for i in range(8)}, "total_bytes": 4}, "manifest_digest": "digest"}
                report = {"schema": 1, "case": case, "arm": arm, "pid": pid, "success": True,
                          "elapsed_ns": elapsed, "input_head": 2, "request": request,
                          "memory_before": {"rss_bytes": 1024, "high_water_bytes": 2048},
                          "memory_after": {"rss_bytes": 1024, "high_water_bytes": 4096},
                          "parent_memory": {"used": 1024, "peak": 4096, "limit": 8192},
                          "process_io": {"storage_bytes": [0, 4096], "read_write_calls": [2, 3]},
                          "operation_io": io, "ready": {"state": "ready", "artifact": {"manifest_digest": "digest", "total_bytes": 4,
                              "verification": {"full_artifact": True}}}, "manifest": manifest, "failure": None}
                report["configuration"] = {"sort_policy": {"maximum_records_per_run": 2 if case == "linked-external" else 65536},
                                           "build_sync_participants": None if arm == "immediate" else 4}
                report["query_witness"] = dict.fromkeys(["due_artifacts", "chunks", "claims"],
                                                       {"empty": 0, "linked-resident": 8, "linked-external": 32}[case])
                frames.append({"kind": "arm", "schema": 1, "case": case, "pair": pair, "arm": arm, "pid": pid,
                               "copy_ns": 1, "success": True, "child_status": "exit status: 0", "report": report, "report_error": None})
        frames.append({"kind": "case_summary", "schema": 1, "case": case, "samples": count,
                       "immediate": acceptance.distribution(samples["immediate"]), "batched4": acceptance.distribution(samples["batched4"]),
                       "relative_ci95": acceptance.interval(samples["immediate"], samples["batched4"])})
    frames.append({"kind": "summary", "schema": 1, "complete": True, "expected_arms": count * 6,
                   "recorded_arms": count * 6, "failure": None, "default_eligible": False})
    return frames


class PairAcceptanceTests(unittest.TestCase):
    def test_smoke_is_never_a_formal_or_default_gate(self):
        result = acceptance.validate(fixture())
        self.assertEqual(result["independent_actors"], 6)
        self.assertFalse(result["numeric_wall_pass"])
        self.assertFalse(result["default_eligible"])

    def test_complete_thirty_pairs_are_numeric_only(self):
        result = acceptance.validate(fixture("formal"))
        self.assertEqual(result["independent_actors"], 180)
        self.assertTrue(result["numeric_wall_pass"])
        self.assertFalse(result["default_eligible"])

    def test_order_pair_pid_case_and_unknown_fields_refuse(self):
        for key, value in [("pair", 1), ("pair", False), ("arm", "batched4"), ("case", "unknown"), ("pid", 100), ("surplus", 1), ("schema", True)]:
            frames = fixture()
            frames[1][key] = value
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                acceptance.validate(frames)
        frames = fixture()
        frames[2]["pid"] = frames[1]["pid"]
        with self.assertRaises(ValueError):
            acceptance.validate(frames)

    def test_missing_failed_truncated_and_surplus_do_not_pass(self):
        for change in [lambda f: f.pop(), lambda f: f.append(f[-1]),
                       lambda f: f[1].update(success=False), lambda f: f[1].update(report=None),
                       lambda f: f[-1].update(complete=False), lambda f: f[-1].update(recorded_arms=5)]:
            frames = fixture()
            change(frames)
            with self.assertRaises(ValueError):
                acceptance.validate(frames)

    def test_identity_output_account_rss_and_budget_drift_refuse(self):
        for key, value in [("input_head", 3), ("manifest", {}), ("ready", {}), ("request", {}),
                           ("operation_io", {}), ("elapsed_ns", True), ("elapsed_ns", -1),
                           ("memory_after", {"rss_bytes": 4096, "high_water_bytes": 1024}),
                           ("parent_memory", {"used": 1, "peak": 9000, "limit": 8192})]:
            frames = fixture()
            frames[2]["report"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                acceptance.validate(frames)

    def test_explicit_profile_environment_and_full_sample_gate(self):
        for key, value in [("pairs", 29), ("opt_level", "2"), ("debug_assertions", True),
                           ("source_dirty", "true"), ("source_revision", ""), ("default_eligible", True)]:
            frames = fixture("formal")
            frames[0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                acceptance.validate(frames)
        frames = fixture()
        frames[0]["environment"]["mount"] = "none tmpfs /tmp"
        with self.assertRaises(ValueError):
            acceptance.validate(frames)

    def test_real_configuration_and_independent_witness_are_required(self):
        for key, value in [("configuration", {"sort_policy": {}, "build_sync_participants": 4}),
                           ("query_witness", {"due_artifacts": 1, "chunks": 0, "claims": 0})]:
            frames = fixture()
            frames[1]["report"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                acceptance.validate(frames)

    def test_distributions_intervals_and_original_caps_are_checked(self):
        frames = fixture()
        frames[3]["batched4"]["p95_ns"] = 49
        with self.assertRaises(ValueError):
            acceptance.validate(frames)
        frames = fixture()
        frames[1]["report"]["operation_io"]["failed_operations"] = 1
        with self.assertRaises(ValueError):
            acceptance.validate(frames)
        frames = fixture()
        frames[1]["report"]["operation_io"]["admitted_data_bytes"] = 1_000_001
        with self.assertRaises(ValueError):
            acceptance.validate(frames)

    def test_bounded_lines_duplicate_keys_and_newline_are_required(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "series"
            for raw in [b'{"kind":1,"kind":2}\n', b'{}', b'x' * (256 * 1024 + 1)]:
                path.write_bytes(raw)
                with self.assertRaises(ValueError):
                    acceptance.load(path)
            path.write_text("".join(json.dumps(frame) + "\n" for frame in fixture()))
            self.assertEqual(len(acceptance.load(path)), 11)

    def test_actual_default_artifact_profile_features_and_path_are_required(self):
        artifact = {"executable": "/owned/actor", "opt_level": "3", "debug_assertions": False,
                    "overflow_checks": True, "test": True, "features": ["default"]}
        acceptance.validate_artifact(artifact, "/owned/actor")
        for key, value in [("features", []), ("features", ["default", "fault-injection"]),
                           ("features", ["default", "hdd-benchmark"]), ("opt_level", "0"),
                           ("debug_assertions", True), ("overflow_checks", False),
                           ("test", False), ("executable", "/other/actor")]:
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                acceptance.validate_artifact(dict(artifact, **{key: value}), "/owned/actor")


if __name__ == "__main__":
    unittest.main()
