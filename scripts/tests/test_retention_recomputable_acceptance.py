import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import retention_recomputable_acceptance as acceptance


def io_pressure(avg60=0.0):
    line = {"avg10": 0.0, "avg60": avg60, "avg300": 0.0, "total_micros": 1}
    return {"some": dict(line), "full": dict(line)}


def physical(case, arm):
    value = {key: 0 for key in acceptance.PHYSICAL}
    if case == "linked-external":
        value.update(scratch_runs_created=68, scratch_runs_verified=68,
                     scratch_runs_removed=64,
                     scratch_file_sync_calls=72 if arm == "durable" else 4,
                     scratch_directory_sync_calls=8,
                     recomputable_run_sync_skips=0 if arm == "durable" else 68,
                     scratch_workspaces_created=4, scratch_workspaces_removed=4,
                     scratch_workspace_parent_syncs_completed=4,
                     scratch_owner_markers_installed=4,
                     scratch_peak_live_run_files=3, scratch_peak_live_run_bytes=128)
    return value


def block_io():
    return {"stats": [["sdd", {key: 0 for key in acceptance.BLOCK_STAT}]]}


def fixture(mode="smoke"):
    count = 30 if mode == "formal" else 1
    request = {name: 1_000_000 for name in acceptance.common.REQUEST}
    request["deadline_ms"] = 30_000
    environment = {key: "observed" for key in ["timestamp", "kernel", "cpu", "compiler",
                   "devices", "cache_state", "hardware_counters"]}
    environment.update(architecture="x86_64", mount="fixture-device ext4 /srv/cognivium-fixture",
                       host_exclusive=False)
    frames = [{"kind": "provenance", "schema": 1, "mode": mode, "pairs": count,
               "cases": acceptance.CASES, "parent_pid": 100, "environment": environment,
               "topology": {"mount_major_minor": "1:2", "devices": [{"name": "fixture-device"}]},
               "default_eligible": False, "opt_level": "3", "debug_assertions": False,
               "source_revision": "a" * 40, "source_dirty": "false", "request": request,
               "actor_timeout_seconds": 120, "pressure_limit_percent": 5.0,
               "preflight_io_pressure": io_pressure()}]
    for case in acceptance.CASES:
        samples = {arm: [] for arm in acceptance.ARMS}
        for pair_index in range(count):
            order = acceptance.ARMS if pair_index % 2 == 0 else list(reversed(acceptance.ARMS))
            for arm in order:
                elapsed = 50 if case == "linked-external" and arm == "recomputable" else 100
                samples[arm].append(elapsed)
                pid = len(frames) + 1000
                operation = {key: 0 for key in acceptance.IO}
                operation.update(completed_read_bytes=3, completed_write_bytes=4,
                                 completed_data_bytes=7, admitted_data_bytes=8,
                                 data_operations=2,
                                 metadata_operations=(32 if case == "linked-external"
                                                      and arm == "recomputable" else 100))
                manifest = {"body": {"files": {str(i): {} for i in range(8)},
                                      "total_bytes": 4}, "manifest_digest": "manifest"}
                digest = {"algorithm": "blake3", "value": f"{case}-{arm}"}
                ready = {"state": "ready", "artifact": {"manifest_digest": "manifest",
                         "total_bytes": 4, "verification": {"full_artifact": True},
                         "publication_digest": digest}}
                policy = {"maximum_records_per_run": 2 if case == "linked-external" else 65536}
                if arm == "recomputable":
                    policy["scratch_run_durability"] = "recomputable"
                report = {"schema": 1, "case": case, "arm": arm, "pid": pid,
                          "success": True, "elapsed_ns": elapsed, "input_head": 2,
                          "request": request,
                          "configuration": {"sort_policy": policy,
                              "build_sync_participants": None,
                              "build_recomputable_sort_runs": arm == "recomputable"},
                          "query_witness": dict.fromkeys(["due_artifacts", "chunks", "claims"],
                              {"empty": 0, "linked-resident": 8, "linked-external": 32}[case]),
                          "memory_before": {"rss_bytes": 1024, "high_water_bytes": 2048},
                          "memory_after": {"rss_bytes": 1024, "high_water_bytes": 4096},
                          "parent_memory": {"used": 0, "peak": 4096, "limit": 8192},
                          "process_io": {"storage_bytes": [0, 4096],
                                         "read_write_calls": [2, 3]},
                          "block_io": block_io(), "operation_io": operation,
                          "physical_observation": physical(case, arm), "ready": ready,
                          "manifest": manifest, "failure": None}
                frames.append({"kind": "arm", "schema": 1, "case": case,
                               "pair": pair_index, "arm": arm, "pid": pid, "copy_ns": 1,
                               "io_pressure_before": io_pressure(),
                               "io_pressure_after": io_pressure(), "success": True,
                               "child_status": "exit status: 0", "report": report,
                               "report_error": None})
        frames.append({"kind": "case_summary", "schema": 1, "case": case,
                       "samples": count,
                       "durable": acceptance.distribution(samples["durable"]),
                       "recomputable": acceptance.distribution(samples["recomputable"]),
                       "relative_ci95": acceptance.interval(samples["durable"],
                                                             samples["recomputable"])})
    frames.append({"kind": "summary", "schema": 1, "complete": True,
                   "expected_arms": count * 6, "recorded_arms": count * 6,
                   "failure": None, "io_pressure_eligible": True,
                   "default_eligible": False})
    return frames


class RecomputableAcceptanceTests(unittest.TestCase):
    def test_smoke_proves_contract_but_never_numeric_or_default(self):
        result = acceptance.validate(fixture())
        self.assertEqual(result["independent_actors"], 6)
        self.assertFalse(result["numeric_candidate_pass"])
        self.assertFalse(result["default_eligible"])

    def test_formal_matrix_can_only_pass_candidate_gate(self):
        result = acceptance.validate(fixture("formal"))
        self.assertEqual(result["independent_actors"], 180)
        self.assertTrue(result["numeric_candidate_pass"])
        self.assertFalse(result["default_eligible"])

    def test_pressure_breach_is_retained_and_disqualifies_numbers(self):
        frames = fixture("formal")
        frames[1]["io_pressure_after"] = io_pressure(5.01)
        frames[-1]["io_pressure_eligible"] = False
        result = acceptance.validate(frames)
        self.assertFalse(result["io_pressure_eligible"])
        self.assertFalse(result["numeric_candidate_pass"])

    def test_order_pid_closed_fields_and_complete_series_are_required(self):
        for key, value in [("pair", 1), ("pair", False), ("arm", "recomputable"),
                           ("case", "unknown"), ("pid", 100), ("surplus", 1),
                           ("schema", True)]:
            frames = fixture()
            frames[1][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                acceptance.validate(frames)
        for mutation in [lambda f: f.pop(), lambda f: f.append(f[-1]),
                         lambda f: f[1].update(success=False),
                         lambda f: f[-1].update(complete=False)]:
            frames = fixture()
            mutation(frames)
            with self.assertRaises(ValueError):
                acceptance.validate(frames)

    def test_physical_metadata_and_strategy_digest_oracles_are_exact(self):
        mutations = [
            lambda r: r["physical_observation"].update(scratch_runs_verified=67),
            lambda r: r["physical_observation"].update(scratch_file_sync_calls=5),
            lambda r: r["operation_io"].update(metadata_operations=33),
            lambda r: r["ready"]["artifact"].update(
                publication_digest={"algorithm": "blake3", "value": "linked-external-durable"}),
        ]
        for mutation in mutations:
            frames = fixture()
            # external recomputable arm follows its durable peer in smoke mode.
            mutation(frames[8]["report"])
            with self.assertRaises(ValueError):
                acceptance.validate(frames)

    def test_output_memory_config_and_device_accounts_cannot_drift(self):
        changes = [
            ("parent_memory", {"used": 1, "peak": 4096, "limit": 8192}),
            ("manifest", {}),
            ("block_io", {}),
            ("operation_io", {}),
            ("configuration", {}),
            ("elapsed_ns", True),
        ]
        for key, value in changes:
            frames = fixture()
            frames[2]["report"][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                acceptance.validate(frames)

    def test_formal_source_profile_and_original_deadline_are_frozen(self):
        for key, value in [("pairs", 29), ("opt_level", "2"),
                           ("debug_assertions", True), ("source_dirty", "true"),
                           ("source_revision", ""), ("default_eligible", True)]:
            frames = fixture("formal")
            frames[0][key] = value
            with self.subTest(key=key), self.assertRaises(ValueError):
                acceptance.validate(frames)
        frames = fixture()
        frames[0]["request"]["deadline_ms"] = 30_001
        with self.assertRaises(ValueError):
            acceptance.validate(frames)

    def test_bounded_jsonl_duplicate_keys_and_newline_are_required(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "series.jsonl"
            for raw in [b'{"kind":1,"kind":2}\n', b'{}', b'x' * (256 * 1024 + 1)]:
                path.write_bytes(raw)
                with self.assertRaises(ValueError):
                    acceptance.load(path)
            path.write_text("".join(json.dumps(frame) + "\n" for frame in fixture()))
            self.assertEqual(len(acceptance.load(path)), 11)


if __name__ == "__main__":
    unittest.main()
