import copy
import json
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import retention_build_batch_sync_trace as batch
import retention_build_sync_trace as legacy


class BatchSyncTraceTests(unittest.TestCase):
    def snapshot(self):
        return {"pid": 1, "root": "/test/root", "capture_failed": False,
                "phases": [{"phase": name, "unix_ns": str(1_000_000_000 + index * 100_000_000),
                            "elapsed_ns": str(1000 + index * 100_000_000), "capture_ns": "1000",
                            "failed": name.startswith("exhausted-"), "remaining_ns": "1000000000"}
                           for index, name in enumerate(legacy.NAMES)]}

    def body(self, value):
        return batch.SNAPSHOT + json.dumps(value) + "\n"

    def test_unrelated_legacy_instances_do_not_contaminate_scoped_snapshot(self):
        body = legacy.ATTEMPT + '{"pid": 2, "root": "/other"}\n'
        body += legacy.PHASE + '{"phase": "arbitrary-unit-test"}\n'
        body += self.body(self.snapshot())
        body += legacy.PHASE + 'not valid JSON and not scoped\n'
        identity, phases, outcomes = batch.parse_snapshot(body)
        self.assertEqual(identity, {"pid": 1, "root": "/test/root"})
        self.assertEqual(len(phases), 8)
        self.assertTrue(outcomes[5]["failed"])
        calls = legacy.parse_sync("11 1.500000 fsync(3</test/root/a> <unfinished ...>\n"
                                  "12 1.510000 fsync(3</other/a>) = 0 <0.010000>\n"
                                  "11 1.600000 <... fsync resumed>) = 0 <0.100000>")
        result = legacy.correlate(identity, phases, calls)
        self.assertEqual(result["sync_overlap_ns"], 100_000_000)
        self.assertFalse(result["performance_certification"])

    def test_failed_publish_with_exhausted_deadline_is_evidence_not_green(self):
        value = self.snapshot()
        value["phases"] = value["phases"][:7]
        value["phases"][-1].update(failed=True, remaining_ns="0")
        identity, phases, outcomes = batch.parse_snapshot(self.body(value))
        self.assertEqual(outcomes[-1], {"phase": "publish-open", "failed": True, "remaining_ns": 0})
        self.assertEqual(len(phases), 7)
        self.assertEqual(identity["pid"], 1)

    def test_missing_duplicate_different_or_incomplete_instance_is_rejected(self):
        body = self.body(self.snapshot())
        other = self.snapshot()
        other["root"] = "/another/root"
        for changed in ["", body + body, body + self.body(other), body[:-2],
                        body.replace('"pid": 1', '"pid": 1, "pid": 1')]:
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                batch.parse_snapshot(changed)

    def test_capture_outcome_and_closed_field_contracts_reject_wrong_types(self):
        base = self.snapshot()
        variants = []
        for key, value in [("capture_failed", True), ("capture_failed", 0), ("extra", 1),
                           ("phases", {}), ("phases", base["phases"][:6])]:
            variants.append({**base, key: value})
        for key, value in [("failed", 1), ("failed", None), ("remaining_ns", 1),
                           ("remaining_ns", "01"), ("remaining_ns", str(2**128)), ("extra", 1)]:
            variant = copy.deepcopy(base)
            variant["phases"][0][key] = value
            variants.append(variant)
        variant = copy.deepcopy(base)
        del variant["phases"][0]["failed"]
        variants.append(variant)
        for value in variants:
            with self.subTest(value=value), self.assertRaises(ValueError):
                batch.parse_snapshot(self.body(value))

    def test_shared_identity_phase_and_clock_validation_stays_fail_closed(self):
        for key, value in [("pid", True), ("root", "relative"), ("root", "/"),
                           ("root", "/" + "a" * 4096)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                batch.parse_snapshot(self.body({**self.snapshot(), key: value}))
        for changes in [{"unix_ns": None}, {"unix_ns": "2000000000"},
                        {"elapsed_ns": "0"}, {"capture_ns": "99999999999"},
                        {"phase": "initial"}]:
            value = self.snapshot()
            value["phases"][1].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                batch.parse_snapshot(self.body(value))

    def test_escaped_root_and_exact_maximum_remain_bounded_and_private(self):
        value = self.snapshot()
        value["root"] = "/" + "\u001f" * 4095
        value["phases"][0]["remaining_ns"] = str(2**128 - 1)
        body = self.body(value)
        self.assertLessEqual(len(body.encode("utf-8")), 32768)
        identity, _, outcomes = batch.parse_snapshot(body)
        self.assertEqual(identity["root"], value["root"])
        self.assertEqual(outcomes[0]["remaining_ns"], 2**128 - 1)
        with self.assertRaises(ValueError):
            batch.parse_snapshot(batch.SNAPSHOT + " " * 32768 + "{}\n")

    def test_terminated_calls_are_excluded_only_with_proven_disjoint_scope(self):
        from retention_deadline_trace import TerminatedSync
        identity, phases, _ = batch.parse_snapshot(self.body(self.snapshot()))
        def call(root, begin, end):
            return TerminatedSync(11, begin, None, end, "fsync", root, "SIGKILL")
        for observation in [call("/test/root", 1_500_000_000, 1_600_000_000),
                            call("/test/root/a", 1_400_000_000, 1_700_000_000)]:
            with self.assertRaises(ValueError):
                batch.reject_terminated_overlap(identity, phases, [observation])
        for observation in [call("/test/root-other/a", 1_500_000_000, 1_600_000_000),
                            call("/test/root", 1_400_000_000, 1_500_000_000),
                            call("/test/root", 1_600_000_000, 1_700_000_000)]:
            batch.reject_terminated_overlap(identity, phases, [observation])


if __name__ == "__main__":
    unittest.main()
