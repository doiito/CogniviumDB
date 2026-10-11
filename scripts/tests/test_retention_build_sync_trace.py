import json
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import retention_build_sync_trace as trace


class BuildSyncTraceTests(unittest.TestCase):
    def events(self):
        phases = [{"phase": name, "unix_ns": str(1_000_000_000 + index * 100_000_000),
                   "elapsed_ns": str(1000 + index * 100_000_000), "capture_ns": "1000"}
                  for index, name in enumerate(trace.NAMES)]
        return {"pid": 1, "root": "/test/root"}, phases

    def body(self, identity, phases):
        return trace.ATTEMPT + json.dumps(identity) + "\n" + "\n".join(
            trace.PHASE + json.dumps(event) for event in phases)

    def test_complete_boundary_overlap_error_and_sibling_root_are_exact(self):
        identity, phases = trace.parse_events(self.body(*self.events()))
        calls = trace.parse_sync("11 1.450000 fsync(3</test/root/owner.cgm.tmp>) = -1 EIO (Input/output error) <0.100000>\n"
                                 "11 1.550000 fsync(3</test/root-other/a>) = 0 <0.030000>\n"
                                 "11 1.580000 fsync(3</test/root/a.tree>) = 0 <0.040000>")
        result = trace.correlate(identity, phases, calls)
        self.assertEqual(result["sync_calls"], 2)
        self.assertEqual(result["sync_overlap_ns"], 70_000_000)
        self.assertEqual(result["non_sync_interval_ns"], 30_000_000)
        self.assertEqual(result["sync_classes"]["scratch_owner"]["errors"], 1)
        self.assertFalse(result["performance_certification"])

    def test_unfinished_calls_reuse_strict_parser_without_dropping_waits(self):
        identity, phases = trace.parse_events(self.body(*self.events()))
        calls = trace.parse_sync("11 1.500000 fsync(3</test/root/a> <unfinished ...>\n"
                                 "12 1.510000 fsync(3</test/other/a>) = 0 <0.010000>\n"
                                 "11 1.600000 <... fsync resumed>) = 0 <0.100000>")
        self.assertEqual(trace.correlate(identity, phases, calls)["sync_overlap_ns"], 100_000_000)

    def test_absent_unavailable_reordered_duplicate_and_unknown_phase_fail_closed(self):
        identity, phases = self.events()
        for changed in [phases[:6], phases + [phases[-1]], [phases[1], *phases[1:]],
                        [{**phases[0], "unix_ns": None}, *phases[1:]],
                        [{**phases[0], "extra": 1}, *phases[1:]]]:
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                trace.parse_events(self.body(identity, changed))
        body = self.body(identity, phases)
        for changed in [body + "\n" + trace.ATTEMPT + json.dumps(identity),
                        body.replace('"pid": 1', '"pid": 1, "pid": 1'),
                        body.replace('"unix_ns": "1000000000"', '"unix_ns": "1000000000", "unix_ns": "1000000000"')]:
            with self.assertRaises(ValueError):
                trace.parse_events(changed)

    def test_identity_types_limits_and_exact_nanoseconds_reject_lossy_inputs(self):
        identity, phases = self.events()
        for key, value in [("pid", True), ("pid", 0), ("pid", 2**32), ("root", "/"),
                           ("root", "relative"), ("root", "/" + "a" * 4096), ("extra", 1)]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                trace.parse_events(self.body({**identity, key: value}, phases))
        for value in [None, True, 1, "-1", "01", "1.0", "1e1", str(2**128)]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                trace.exact_ns(value)
        self.assertEqual(trace.exact_ns(str(2**128 - 1)), 2**128 - 1)

    def test_clock_drift_capture_inversion_and_concurrent_sync_are_not_accepted(self):
        identity, phases = self.events()
        for changes in [{"unix_ns": "999999999"}, {"unix_ns": "2000000000"},
                        {"elapsed_ns": "0"}, {"capture_ns": "99999999999"}]:
            changed = [phases[0], {**phases[1], **changes}, *phases[2:]]
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                trace.parse_events(self.body(identity, changed))
        identity, phases = trace.parse_events(self.body(identity, phases))
        for other in [11, 12]:
            calls = trace.parse_sync("11 1.500000 fsync(3</test/root/a>) = 0 <0.080000>\n"
                                     f"{other} 1.510000 fsync(3</test/root/b>) = 0 <0.080000>")
            with self.assertRaises(ValueError):
                trace.correlate(identity, phases, calls)

    def test_zero_matching_sync_is_a_valid_unattributed_interval(self):
        identity, phases = trace.parse_events(self.body(*self.events()))
        calls = trace.parse_sync("11 1.500000 fsync(3</test/sibling>) = 0 <0.100000>")
        result = trace.correlate(identity, phases, calls)
        self.assertEqual(result["sync_calls"], 0)
        self.assertEqual(result["non_sync_interval_ns"], 100_000_000)


if __name__ == "__main__":
    unittest.main()
