"""Shared Rust/Python golden and strict acceptance metadata; no model execution."""
import json
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lib"))
import sparse_pair_acceptance as acceptance


class AcceptanceTests(unittest.TestCase):
    def test_shared_golden_policy_and_timing(self):
        fixture = json.loads((Path(__file__).resolve().parents[2] / "tests/fixtures/sparse-pair-wall-policy.json").read_text())
        self.assertEqual(acceptance.POLICY, fixture["policy"])
        for case in fixture["cases"]:
            with self.subTest(case=case):
                self.assertEqual(acceptance.wall_passed(case["value"]), case["accepted"])

    def test_policy_is_explicit_fixed_and_integer(self):
        acceptance.validate_policy(dict(acceptance.POLICY))
        for invalid in [None, {}, {**acceptance.POLICY, "version": 1},
                        {**acceptance.POLICY, "version": 2.0},
                        {**acceptance.POLICY, "build_wall_limit_nanos": 60_000_000_001},
                        {**acceptance.POLICY, "build_wall_limit_nanos": 60_000_000_000.0},
                        {**acceptance.POLICY, "extra": 0}]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                acceptance.validate_policy(invalid)

    def test_completion_cannot_hide_either_failure_dimension(self):
        valid = {"kind":"summary", "acceptance_policy":dict(acceptance.POLICY),
                 "failed_arms":0, "functional_failed_arms":0, "wall_failed_arms":0}
        acceptance.validate_frame(valid)
        for key in ("failed_arms", "functional_failed_arms", "wall_failed_arms"):
            for value in (None, True, False, 0.0, "0", 1):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    acceptance.validate_frame({**valid, key:value})


if __name__ == "__main__":
    unittest.main()
