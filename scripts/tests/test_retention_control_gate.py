"""Fail-closed integration scheduling and actual harness result contracts."""

import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / "scripts/lib"))
import cargo_artifact
import retention_control_gate as gate


class RetentionControlSurfaceTests(unittest.TestCase):
    def test_lib_test_is_selected_without_binary_or_normal_lib_fallback(self):
        stream = io.StringIO(
            '{"reason":"compiler-artifact","package_id":"local#root@1",'
            '"manifest_path":"/project/Cargo.toml","target":{"name":"root","kind":["lib"]},'
            '"profile":{"test":true},"filenames":["/build/root-123"],'
            '"executable":"/build/root-123"}\n'
            '{"reason":"build-finished","success":true}\n'
        )
        self.assertEqual(cargo_artifact.select(stream, "root", "lib-test"), "/build/root-123")

    def test_regular_local_and_dual_native_entries_schedule_retention_once(self):
        invocation = "./scripts/test-retention-control-clients.sh"
        self.assertEqual((ROOT / "scripts/verify.sh").read_text().count(invocation), 1)
        self.assertEqual((ROOT / ".github/workflows/ci.yml").read_text().count(invocation), 1)
        self.assertTrue((ROOT / invocation).is_file())

    def test_service_build_does_not_enable_test_injection_or_fuzz_features(self):
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        lines = [line.strip() for line in script.splitlines()
                 if line.strip().startswith("stage binaries-build ")]
        self.assertEqual(len(lines), 1)
        self.assertNotIn("--all-features", lines[0])
        self.assertNotIn("--features", lines[0])

    def test_sealed_products_are_complete_pair_and_skip_default_binary_build(self):
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        variables = (
            "COGNIVIUMD_BIN",
            "COGNIVIUMD_BIN_SHA256",
            "COGNIVIUM_MCP_BIN",
            "COGNIVIUM_MCP_BIN_SHA256",
        )
        for variable in variables:
            self.assertIn(variable, script)
        self.assertIn('product_pair_mode="$(cognivium_product_pair_mode)"', script)
        self.assertIn('if [[ "${product_pair_mode}" = sealed ]]; then', script)
        self.assertIn("stage sealed-binaries-verify", script)
        self.assertLess(
            script.index('if [[ "${product_pair_mode}" = sealed ]]; then'),
            script.index("stage binaries-build cargo build"),
        )


class RetentionControlResultTests(unittest.TestCase):
    def result(self, name=None):
        name = name or gate.CASES[0]
        return (f"\nrunning 1 test\nRETENTION before PASS\nRETENTION after PASS\n"
                f"test {name} ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored; "
                "0 measured; 747 filtered out; finished in 2.05s\n")

    def test_closed_inventory_accepts_all_twenty_six_distinct_contracts(self):
        self.assertEqual(len(gate.CASES), 26)
        self.assertEqual(len(set(gate.CASES)), 26)
        gate.verify_inventory("\n".join(name + ": test" for name in reversed(gate.CASES)))

    def test_fresh_scrub_process_is_bound_to_the_same_actual_daemon(self):
        self.assertTrue(gate.CASES[14].endswith("scrub::actual_daemon_fresh_scrub_permissions_tamper_readonly_effects_and_term_restart"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        self.assertEqual(script.count('export COGNIVIUM_RETENTION_SCRUB_DAEMON="$daemon"'), 1)
        self.assertIn('test "$ordinal" = 26', script)

    def test_full_http_catch_up_session_uses_the_same_regular_daemon(self):
        self.assertTrue(gate.CASES[22].endswith("catch_up::actual_daemon_complete_sessions_prepared_switches_audit_cancel_and_term_receipt_recovery"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        self.assertEqual(script.count('export COGNIVIUM_RETENTION_CATCH_UP_DAEMON="$daemon"'), 1)

    def test_sdk_mcp_catch_up_uses_actual_regular_products_and_closed_new_entry(self):
        self.assertTrue(gate.CASES[23].endswith("client_mcp::catch_up::actual_sdk_mcp_catch_up_suffix_consumers_cancel_audit_and_original_term_confirmation"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        self.assertEqual(script.count('export COGNIVIUM_RETENTION_CATCH_UP_MCP="$mcp"'), 1)

    def test_language_catch_up_binds_frozen_sdk_and_actual_runtimes(self):
        self.assertTrue(gate.CASES[24].endswith("sdk_languages::catch_up::actual_python_sync_async_typescript_catch_up_consumers_cancel_and_original_term_confirmation"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        self.assertIn('COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_DAEMON="$daemon"', script)
        self.assertIn('COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_SDK_ROOT="$evidence/sdk"', script)
        self.assertIn('COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_PYTHON="$(command -v python3)"', script)
        self.assertIn('COGNIVIUM_RETENTION_LANGUAGE_CATCH_UP_NODE="$(command -v node)"', script)

    def test_fresh_scrub_sdk_mcp_process_uses_the_same_regular_product_binaries(self):
        self.assertTrue(gate.CASES[15].endswith("client_mcp::scrub::actual_sdk_mcp_fresh_scrub_permissions_limits_tamper_raw_duplicates_and_term_restart"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        self.assertEqual(script.count('export COGNIVIUM_RETENTION_SCRUB_MCP="$mcp"'), 1)

    def test_language_scrub_binds_daemon_and_frozen_sdk_with_explicit_runtimes(self):
        self.assertTrue(gate.CASES[16].endswith("sdk_languages::scrub::actual_python_sync_async_typescript_fresh_scrub_limits_tamper_audit_and_term_restart"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        for binding in [
            'COGNIVIUM_RETENTION_LANGUAGE_SCRUB_DAEMON="$daemon"',
            'COGNIVIUM_RETENTION_LANGUAGE_SCRUB_SDK_ROOT="$evidence/sdk"',
            'COGNIVIUM_RETENTION_LANGUAGE_SCRUB_PYTHON="$(command -v python3)"',
            'COGNIVIUM_RETENTION_LANGUAGE_SCRUB_NODE="$(command -v node)"',
        ]:
            self.assertEqual(script.count(binding), 1)

    def test_native_scrub_binds_actual_compiled_programs_and_original_cgo_toolchain(self):
        self.assertTrue(gate.CASES[17].endswith("sdk_native_languages::scrub::actual_go_java_fresh_scrub_limits_tamper_audit_and_term_restart"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        for binding in [
            'COGNIVIUM_RETENTION_NATIVE_SCRUB_DAEMON="$daemon"',
            'COGNIVIUM_RETENTION_NATIVE_SCRUB_GO="$evidence/go-scrub-live"',
            'COGNIVIUM_RETENTION_NATIVE_SCRUB_JAVA="$(command -v java)"',
            'COGNIVIUM_RETENTION_NATIVE_SCRUB_JAVA_CLASSES="$evidence/classes"',
        ]:
            self.assertEqual(script.count(binding), 1)
        self.assertIn('for kind in read write switch scrub reclamation catch-up; do', script)
        self.assertEqual(script.count('configure_native_gcc_14_2'), 1)

    def test_terminal_lifecycle_uses_same_regular_daemon_without_replacing_old_cases(self):
        self.assertTrue(gate.CASES[18].endswith("reclamation::actual_daemon_plan_reclaim_discard_permissions_audit_and_original_term_replays"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        self.assertEqual(script.count('export COGNIVIUM_RETENTION_TERMINAL_DAEMON="$daemon"'), 1)

    def test_terminal_sdk_mcp_uses_same_source_bound_regular_products(self):
        self.assertTrue(gate.CASES[19].endswith("client_mcp::reclamation::actual_sdk_mcp_plan_terminal_exact_receipts_permissions_audit_and_term_replay"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        self.assertEqual(script.count('export COGNIVIUM_RETENTION_TERMINAL_MCP="$mcp"'), 1)

    def test_terminal_languages_bind_frozen_sdk_and_same_regular_daemon(self):
        self.assertTrue(gate.CASES[20].endswith("sdk_languages::reclamation::actual_python_sync_async_typescript_plan_reclaim_discard_audit_and_term_replay"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        for binding in [
            'COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_DAEMON="$daemon"',
            'COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_SDK_ROOT="$evidence/sdk"',
            'COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_PYTHON="$(command -v python3)"',
            'COGNIVIUM_RETENTION_LANGUAGE_TERMINAL_NODE="$(command -v node)"',
        ]:
            self.assertEqual(script.count(binding), 1)

    def test_terminal_native_languages_bind_current_compiled_programs(self):
        self.assertTrue(gate.CASES[21].endswith("sdk_native_languages::reclamation::actual_go_java_plan_reclaim_discard_audit_and_term_replay"))
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        for binding in [
            'COGNIVIUM_RETENTION_NATIVE_TERMINAL_DAEMON="$daemon"',
            'COGNIVIUM_RETENTION_NATIVE_TERMINAL_GO="$evidence/go-reclamation-live"',
            'COGNIVIUM_RETENTION_NATIVE_TERMINAL_JAVA="$(command -v java)"',
            'COGNIVIUM_RETENTION_NATIVE_TERMINAL_JAVA_CLASSES="$evidence/classes"',
        ]:
            self.assertEqual(script.count(binding), 1)

    def test_inventory_missing_extra_duplicate_or_wrong_kind_is_rejected(self):
        expected = [name + ": test" for name in gate.CASES]
        for lines in [expected[:-1], expected + [gate.PREFIX + "unexpected: test"],
                      expected + expected[:1], expected[:-1] + [gate.CASES[-1] + ": benchmark"]]:
            with self.subTest(lines=len(lines)), self.assertRaises(ValueError):
                gate.verify_inventory("\n".join(lines))

    def test_result_accepts_each_exact_non_skipped_contract(self):
        for name in gate.CASES:
            with self.subTest(name=name):
                gate.verify_result(name, self.result(name))

    def test_zero_ignored_failed_or_duplicate_results_are_rejected(self):
        original = self.result()
        for text in [original.replace("1 passed", "0 passed"),
                     original.replace("0 ignored", "1 ignored"),
                     original.replace("0 failed", "1 failed"),
                     original.replace(" ... ok", " ... ignored"),
                     original + original, original.replace("running 1 test", "running 0 tests"),
                     original.replace(gate.CASES[0], gate.CASES[1]),
                     original.replace("test result: ok.", "test result: FAILED.")]:
            with self.subTest(text=text), self.assertRaises(ValueError):
                gate.verify_result(gate.CASES[0], text)

    def test_wrong_or_absent_summary_and_unregistered_case_are_rejected(self):
        for text in [self.result().split("test result:")[0],
                     self.result().replace("0 measured", "1 measured"),
                     self.result().replace("finished in 2.05s", "finished in NaNs")]:
            with self.assertRaises(ValueError):
                gate.verify_result(gate.CASES[0], text)
        with self.assertRaises(ValueError):
            gate.verify_result(gate.PREFIX + "unknown", self.result())

    def test_output_bytes_are_bounded_and_utf8_is_strict(self):
        with tempfile.TemporaryDirectory(prefix="retention-gate-test-") as directory:
            path = Path(directory) / "output"
            path.write_bytes(b"a" * gate.MAX_OUTPUT_BYTES)
            self.assertEqual(len(gate.bounded_text(path)), gate.MAX_OUTPUT_BYTES)
            path.write_bytes(b"a" * (gate.MAX_OUTPUT_BYTES + 1))
            with self.assertRaises(ValueError):
                gate.bounded_text(path)
            path.write_bytes(b"\xff")
            with self.assertRaises(UnicodeError):
                gate.bounded_text(path)

    def test_unknown_cli_is_rejected(self):
        for arguments in [[], ["skip"], ["result"], ["inventory", "a", "b"]]:
            with self.assertRaises(ValueError):
                gate.main(arguments)


class RetentionProductBuildTests(unittest.TestCase):
    def test_native_catch_up_binds_actual_go_java_and_regular_daemon(self):
        script = (ROOT / "scripts/test-retention-control-clients.sh").read_text()
        consumer = (ROOT / "src/api/retention/tests/process/sdk_native_languages/catch_up.rs").read_text()
        self.assertEqual(gate.CASES[25], gate.PREFIX + "sdk_native_languages::catch_up::actual_go_java_catch_up_suffix_handoff_cancel_audit_and_original_term_confirmation")
        for suffix in ("DAEMON", "GO", "JAVA", "JAVA_CLASSES"):
            name = "COGNIVIUM_RETENTION_NATIVE_CATCH_UP_" + suffix
            self.assertIn(name, script)
            self.assertIn(name, consumer)
        self.assertIn('catch-up; do', script)
        self.assertIn('"$evidence/go-catch-up-live"', script)
        self.assertIn('RetentionCatchUpLiveTest.class', consumer)
        self.assertIn('name: "native-catch"', consumer)

    def artifacts(self, profile="dev"):
        return [{"reason":"compiler-artifact", "package_id":f"local#{name}@1",
                 "manifest_path":f"/source/{name}/Cargo.toml", "target":{"name":name,"kind":["bin"]},
                 "profile":{"test":False,"opt_level":"0" if profile=="dev" else "3",
                            "debug_assertions":profile=="dev","overflow_checks":True},
                 "features":["default"],"filenames":[f"/build/{name}"],"executable":f"/build/{name}"}
                for name in ["cogniviumd", "cognivium-mcp"]]

    def encoded(self, values):
        return "\n".join(json.dumps(value) for value in values + [{"reason":"build-finished","success":True}])

    def test_default_features_bind_each_actual_profile(self):
        for profile in ["dev", "production"]:
            details = gate.product_build_details(self.encoded(self.artifacts(profile)), profile)
            self.assertEqual([value["program"] for value in details], ["cogniviumd", "cognivium-mcp"])
            self.assertEqual(details[0]["features"], ["default"])

    def test_any_injected_or_fuzz_feature_is_rejected_in_either_binary(self):
        for ordinal in [0, 1]:
            for feature in ["fault-injection", "hdd-benchmark", "fuzzing"]:
                values = self.artifacts()
                values[ordinal]["features"].append(feature)
                with self.subTest(ordinal=ordinal,feature=feature), self.assertRaises(ValueError):
                    gate.product_build_details(self.encoded(values), "dev")

    def test_missing_binary_or_profile_drift_cannot_reuse_other_build(self):
        with self.assertRaises(ValueError):
            gate.product_build_details(self.encoded(self.artifacts()[:1]), "dev")
        with self.assertRaises(ValueError):
            gate.product_build_details(self.encoded(self.artifacts()), "production")
        with self.assertRaises(ValueError):
            gate.product_build_details(self.encoded(self.artifacts()), "arbitrary")
        for field, value in [("opt_level","1"),("debug_assertions",False),("overflow_checks",False)]:
            values = self.artifacts()
            values[1]["profile"][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                gate.product_build_details(self.encoded(values), "dev")


if __name__ == "__main__":
    unittest.main()
