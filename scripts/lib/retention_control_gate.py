"""Closed inventory and exact non-skipped Rust harness acceptance for Retention."""

from pathlib import Path
import io
import json
import re
import sys

import cargo_artifact

PREFIX = "api::retention::tests::process::"
CASES = tuple(PREFIX + suffix for suffix in (
    "actual_daemon_serves_replayed_catalog_and_rejects_prior_process_cursor",
    "write::actual_daemon_register_fail_authorization_audit_and_restart_replay",
    "build::actual_daemon_builds_ready_audits_and_replays_original_receipt_after_failure_and_term_restart",
    "switch::actual_daemon_two_generation_activate_rollback_audit_and_original_replays_after_term_restart",
    "client_mcp::actual_rust_client_and_mcp_read_replayed_catalog_and_fail_closed_after_restart",
    "client_mcp::write::actual_sdk_mcp_management_permissions_progress_audit_and_original_receipts_after_term",
    "client_mcp::switch::actual_sdk_mcp_switch_cas_raw_duplicates_audit_and_term_replay",
    "sdk_languages::actual_python_sync_async_and_typescript_read_catalog_and_reject_restart_cursor",
    "sdk_languages::write::actual_python_sync_async_typescript_management_progress_audit_and_replay_after_term",
    "sdk_languages::switch::actual_python_sync_async_typescript_switch_cas_audit_and_term_replay",
    "sdk_native_languages::actual_go_and_java_read_catalog_and_reject_restart_cursor",
    "sdk_native_languages::write::actual_go_java_management_progress_audit_and_replay_after_term",
    "sdk_native_languages::switch::actual_go_java_switch_cas_persistence_audit_and_term_replay",
    "sdk_native_languages::core::actual_java_core_transport_and_durable_reads_after_term",
    "scrub::actual_daemon_fresh_scrub_permissions_tamper_readonly_effects_and_term_restart",
    "client_mcp::scrub::actual_sdk_mcp_fresh_scrub_permissions_limits_tamper_raw_duplicates_and_term_restart",
    "sdk_languages::scrub::actual_python_sync_async_typescript_fresh_scrub_limits_tamper_audit_and_term_restart",
    "sdk_native_languages::scrub::actual_go_java_fresh_scrub_limits_tamper_audit_and_term_restart",
    "reclamation::actual_daemon_plan_reclaim_discard_permissions_audit_and_original_term_replays",
    "client_mcp::reclamation::actual_sdk_mcp_plan_terminal_exact_receipts_permissions_audit_and_term_replay",
    "sdk_languages::reclamation::actual_python_sync_async_typescript_plan_reclaim_discard_audit_and_term_replay",
    "sdk_native_languages::reclamation::actual_go_java_plan_reclaim_discard_audit_and_term_replay",
    "catch_up::actual_daemon_complete_sessions_prepared_switches_audit_cancel_and_term_receipt_recovery",
    "client_mcp::catch_up::actual_sdk_mcp_catch_up_suffix_consumers_cancel_audit_and_original_term_confirmation",
    "sdk_languages::catch_up::actual_python_sync_async_typescript_catch_up_consumers_cancel_and_original_term_confirmation",
    "sdk_native_languages::catch_up::actual_go_java_catch_up_suffix_handoff_cancel_audit_and_original_term_confirmation",
))
MAX_OUTPUT_BYTES = 2 * 1024 * 1024
SUMMARY = re.compile(
    r"test result: ok\. 1 passed; 0 failed; 0 ignored; 0 measured; [0-9]+ filtered out; finished in [0-9.]+s"
)


def bounded_text(path):
    with Path(path).open("rb") as stream:
        content = stream.read(MAX_OUTPUT_BYTES + 1)
    if len(content) > MAX_OUTPUT_BYTES:
        raise ValueError("harness output exceeds gate limit")
    return content.decode("utf-8", errors="strict")


def verify_inventory(text):
    names = [line.removesuffix(": test") for line in text.splitlines()
             if line.startswith(PREFIX)]
    if len(names) != len(CASES) or set(names) != set(CASES):
        raise ValueError("Retention ignored inventory differs from closed case list")


def verify_result(name, text):
    if name not in CASES:
        raise ValueError("unregistered Retention test")
    lines = text.splitlines()
    outcomes = [line for line in lines if line.startswith("test ") and not line.startswith("test result:")]
    summaries = [line for line in lines if line.startswith("test result:")]
    if outcomes != [f"test {name} ... ok"] or len(summaries) != 1 or not SUMMARY.fullmatch(summaries[0]):
        raise ValueError("exactly one successful non-skipped Retention test required")
    if lines.count("running 1 test") != 1:
        raise ValueError("single-test harness start is absent or duplicated")


def product_build_details(text, profile):
    if profile not in {"dev", "production"}:
        raise ValueError("unsupported product build profile")
    results = []
    for name in ["cogniviumd", "cognivium-mcp"]:
        details = cargo_artifact.select(io.StringIO(text), name, "binary", detailed=True)
        if {"fault-injection", "hdd-benchmark", "fuzzing"}.intersection(details["features"]):
            raise ValueError("service acceptance cannot enable injected test features")
        if (details["opt_level"] != ("0" if profile == "dev" else "3")
                or details["debug_assertions"] is not (profile == "dev")
                or details["overflow_checks"] is not True):
            raise ValueError("service artifact does not match expected profile settings")
        results.append({"program": name, **details})
    return results


def main(arguments):
    if arguments == ["list"]:
        print("\n".join(CASES))
    elif len(arguments) == 2 and arguments[0] == "inventory":
        verify_inventory(bounded_text(arguments[1]))
        print(f"RETENTION INVENTORY PASS: {len(CASES)} closed ignored process contracts")
    elif len(arguments) == 3 and arguments[0] == "result":
        verify_result(arguments[1], bounded_text(arguments[2]))
        print(f"RETENTION CASE PASS: {arguments[1]}")
    elif len(arguments) == 3 and arguments[0] == "product-build":
        print(json.dumps(product_build_details(bounded_text(arguments[1]), arguments[2]), sort_keys=True))
    else:
        raise ValueError("expected list, inventory FILE, or result NAME FILE")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (ValueError, OSError, UnicodeError) as error:
        print(f"Retention gate validation failed: {type(error).__name__}", file=sys.stderr)
        sys.exit(1)
