#[test]
fn public_prepared_activate_and_rollback_all_append_and_candidate_exit_term_kill() {
    let _intensive_io = crate::engine::retention_control::tests::intensive_io_permit(
        "catch_up.public_prepared_process",
    );
    crate::engine::retention_control::switch::tests::process::run_matrix(true);
}
