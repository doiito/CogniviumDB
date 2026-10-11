#[test]
fn public_prepared_activate_and_rollback_all_append_and_candidate_exit_term_kill() {
    crate::engine::retention_control::switch::tests::process::run_matrix(true);
}
