use super::super::storage_pressure::{RetainedFixture, run};
use super::*;

#[test]
fn offline_and_online_publication_keep_artifact_ownership_under_real_delta_pressure() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for online in [false, true] {
        let f = RetainedFixture::new(fixture());
        let caller = Caller::new(&f, online);
        let writing = caller.clone();
        let response = run(&f, move |runtime| {
            writing.execute(&runtime, "pressure-publication")
        });
        assert_eq!(response.version, 4);
        assert!(!response.idempotent_replay);
        assert_eq!(generation_count(f.directory.path()), 3);
        assert_eq!(quarantine_count(f.directory.path()), 0);
        let cached = caller.execute(&f.runtime, "pressure-publication").unwrap();
        assert!(cached.idempotent_replay);
        assert_eq!(
            (cached.commit_seq, &cached.trace_id),
            (response.commit_seq, &response.trace_id)
        );
        let reopened = f.reopen();
        let cached = reopened
            .db
            .build_index_generation("system", "pressure-publication", &request())
            .unwrap();
        assert!(cached.idempotent_replay);
        assert_eq!(
            (cached.commit_seq, cached.trace_id),
            (response.commit_seq, response.trace_id)
        );
        assert_eq!(reopened.db.commit_seq().unwrap(), response.commit_seq);
    }
}
