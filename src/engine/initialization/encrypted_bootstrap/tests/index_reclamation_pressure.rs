use super::super::storage_pressure::{RetainedFixture, run};
use super::*;

#[test]
fn reclamation_keeps_original_claims_and_reader_leases_under_real_delta_pressure() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for leased in [false, true] {
        let f = RetainedFixture::new(fixture());
        let lease = leased.then(|| f.runtime.pin_reclamation_generation_for_test().unwrap());
        let response = run(&f, move |runtime| {
            runtime.reclaim_index_generations(
                "system",
                "claim-fulltext",
                "pressure-reclaim",
                &request(),
            )
        });
        assert!(!response.transaction.idempotent_replay);
        assert_eq!(
            response.reclaimed_generations,
            if leased { vec![] } else { vec![2] }
        );
        assert_eq!(
            response.leased_generations,
            if leased { vec![2] } else { vec![] }
        );
        let cached = f
            .runtime
            .reclaim_index_generations("system", "claim-fulltext", "pressure-reclaim", &request())
            .unwrap();
        assert!(cached.transaction.idempotent_replay);
        assert_eq!(
            cached.transaction.commit_seq,
            response.transaction.commit_seq
        );
        drop(lease);
        let reopened = f.reopen();
        let cached = reopened
            .db
            .reclaim_index_generations("system", "claim-fulltext", "pressure-reclaim", &request())
            .unwrap();
        assert!(cached.transaction.idempotent_replay);
        assert_eq!(
            cached.transaction.commit_seq,
            response.transaction.commit_seq
        );
        assert_eq!(
            reopened.db.commit_seq().unwrap(),
            response.transaction.commit_seq
        );
    }
}
