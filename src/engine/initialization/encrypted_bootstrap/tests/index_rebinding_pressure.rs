use super::super::storage_pressure::{RetainedFixture, run};
use super::*;

#[test]
fn rebinding_all_lifecycle_roles_keeps_original_source_and_active_owner_under_real_delta_pressure()
{
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    for kind in Kind::ALL {
        let f = RetainedFixture::new(kind.fixture());
        let id = IndexId::parse("claim-fulltext").unwrap();
        let old = f.runtime.active_index_for_test(&id).unwrap().unwrap();
        let generation = f.target_generation;
        let response = run(&f, move |runtime| {
            runtime.reencrypt_index_generation_once(&id, generation)
        });
        assert!(response.migrated);
        assert_eq!(
            response.active_handle_replaced,
            matches!(kind, Kind::Active)
        );
        let current = f
            .runtime
            .active_index_for_test(&IndexId::parse("claim-fulltext").unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(!Arc::ptr_eq(&old, &current), matches!(kind, Kind::Active));
        let repeated = f
            .runtime
            .reencrypt_index_generation_once(&IndexId::parse("claim-fulltext").unwrap(), generation)
            .unwrap();
        assert!(!repeated.migrated && repeated.commit_seq.is_none());
        assert_eq!(f.runtime.heads().unwrap().0, response.commit_seq.unwrap());
        drop(current);
        drop(old);
        let reopened = f.reopen();
        assert_eq!(
            reopened.db.commit_seq().unwrap(),
            response.commit_seq.unwrap()
        );
        assert!(reopened.db.metrics().unwrap().ready);
    }
}
