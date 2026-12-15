use super::*;

#[derive(Debug)]
struct Refuse {
    at: usize,
    calls: AtomicUsize,
}
impl crate::QueryIdentityVerifier for Refuse {
    fn verify(&self, _: Deadline) -> Result<()> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == self.at {
            Err(Error::Forbidden)
        } else {
            Ok(())
        }
    }
}

#[test]
fn public_switch_refusals_authorize_before_response_fee_and_final_refusal_refunds_same_key_retry() {
    let _physical = physical();
    let f = Fixture::new(true, None, false);
    first_activation::prepare(&f);
    for (req, rollback, key) in operations() {
        if req.generation == 2 {
            second_ready(&f);
        }
        let head = f.db.commit_seq().unwrap();
        let io = f.db.resources.resource_governor.device_io();
        let before = io.snapshot().unwrap();
        for (tenant, key) in [("tenant", key), ("system", " ")] {
            assert!(
                f.db.switch_retention_generation_verified(
                    tenant,
                    key,
                    &req,
                    &scope(),
                    Deadline::unbounded(),
                    rollback,
                    None
                )
                .is_err()
            );
        }
        let mut invalid = req;
        invalid.limits.maximum_metadata_operations = 0;
        assert!(call(&f.db, key, &invalid, rollback).is_err());
        let mut stale = req;
        stale.expected_active = Some(99);
        assert!(call(&f.db, key, &stale, rollback).is_err());
        assert!(
            f.db.switch_retention_generation_verified(
                "system",
                key,
                &req,
                &scope(),
                Deadline::after(std::time::Duration::ZERO),
                rollback,
                None
            )
            .is_err()
        );
        assert_eq!(io.snapshot().unwrap(), before);
        let memory = f.db.resources.retention_control_memory.clone();
        let held = memory.reserve(memory.available_bytes()).unwrap();
        let denied = Refuse {
            at: 0,
            calls: AtomicUsize::new(0),
        };
        assert!(matches!(
            f.db.switch_retention_generation_verified(
                "system",
                key,
                &req,
                &scope(),
                Deadline::unbounded(),
                rollback,
                Some(&denied)
            ),
            Err(Error::Forbidden)
        ));
        assert_eq!(denied.calls.load(Ordering::Relaxed), 1);
        assert_eq!(io.snapshot().unwrap(), before);
        drop(held);
        let denied = Refuse {
            at: 1,
            calls: AtomicUsize::new(0),
        };
        assert!(matches!(
            f.db.switch_retention_generation_verified(
                "system",
                key,
                &req,
                &scope(),
                Deadline::unbounded(),
                rollback,
                Some(&denied)
            ),
            Err(Error::Forbidden)
        ));
        assert_eq!(
            denied.calls.load(Ordering::Relaxed),
            2,
            "only original initial and final checks"
        );
        assert_eq!(f.db.commit_seq().unwrap(), head);
        f.db.ready().unwrap();
        if let Some(runtime) = f.db.runtime.test_retention_original_runtime().unwrap() {
            assert!(runtime.test_switch_slot().is_none());
        }
        assert_eq!(memory.usage().used, 0);
        assert_eq!(f.db.metrics().unwrap().transaction_memory.used, 0);
        assert_eq!(
            call(&f.db, key, &req, rollback).unwrap().view().commit_seq,
            head + 1
        );
        assert_eq!(memory.usage().used, 0);
    }
    let head = f.db.commit_seq().unwrap();
    drop(f.db);
    let db = EncryptedDatabase::open(f.config.clone(), f.runtime.clone()).unwrap();
    db.ready().unwrap();
    assert_eq!(db.commit_seq().unwrap(), head);
    for (req, rollback, key) in operations() {
        assert!(
            call(&db, key, &req, rollback)
                .unwrap()
                .view()
                .idempotent_replay
        );
    }
}
