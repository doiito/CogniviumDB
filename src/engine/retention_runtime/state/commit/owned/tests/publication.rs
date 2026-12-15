//! Faults wrap the actual prepared target ticket, preserving its lease/fees.
use super::*;
use std::sync::{
    Weak,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Debug, Clone, Copy)]
enum Fault {
    Error,
    Unwind,
    WrongReceipt,
    Fence,
}

#[derive(Debug)]
struct Publication {
    original: Box<dyn RetentionDeltaPublication>,
    runtime: Weak<ActiveRetentionRuntime>,
    entered: Arc<AtomicUsize>,
    fault: Fault,
}

impl RetentionDeltaPublication for Publication {
    fn expected_previous(&self) -> CommitSeq {
        self.original.expected_previous()
    }
    fn commit_seq(&self) -> CommitSeq {
        self.original.commit_seq()
    }
    fn lineage(&self) -> RetentionDeltaLineage {
        self.original.lineage()
    }
    fn publish(self: Box<Self>) -> cognivium_common::Result<CommitSeq> {
        let Self {
            original,
            runtime,
            entered,
            fault,
        } = *self;
        let runtime = runtime.upgrade().unwrap();
        // Fail immediately if the implementation encloses this callback in a
        // write guard, then exercise actual metadata reentry without a timeout.
        assert!(
            runtime.state.try_read().is_ok(),
            "SPI callback holds Runtime write lock"
        );
        assert_eq!(
            runtime.snapshot().unwrap().phase,
            super::super::super::super::RetentionRuntimePhase::Active
        );
        entered.fetch_add(1, Ordering::SeqCst);
        match fault {
            Fault::Error => Err(cognivium_common::StableError::new(
                "TEST_PUBLICATION_ERROR",
                "actual publication callback refused",
            )),
            Fault::Unwind => panic!("actual post-durable publication callback unwind"),
            Fault::WrongReceipt => original.publish().map(|seq| CommitSeq(seq.0 + 1)),
            Fault::Fence => {
                runtime
                    .fence(&commit_error("fenced during actual publication callback"))
                    .unwrap();
                original.publish()
            }
        }
    }
}

fn assert_fenced(runtime: &ActiveRetentionRuntime, old_head: u64) {
    let status = runtime.snapshot().unwrap();
    assert_eq!(
        status.phase,
        super::super::super::super::RetentionRuntimePhase::Fenced
    );
    assert_eq!(status.durable_head, Some(old_head));
    assert!(runtime.state.read().unwrap().commit.is_none());
}

pub(super) fn verify_missing_and_publication_failures(db: &Database) {
    struct MissingAuthority<'a>(&'a cognivium_storage_local::LocalStorage);
    impl AuthorityRepository for MissingAuthority<'_> {
        fn capture_authority(
            &self,
            current: u64,
            _: u64,
        ) -> Result<Box<dyn AuthorityReadSnapshot>> {
            // A real historical authority snapshot lacks the new resource.
            self.0.capture_authority(current, 0)
        }
    }
    let instance = runtime(db);
    let record = next_record(db, "owned-missing-after");
    let admitted = prepare(&instance, db, &record, None).unwrap();
    let provider = instance
        .active_provider_at(CommitSeq(record.commit_seq() - 1))
        .unwrap();
    let old_lineage = provider.delta_target().lineage().unwrap();
    publish(db, &record);
    let certified = certify(
        admitted.into_durable(&record).unwrap(),
        db,
        record.commit_seq(),
    );
    assert!(certified.finish(&MissingAuthority(&db.storage)).is_err());
    assert_fenced(&instance, record.commit_seq() - 1);
    assert_eq!(provider.delta_target().lineage().unwrap(), old_lineage);

    for fault in [
        Fault::Error,
        Fault::Unwind,
        Fault::WrongReceipt,
        Fault::Fence,
    ] {
        let instance = runtime(db);
        let record = next_record(db, &format!("owned-publication-{fault:?}"));
        let admitted = prepare(&instance, db, &record, None).unwrap();
        let provider = instance
            .active_provider_at(CommitSeq(record.commit_seq() - 1))
            .unwrap();
        let old_lineage = provider.delta_target().lineage().unwrap();
        let entered = Arc::new(AtomicUsize::new(0));
        {
            let mut state = instance.state.write().unwrap();
            let prepared = state.commit.as_mut().unwrap().prepared.as_mut().unwrap();
            let publication = prepared.publication.get_mut().unwrap();
            *publication = Some(Box::new(Publication {
                original: publication.take().unwrap(),
                runtime: Arc::downgrade(&instance),
                entered: entered.clone(),
                fault,
            }));
        }
        publish(db, &record);
        let certified = certify(
            admitted.into_durable(&record).unwrap(),
            db,
            record.commit_seq(),
        );
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            certified.finish(&db.storage)
        }));
        if matches!(fault, Fault::Unwind) {
            assert!(outcome.is_err());
        } else {
            assert!(outcome.unwrap().is_err());
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1);
        assert_fenced(&instance, record.commit_seq() - 1);
        if matches!(fault, Fault::Error | Fault::Unwind) {
            assert_eq!(provider.delta_target().lineage().unwrap(), old_lineage);
        } else {
            // A provider which already published cannot be rewound. It must
            // remain fenced, with no false advancement of Runtime metadata.
            assert_ne!(provider.delta_target().lineage().unwrap(), old_lineage);
            assert_eq!(provider.watermark().delta_seq.0, record.commit_seq());
        }
    }
}
