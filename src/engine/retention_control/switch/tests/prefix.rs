use super::*;
use crate::engine::authority::{AuthorityReadSnapshot, AuthorityRepository};
use crate::engine::retention_projection::catch_up::{
    RetentionCatchUpConfig, catch_up_retention_delta,
};
use cognivium_common::SharedMemoryBudget;
use std::sync::atomic::{AtomicUsize, Ordering};

struct CountingRepository<'a> {
    inner: &'a dyn AuthorityRepository,
    calls: AtomicUsize,
    fail: bool,
}
impl AuthorityRepository for CountingRepository<'_> {
    fn capture_authority(
        &self,
        head: u64,
        requested: u64,
    ) -> Result<Box<dyn AuthorityReadSnapshot>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.fail {
            return Err(Error::Conflict("injected authority capture failure".into()));
        }
        self.inner.capture_authority(head, requested)
    }
}
fn repository(db: &Database) -> CountingRepository<'_> {
    CountingRepository {
        inner: &db.storage,
        calls: AtomicUsize::new(0),
        fail: false,
    }
}

#[test]
fn cold_repeat_reexamines_proven_history_but_sealed_same_head_reads_nothing() {
    let (_root, db) = fixture();
    let manage = scope();
    let mut session = pending(&db, &manage, "proof", request(1, None));
    session.prepare().unwrap();
    let memory = db.retention_runtime.factory_registry().memory();
    let candidate = session.candidate.as_mut().unwrap();
    let mut cold_work = ResourceBudget::new(1000, 0, session.budget.deadline());
    let old = catch_up_retention_delta(
        &db.storage,
        candidate.provider.delta_target(),
        memory,
        &candidate
            .catalog_record
            .artifact
            .as_ref()
            .unwrap()
            .authority,
        candidate.durable_head,
        RetentionCatchUpConfig {
            maximum_commits: 100,
            maximum_mutations_per_commit: 256,
            durable_record_batch_rows: 256,
        },
        cold_work.deadline(),
        &mut cold_work,
    )
    .unwrap();
    assert_eq!(old.examined_commits, 2);
    assert_eq!(old.applied_commits, 0);
    assert!(cold_work.remaining_candidates() < 1000);
    let repo = repository(&db);
    let before = (
        session.budget.remaining_candidates(),
        session.budget.remaining_io_bytes(),
    );
    candidate
        .advance(&repo, memory, CommitSeq(3), 64, &mut session.budget)
        .unwrap();
    assert_eq!(repo.calls.load(Ordering::Relaxed), 0);
    assert_eq!(
        (
            session.budget.remaining_candidates(),
            session.budget.remaining_io_bytes()
        ),
        before
    );
}

#[test]
fn one_suffix_commit_does_not_revisit_long_verified_prefix() {
    let (_root, db) = fixture();
    for ordinal in 0..32 {
        let id = format!("prefix-{ordinal}");
        db.upsert_resource("tenant", &id, &resource(&id)).unwrap();
    }
    let manage = scope();
    let mut session = pending(&db, &manage, "proof", request(1, None));
    session.prepare().unwrap();
    let candidate = session.candidate.as_mut().unwrap();
    assert_eq!(candidate.catch_up.examined_commits, 34);
    db.upsert_resource("tenant", "suffix", &resource("suffix"))
        .unwrap();
    let repo = repository(&db);
    let before = session.budget.remaining_candidates();
    candidate
        .advance(
            &repo,
            db.retention_runtime.factory_registry().memory(),
            CommitSeq(36),
            1,
            &mut session.budget,
        )
        .unwrap();
    assert_eq!(candidate.catch_up.examined_commits, 35);
    assert_eq!(repo.calls.load(Ordering::Relaxed), 4);
    assert_eq!(before - session.budget.remaining_candidates(), 2); // one commit + one Schedule mutation
    assert_eq!(candidate.provider.watermark().delta_seq, CommitSeq(36));
}

#[test]
fn foreign_parent_and_identity_reject_before_authority_io_and_consume_proof() {
    for foreign_parent in [true, false] {
        let (_root, db) = fixture();
        let manage = scope();
        let mut session = pending(&db, &manage, "proof", request(1, None));
        session.prepare().unwrap();
        let candidate = session.candidate.as_mut().unwrap();
        let foreign = SharedMemoryBudget::new(1024 * 1024 * 1024);
        let memory = db.retention_runtime.factory_registry().memory();
        if !foreign_parent {
            candidate.catalog_record.provider_config.push(0);
        }
        let repo = repository(&db);
        assert!(
            candidate
                .advance(
                    &repo,
                    if foreign_parent { &foreign } else { memory },
                    CommitSeq(3),
                    64,
                    &mut session.budget
                )
                .is_err()
        );
        assert_eq!(repo.calls.load(Ordering::Relaxed), 0);
        assert!(
            candidate
                .advance(&repo, memory, CommitSeq(3), 64, &mut session.budget)
                .is_err()
        );
        assert_eq!(repo.calls.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn another_verified_instance_cannot_adopt_identical_artifact_proof() {
    let (_root, db) = fixture();
    let manage = scope();
    let mut session = pending(&db, &manage, "proof", request(1, None));
    session.prepare().unwrap();
    let mut other_budget =
        ResourceBudget::new(1_000_000, 1024 * 1024 * 1024, session.budget.deadline());
    let other = open_candidate(
        RetentionCandidateRequest {
            record: &session.record,
            expected: RetentionOpenState::Ready,
            durable_head: session.head,
            config: db.config.retention_runtime,
        },
        &db.artifact_store,
        &db.storage,
        db.retention_runtime.factory_registry(),
        &mut other_budget,
    )
    .unwrap();
    let candidate = session.candidate.as_mut().unwrap();
    candidate.provider = other.provider.clone();
    let repo = repository(&db);
    assert!(
        candidate
            .advance(
                &repo,
                db.retention_runtime.factory_registry().memory(),
                CommitSeq(3),
                64,
                &mut session.budget
            )
            .is_err()
    );
    assert_eq!(repo.calls.load(Ordering::Relaxed), 0);
}

#[test]
fn refilled_ledger_extended_deadline_and_reversed_head_reject_without_io() {
    for mode in ["work", "io", "deadline", "head"] {
        let (_root, db) = fixture();
        let manage = scope();
        let mut session = pending(&db, &manage, "proof", request(1, None));
        session.prepare().unwrap();
        let original = &session.budget;
        let mut supplied = ResourceBudget::new(
            original.remaining_candidates() + usize::from(mode == "work"),
            original.remaining_io_bytes() + u64::from(mode == "io"),
            if mode == "deadline" {
                Deadline::unbounded()
            } else {
                original.deadline()
            },
        );
        let repo = repository(&db);
        assert!(
            session
                .candidate
                .as_mut()
                .unwrap()
                .advance(
                    &repo,
                    db.retention_runtime.factory_registry().memory(),
                    CommitSeq(if mode == "head" { 2 } else { 3 }),
                    64,
                    &mut supplied
                )
                .is_err(),
            "{mode}"
        );
        assert_eq!(repo.calls.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn failed_authority_read_invalidates_candidate_proof_and_releases_owned_memory() {
    let (_root, db) = fixture();
    let manage = scope();
    let memory = db.retention_runtime.factory_registry().memory();
    let baseline = memory.usage().used;
    let mut session = pending(&db, &manage, "proof", request(1, None));
    session.prepare().unwrap();
    db.upsert_resource("tenant", "suffix", &resource("suffix"))
        .unwrap();
    let repo = CountingRepository {
        fail: true,
        ..repository(&db)
    };
    let candidate = session.candidate.as_mut().unwrap();
    assert!(
        candidate
            .advance(&repo, memory, CommitSeq(4), 64, &mut session.budget)
            .is_err()
    );
    assert_eq!(repo.calls.load(Ordering::Relaxed), 1);
    assert!(
        candidate
            .advance(&repo, memory, CommitSeq(4), 64, &mut session.budget)
            .is_err()
    );
    assert_eq!(repo.calls.load(Ordering::Relaxed), 1);
    drop(session);
    // The later durable write owns resident storage memory; compare against a
    // new attempt's release rather than pretending all DB memory is scratch.
    assert!(memory.usage().used >= baseline);
    assert_eq!(db.retention_read_memory.usage().used, 0);
    let after_business = memory.usage().used;
    let mut next = pending(&db, &manage, "another-proof", request(1, None));
    next.prepare().unwrap();
    drop(next);
    assert_eq!(memory.usage().used, after_business);
    activate(&db, "after-failure", 1, None);
}

#[test]
fn prospective_report_digest_and_lineage_include_the_exact_actual_control_record() {
    use crate::engine::integration_participant::IntegrationCommitParticipant;
    use crate::model::{DurableRecord, IntegrationOperation};
    use cognivium_retention_catalog::RetentionActivation;
    use cognivium_types::Generation;

    struct ReportParticipant<'a> {
        candidate: &'a mut Option<OpenedRetentionCandidate>,
        budget: &'a mut ResourceBudget,
        retired: &'a mut Option<RetiredRetentionHandle>,
    }
    impl IntegrationCommitParticipant for ReportParticipant<'_> {
        fn prepare(&mut self, db: &Database, record: &DurableRecord) -> Result<()> {
            let previous = record.commit_seq() - 1;
            let mut source =
                AuthorityRepository::capture_authority(&db.storage, previous, previous)?
                    .projection_source()?;
            source.append_record(record)?;
            let candidate = self.candidate.as_mut().unwrap();
            candidate.prepare_switch(
                record,
                db.retention_runtime.factory_registry().memory(),
                self.budget,
            )?;
            assert_eq!(
                candidate.catch_up.authority_source_digest,
                cognivium_common::Digest::from_blake3_bytes(source.digest())
            );
            assert_eq!(candidate.catch_up.delta_seq, CommitSeq(record.commit_seq()));
            assert_eq!(
                candidate.catch_up.delta_lineage_digest,
                candidate
                    .provider
                    .delta_target()
                    .lineage()
                    .unwrap()
                    .digest()
            );
            Ok(())
        }
        fn synchronize(&mut self, db: &Database, record: &DurableRecord) -> Result<()> {
            let candidate = self.candidate.take().unwrap();
            let actual = AuthorityRepository::capture_authority(
                &db.storage,
                record.commit_seq(),
                record.commit_seq(),
            )?
            .projection_source()?;
            assert_eq!(
                candidate.catch_up.authority_source_digest,
                cognivium_common::Digest::from_blake3_bytes(actual.digest())
            );
            let active = db
                .state
                .read()
                .unwrap()
                .catalog
                .retention_catalog
                .active()
                .unwrap()
                .unwrap();
            let certified = candidate.certify_switch(active, &db.storage)?;
            *self.retired = Some(db.retention_runtime.install_switched(certified, None)?);
            Ok(())
        }
    }
    let (_root, db) = fixture();
    let manage = scope();
    let mut session = pending(&db, &manage, "report", request(1, None));
    session.prepare().unwrap();
    {
        let _guard = db.try_lock_commit().unwrap();
        let deadline = session.budget.deadline();
        let mut participant = ReportParticipant {
            candidate: &mut session.candidate,
            budget: &mut session.budget,
            retired: &mut session.retired,
        };
        db.commit_integration_with_participant(
            "system",
            "report",
            IntegrationOperation::ActivateRetentionGeneration {
                activation: RetentionActivation {
                    previous: None,
                    current: Generation(1),
                    commit_seq: CommitSeq(4),
                    verified_through: CommitSeq(4),
                },
            },
            "retention.generation.activate",
            "retention.generation.activated",
            &super::super::super::write::aggregate(1),
            1,
            "switch-admin",
            Some(session.digest.clone()),
            Some(deadline),
            Some(&mut participant),
        )
        .unwrap();
    }
    assert_eq!(db.metrics().unwrap().commit_seq, 4);
    assert!(db.is_ready());
    assert_eq!(due(&db), ["original"]);
    drop(session);
    assert_eq!(db.retention_read_memory.usage().used, 0);
}
