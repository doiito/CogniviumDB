use super::*;
use crate::engine::test_tempdir as tempfile;
use crate::model::IntegrationRecord;
use std::sync::atomic::AtomicUsize;

const PLANNING_BYTES: usize = 8 * 1024 * 1024;
type Outcome = std::thread::Result<Result<cognivium_resource_api::ManagedWriteResponse>>;

struct Fixture {
    db: EncryptedDatabase,
    record: IntegrationRecord,
    authority: Arc<QueryIdentityAuthority>,
    _root: tempfile::TempDir,
}
fn fixture() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let authority = QueryIdentityAuthority::trusted_host();
    let oracle = EncryptedDatabase::open(
        encrypted_config(&root.path().join("oracle")),
        encrypted_runtime(),
    )
    .unwrap();
    publish_policy(&oracle);
    let policy_record = oracle.runtime.test_integration_record(1).unwrap();
    capability(&oracle, &authority)
        .upsert(&oracle, "owned-create", &create_request("urn:owned"))
        .unwrap();
    let record = oracle.runtime.test_integration_record(2).unwrap();
    let db = EncryptedDatabase::open(
        encrypted_config(&root.path().join("target")),
        encrypted_runtime(),
    )
    .unwrap();
    // The security chain binds the entire durable policy record, including
    // its original audit timestamp, not only the policy document and head.
    db.runtime
        .test_commit_security_transaction(policy_record)
        .unwrap();
    Fixture {
        db,
        record,
        authority,
        _root: root,
    }
}

#[derive(Debug)]
enum Identity {
    Denied,
    Unwind,
}
impl QueryIdentityVerifier for Identity {
    fn verify(&self, _: Deadline) -> Result<()> {
        match self {
            Self::Denied => Err(Error::Forbidden),
            Self::Unwind => panic!("identity unwind while a Resource candidate is owned"),
        }
    }
}

fn run(f: &Fixture, identity: &dyn QueryIdentityVerifier) -> (Outcome, usize) {
    let cap = capability(&f.db, &f.authority);
    let source = cap.context(&f.db).unwrap();
    let memory = f.db.resources.resource_governor.retained_memory();
    let before = memory.usage().used;
    let planning = memory.child(PLANNING_BYTES);
    let observed = Arc::new(AtomicUsize::new(usize::MAX));
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        f.db.runtime.test_resource_planning_drop(
            f.record.clone(),
            &planning,
            memory,
            observed.clone(),
            identity,
            &source,
            cap.deadline(),
        )
    }));
    assert_eq!(
        planning.usage().used,
        0,
        "planning charge leaked after its candidate"
    );
    // The storage probe itself does not own a planning reservation.
    assert!(
        memory.usage().used < before + PLANNING_BYTES,
        "parent planning charge leaked"
    );
    (outcome, observed.load(Ordering::SeqCst))
}

#[test]
fn resource_owned_planning_rejection_keeps_charge_until_original_candidate_drop_and_allows_retry() {
    let f = fixture();
    let (outcome, observed) = run(&f, &Identity::Denied);
    let result = outcome.unwrap();
    assert!(matches!(result, Err(Error::Forbidden)), "{result:?}");
    let metrics = f.db.metrics().unwrap();
    assert_eq!(
        (metrics.wal_head, metrics.storage_head, metrics.state_head),
        (1, 1, 1)
    );
    assert!(!metrics.storage.prepared_write_pending);
    assert_eq!(
        observed, PLANNING_BYTES,
        "original live candidate was already refunded"
    );
    let cap = capability(&f.db, &f.authority);
    assert_eq!(
        cap.upsert(&f.db, "owned-create", &create_request("urn:owned"))
            .unwrap()
            .commit_seq,
        2
    );
}

#[test]
fn resource_owned_planning_identity_unwind_keeps_charge_until_original_candidate_drop() {
    let f = fixture();
    let (outcome, observed) = run(&f, &Identity::Unwind);
    assert!(
        outcome.is_err(),
        "identity did not run: {:?}",
        outcome.as_ref().ok()
    );
    assert_eq!(observed, PLANNING_BYTES, "unwind refunded a live candidate");
    // The caller unwound through the original transaction guard; its existing
    // poisoned-owner behavior is preserved, rather than hidden by the probe.
    assert!(f.db.metrics().is_err());
}

#[test]
fn resource_owned_planning_success_hands_original_storage_candidate_to_publish_before_refund() {
    let f = fixture();
    let cap = capability(&f.db, &f.authority);
    let (outcome, observed) = run(&f, &cap);
    assert_eq!(outcome.unwrap().unwrap().commit_seq, 2);
    assert_eq!(observed, PLANNING_BYTES);
    assert!(!f.db.metrics().unwrap().storage.prepared_write_pending);
    assert!(
        cap.upsert(&f.db, "owned-create", &create_request("urn:owned"))
            .unwrap()
            .idempotent_replay
    );
}
