use super::*;
use crate::engine::authority::{
    AuthorityEvidenceVisitor, AuthorityReadSnapshot, EvidencePointRead,
};
use crate::engine::test_tempdir as tempfile;
use cognivium_retention_api::ClaimRetentionDependency;

struct ProofView<'a> {
    inner: &'a dyn AuthorityReadSnapshot,
    tampered: Option<&'a str>,
}
impl AuthorityReadSnapshot for ProofView<'_> {
    fn visit_current_resources(
        &self,
        deadline: Deadline,
        visitor: &mut authority::AuthorityResourceVisitor<'_>,
    ) -> Result<()> {
        self.inner.visit_current_resources(deadline, visitor)
    }
    fn visit_current_claims(
        &self,
        deadline: Deadline,
        visitor: &mut authority::AuthorityClaimVisitor<'_>,
    ) -> Result<()> {
        self.inner.visit_current_claims(deadline, visitor)
    }
    fn projection_source(&self) -> Result<authority::AuthorityProjectionSourceDigest> {
        self.inner.projection_source()
    }
    fn observation(&self, t: &str, id: &str) -> Result<Observation> {
        self.inner.observation(t, id)
    }
    fn evidence(&self, _: &str, _: &str) -> Result<Evidence> {
        panic!("maintenance must not use an unbounded Evidence oracle")
    }
    fn claim(&self, t: &str, id: &str) -> Result<Claim> {
        self.inner.claim(t, id)
    }
    fn resource(&self, t: &str, id: &str) -> Result<ResourceObject> {
        self.inner.resource(t, id)
    }
    fn resource_version(&self, t: &str, id: &str) -> Result<ResourceObject> {
        self.inner.resource_version(t, id)
    }
    fn resources(
        &self,
        t: &str,
        n: usize,
        keep: &mut dyn FnMut(&ResourceObject) -> bool,
    ) -> Result<Vec<ResourceObject>> {
        self.inner.resources(t, n, keep)
    }
    fn claims(&self, t: &str, time: TimestampMillis, n: usize) -> Result<Vec<Claim>> {
        self.inner.claims(t, time, n)
    }
    fn visit_evidence_point_bounded(
        &self,
        tenant: &str,
        id: &str,
        read: &mut EvidencePointRead<'_>,
        visitor: &mut AuthorityEvidenceVisitor<'_>,
    ) -> Result<bool> {
        self.inner
            .visit_evidence_point_bounded(tenant, id, read, &mut |value| {
                if self.tampered == Some(id) {
                    let mut forged = value.clone();
                    forged.content_hash.push('x');
                    visitor(&forged)
                } else {
                    visitor(value)
                }
            })
    }
}

fn fixture() -> (
    tempfile::TempDir,
    Database,
    ArtifactRetentionCandidate,
    Vec<RetentionDependency>,
) {
    let root = tempfile::tempdir().unwrap();
    let db = Database::open(DatabaseConfig::new(root.path())).unwrap();
    let artifact = db
        .upsert_resource(
            "tenant-a",
            "artifact",
            &ResourceWriteRequest {
                id: Some("artifact-a".into()),
                payload: ResourcePayload::Artifact {
                    uri: "urn:artifact-a".into(),
                    content_digest: "sha256:artifact-a0000".into(),
                    mime_type: "text/plain".into(),
                    license: None,
                    retention_class: Some("standard".into()),
                    retention_until: Some(5000),
                    legal_hold: false,
                },
                attributes: Default::default(),
                expected_version: None,
            },
        )
        .unwrap();
    let mut dependencies = Vec::new();
    for i in 0..2 {
        let mut input = crate::engine::tests::input();
        input.subject = format!("subject-{i}");
        input.evidence.artifact_id = Some("artifact-a".into());
        input.evidence.artifact_uri = "urn:artifact-a".into();
        input.evidence.content_hash = "sha256:artifact-a0000".into();
        let committed = db
            .ingest("tenant-a", &format!("knowledge-{i}"), input)
            .unwrap();
        let body = db
            .test_knowledge_record(committed.commit_seq)
            .unwrap()
            .evidence
            .unwrap();
        dependencies.push(RetentionDependency::Claim(ClaimRetentionDependency {
            claim_id: cognivium_types::ResourceId::parse(&committed.claim_ids[0]).unwrap(),
            claim_system_from: CommitSeq(committed.commit_seq),
            evidence_id: cognivium_types::ResourceId::parse(body.id).unwrap(),
            evidence_system_from: CommitSeq(body.commit_seq),
        }));
    }
    dependencies.sort();
    let candidate = ArtifactRetentionCandidate {
        tenant: TenantId::parse("tenant-a").unwrap(),
        artifact_id: cognivium_types::ResourceId::parse("artifact-a").unwrap(),
        artifact_version: 1,
        artifact_system_from: CommitSeq(artifact.commit_seq),
        retention_until: 5000,
        retention_class: "standard".into(),
    };
    (root, db, candidate, dependencies)
}

#[test]
fn worker_checks_every_evidence_binding_when_historical_version_is_cached() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let (root, db, candidate, dependencies) = fixture();
    let head = CommitSeq(3);
    let authority =
        authority::AuthorityRepository::capture_authority(&db.storage, head.0, head.0).unwrap();
    let memory = db.resource_governor.retained_memory();
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    let RetentionDependency::Claim(second) = &dependencies[1] else {
        unreachable!()
    };
    let view = ProofView {
        inner: authority.as_ref(),
        tampered: Some(second.evidence_id.as_str()),
    };
    let mut work = ResourceBudget::new(2, 1024 * 1024, Deadline::after(Duration::from_secs(5)));
    assert!(matches!(
        db.plan_retention_application(
            "tenant-a",
            5000,
            head,
            &candidate,
            &dependencies,
            &view,
            memory,
            &mut work
        ),
        Err(Error::Corruption { .. })
    ));
    assert_eq!(work.remaining_candidates(), 0);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
    assert_eq!(db.state.read().unwrap().commit_seq, 3);
    let mut work = ResourceBudget::new(2, 1024 * 1024, Deadline::after(Duration::from_secs(5)));
    let valid = ProofView {
        inner: authority.as_ref(),
        tampered: None,
    };
    assert_eq!(
        db.plan_retention_application(
            "tenant-a",
            5000,
            head,
            &candidate,
            &dependencies,
            &valid,
            memory,
            &mut work
        )
        .unwrap()
        .unwrap()
        .claims
        .len(),
        2
    );
}

#[test]
fn worker_original_budget_refusal_preserves_wal_and_exact_key_retries_and_reopens() {
    let _physical_workflow = crate::engine::test_native_admission::physical_permit();
    let (root, db, candidate, dependencies) = fixture();
    let head = CommitSeq(3);
    let authority =
        authority::AuthorityRepository::capture_authority(&db.storage, head.0, head.0).unwrap();
    let memory = db.resource_governor.retained_memory();
    let baseline = memory.usage().used;
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    for (blocked, io) in [(false, 0), (true, 1024 * 1024)] {
        let competition = blocked.then(|| memory.reserve(memory.available_bytes()).unwrap());
        let mut work = ResourceBudget::new(2, io, Deadline::after(Duration::from_secs(5)));
        let before = authority::evidence_payload_read_attempts();
        assert!(
            db.plan_retention_application(
                "tenant-a",
                5000,
                head,
                &candidate,
                &dependencies,
                authority.as_ref(),
                memory,
                &mut work
            )
            .is_err()
        );
        assert_eq!(authority::evidence_payload_read_attempts(), before);
        assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
        assert_eq!(db.state.read().unwrap().commit_seq, 3);
        drop(competition);
        assert_eq!(memory.usage().used, baseline);
    }
    let mut work = ResourceBudget::new(2, 1024 * 1024, Deadline::after(Duration::from_secs(5)));
    let application = db
        .plan_retention_application(
            "tenant-a",
            5000,
            head,
            &candidate,
            &dependencies,
            authority.as_ref(),
            memory,
            &mut work,
        )
        .unwrap()
        .unwrap();
    let key = retention_idempotency_key("tenant-a", &candidate, 5000);
    let operation = IntegrationOperation::ApplyArtifactRetention {
        application: Box::new(application),
    };
    let first = db
        .commit_integration(
            "tenant-a",
            &key,
            operation,
            "artifact.retention_reap",
            "artifact.retained",
            "artifact-a",
            2,
        )
        .unwrap();
    assert_eq!(first.commit_seq, 4);
    let wal = claim_lifecycle_tests::wal_bytes(root.path());
    let replay = db.integration_replay("tenant-a", &key).unwrap().unwrap();
    assert_eq!(replay.commit_seq, 4);
    assert!(replay.idempotent_replay);
    assert_eq!(claim_lifecycle_tests::wal_bytes(root.path()), wal);
    drop(authority);
    drop(db);
    let reopened = Database::open(DatabaseConfig::new(root.path())).unwrap();
    assert!(
        reopened
            .integration_replay("tenant-a", &key)
            .unwrap()
            .unwrap()
            .idempotent_replay
    );
    assert_eq!(reopened.verify().unwrap().commit_seq, 4);
    assert!(
        reopened
            .state
            .read()
            .unwrap()
            .knowledge
            .claims
            .values()
            .all(|c| c.status == ClaimStatus::Expired)
    );
}
