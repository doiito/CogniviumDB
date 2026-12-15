//! Actual production producers, with original clocks and valid predecessors.
use super::*;
use crate::engine::encrypted_index_commit::CommitFault;

pub(super) const EPOCH: i64 = 1_700_000_900_000;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine::encrypted_database) enum Kind {
    Claim,
    Supersede,
    Batch,
    FullBatch,
    Open,
    Reopen,
    Resolve,
    ExpiryReview,
    ExpiryRejected,
    ReaperReview,
    ReaperRejected,
}
impl Kind {
    pub(in crate::engine::encrypted_database) const ALL: [Self; 11] = [
        Self::Claim,
        Self::Supersede,
        Self::Batch,
        Self::FullBatch,
        Self::Open,
        Self::Reopen,
        Self::Resolve,
        Self::ExpiryReview,
        Self::ExpiryRejected,
        Self::ReaperReview,
        Self::ReaperRejected,
    ];
}
#[derive(Clone)]
pub(in crate::engine::encrypted_database) enum Case {
    Claim(String, ClaimTransitionRequest),
    Batch(ClaimBatchTransitionRequest),
    Open(OpenContradictionRequest),
    Resolve(String, ResolveContradictionRequest),
    Expiry(Vec<ObservationExpiryTransition>),
    Reaper(ObservationQuarantineReapRequest),
}
impl Case {
    pub(in crate::engine::encrypted_database) fn execute(
        &self,
        db: &EncryptedDatabase,
        key: &str,
    ) -> Result<(u64, bool)> {
        self.execute_fault(db, key, CommitFault::None)
    }
    pub(super) fn execute_fault(
        &self,
        db: &EncryptedDatabase,
        key: &str,
        fault: CommitFault,
    ) -> Result<(u64, bool)> {
        let _clock = matches!(self, Self::Expiry(_) | Self::Reaper(_))
            .then(|| crate::engine::test_clock::ClockGuard::install(EPOCH + 1_000));
        let response = match self {
            Self::Claim(id, request) if fault == CommitFault::None => {
                db.transition_claim("tenant-a", id, key, request)
            }
            Self::Claim(id, request) => db
                .runtime
                .transition_claim_using("tenant-a", id, key, request, fault),
            Self::Batch(request) if fault == CommitFault::None => {
                db.transition_claims_batch("tenant-a", key, request)
            }
            Self::Batch(request) => db
                .runtime
                .transition_claims_batch_using("tenant-a", key, request, fault),
            Self::Open(request) if fault == CommitFault::None => {
                db.open_contradiction("tenant-a", key, request)
            }
            Self::Open(request) => db
                .runtime
                .open_contradiction_using("tenant-a", key, request, fault),
            Self::Resolve(id, request) if fault == CommitFault::None => {
                db.resolve_contradiction("tenant-a", id, key, request)
            }
            Self::Resolve(id, request) => db
                .runtime
                .resolve_contradiction_using("tenant-a", id, key, request, fault),
            Self::Expiry(transitions) if fault == CommitFault::None => db
                .runtime
                .expire_observation_batch("tenant-a", EPOCH + 1_000, transitions),
            Self::Expiry(transitions) => db.runtime.expire_observation_batch_using(
                "tenant-a",
                EPOCH + 1_000,
                transitions,
                fault,
            ),
            Self::Reaper(request) => {
                let result = if fault == CommitFault::None {
                    db.runtime.reap_expired_observations("tenant-a", request)
                } else {
                    db.runtime
                        .reap_expired_observations_using("tenant-a", request, fault)
                }?;
                // Reaper repetition is the original empty no-op, rather than a
                // synthetic cached response or another committed empty batch.
                return Ok((
                    result.last_commit_seq.unwrap_or(db.commit_seq()?),
                    result.last_commit_seq.is_none(),
                ));
            }
        }?;
        Ok((response.commit_seq, response.idempotent_replay))
    }

    pub(super) fn setup(f: &Fixture, kind: Kind) -> Self {
        Self::setup_database(&f.db, &f.claim_id, 1, kind)
    }

    pub(in crate::engine::encrypted_database) fn setup_database(
        db: &EncryptedDatabase,
        claim_id: &str,
        original_from: u64,
        kind: Kind,
    ) -> Self {
        match kind {
            Kind::Claim | Kind::Supersede => {
                let replacement = (kind == Kind::Supersede).then(|| {
                    let mut input = crate::engine::tests::input();
                    input.text = "replacement governed Claim ".repeat(128);
                    db.ingest("tenant-a", "replacement", input)
                        .unwrap()
                        .claim_ids[0]
                        .clone()
                });
                Self::Claim(
                    claim_id.to_owned(),
                    ClaimTransitionRequest {
                        expected_system_from: original_from,
                        new_status: if replacement.is_some() {
                            ClaimStatus::Superseded
                        } else {
                            ClaimStatus::Contested
                        },
                        superseded_by: replacement,
                        actor: "governance-admin".into(),
                        reason: "original governed transition İ".repeat(64),
                    },
                )
            }
            Kind::Batch | Kind::FullBatch => {
                let count = if kind == Kind::FullBatch { 64 } else { 1 };
                let mut items = vec![ClaimBatchTransitionItem {
                    claim_id: claim_id.to_owned(),
                    expected_system_from: original_from,
                }];
                for i in 1..count {
                    let mut input = crate::engine::tests::input();
                    input.subject = format!("entity:governance-batch:{i}");
                    input.text = "batch governed Claim ".repeat(128);
                    let created = db.ingest("tenant-a", &format!("batch-{i}"), input).unwrap();
                    items.push(ClaimBatchTransitionItem {
                        claim_id: created.claim_ids[0].clone(),
                        expected_system_from: created.commit_seq,
                    });
                }
                items.reverse();
                Self::Batch(ClaimBatchTransitionRequest {
                    items,
                    new_status: ClaimStatus::Rejected,
                    actor: "reviewer".into(),
                    reason: "retracted İ".repeat(128),
                })
            }
            Kind::Open | Kind::Reopen | Kind::Resolve => {
                let mut request = open_request(db);
                if kind == Kind::Open {
                    return Self::Open(request);
                }
                let opened = db
                    .open_contradiction("tenant-a", "source-open", &request)
                    .unwrap();
                let resolved = resolution(
                    db,
                    opened.resource_id.clone(),
                    opened.commit_seq,
                    &request.claims,
                );
                if kind == Kind::Resolve {
                    return Self::Resolve(opened.resource_id, resolved);
                }
                let result = db
                    .resolve_contradiction(
                        "tenant-a",
                        &opened.resource_id,
                        "source-resolve",
                        &resolved,
                    )
                    .unwrap();
                for claim in &mut request.claims {
                    claim.expected_system_from = result.commit_seq;
                }
                request.expected_relation_system_from = Some(result.commit_seq);
                request.reason = "reopen actual previous relation".into();
                // Keep the old resolved relation much larger than this request.
                Self::Open(request)
            }
            Kind::ExpiryReview
            | Kind::ExpiryRejected
            | Kind::ReaperReview
            | Kind::ReaperRejected => {
                let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH);
                let rejected = matches!(kind, Kind::ExpiryRejected | Kind::ReaperRejected);
                let mut input = crate::engine::tests::input();
                input.confidence = if rejected { 0.95 } else { 0.7 };
                if rejected {
                    input.valid_to = Some(0);
                }
                input.text = "expiry governed Observation ".repeat(128);
                let created = db.ingest("tenant-a", "quarantine-source", input).unwrap();
                let status = if rejected {
                    ObservationStatus::Rejected
                } else {
                    ObservationStatus::ReviewRequired
                };
                assert_eq!(created.status, status);
                if matches!(kind, Kind::ReaperReview | Kind::ReaperRejected) {
                    Self::Reaper(ObservationQuarantineReapRequest {
                        cutoff: Some(EPOCH + 1_000),
                        max_items: 1,
                        ..Default::default()
                    })
                } else {
                    Self::Expiry(vec![ObservationExpiryTransition {
                        observation_id: created.external_observation_id,
                        expected_commit_seq: created.commit_seq,
                        expected_status: status,
                        expected_expires_at: EPOCH + 1_000,
                        expected_policy_version: 1,
                    }])
                }
            }
        }
    }
}

fn open_request(db: &EncryptedDatabase) -> OpenContradictionRequest {
    let claims = ["online", "offline"].map(|value| {
        let mut input = crate::engine::tests::input();
        input.predicate = "governed-state".into();
        input.object = TypedValue::String(value.into());
        input.evidence.artifact_uri = format!("urn:governance:{value}");
        input.evidence.content_hash = format!("sha256:governance:{value}");
        input.text = format!("independent {value} ").repeat(128);
        let created = db.ingest("tenant-a", value, input).unwrap();
        db.claim_governance("tenant-a", &created.claim_ids[0])
            .unwrap()
    });
    let mut links = Vec::new();
    for i in 0..2 {
        links.push(ContradictionEvidenceLink {
            claim_id: claims[i].claim_id.clone(),
            evidence_id: claims[i].evidence_ids[0].clone(),
            polarity: ContradictionEvidencePolarity::Support,
        });
        links.push(ContradictionEvidenceLink {
            claim_id: claims[i].claim_id.clone(),
            evidence_id: claims[1 - i].evidence_ids[0].clone(),
            polarity: ContradictionEvidencePolarity::Refute,
        });
    }
    OpenContradictionRequest {
        claims: claims.map(|claim| ContradictionClaimRef {
            claim_id: claim.claim_id,
            expected_system_from: claim.system_from,
        }),
        evidence_links: links,
        expected_relation_system_from: None,
        actor: "reviewer".into(),
        reason_code: "VALUE_CONFLICT".into(),
        reason: "r".repeat(4096),
    }
}

fn resolution(
    db: &EncryptedDatabase,
    id: String,
    seq: u64,
    claims: &[ContradictionClaimRef; 2],
) -> ResolveContradictionRequest {
    let current = (*claims).clone().map(|claim| {
        let current = db.claim_governance("tenant-a", &claim.claim_id).unwrap();
        ContradictionClaimRef {
            claim_id: current.claim_id,
            expected_system_from: current.system_from,
        }
    });
    let relation = db.contradiction_relation("tenant-a", &id, None).unwrap();
    assert_eq!(relation.system_from, seq);
    ResolveContradictionRequest {
        claims: current,
        expected_relation_system_from: seq,
        resolution: ContradictionResolution {
            kind: ContradictionResolutionKind::ContextDependent,
            dominant_claim_id: None,
            resolver: ContradictionResolver {
                kind: ContradictionResolverKind::Reviewer,
                id: "reviewer".into(),
                version: None,
            },
            reason_code: "CONTEXT_SPLIT".into(),
            reason: "s".repeat(4096),
        },
    }
}
