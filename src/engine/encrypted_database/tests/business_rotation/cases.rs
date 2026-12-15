//! Each case invokes its own real production API with valid predecessors.
use super::*;
use crate::model::{
    ExecutionReceiptWriteRequest, MemoryConsolidationMode, MemoryConsolidationRequest,
    MemoryFeedbackActorKind, MemoryFeedbackAdjudicationRequest, MemoryFeedbackDisposition,
    MemoryFeedbackSignal, MemoryFeedbackTarget, MemoryFeedbackWriteRequest, MemoryTtlReapRequest,
    MemoryVersionRef, ProvenanceWriteRequest,
};

pub(super) const EPOCH: i64 = 1_700_000_900_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::engine::encrypted_database) enum Kind {
    Create,
    Update,
    Delete,
    Feedback,
    Adjudication,
    Consolidation,
    Ttl,
    EmptyTtl,
    Provenance,
    Execution,
}
impl Kind {
    pub(in crate::engine::encrypted_database) const ALL: [Self; 10] = [
        Self::Create,
        Self::Update,
        Self::Delete,
        Self::Feedback,
        Self::Adjudication,
        Self::Consolidation,
        Self::Ttl,
        Self::EmptyTtl,
        Self::Provenance,
        Self::Execution,
    ];
}

#[derive(Clone)]
pub(in crate::engine::encrypted_database) enum Case {
    Memory(MemoryWriteRequest),
    Delete,
    Feedback(MemoryFeedbackWriteRequest),
    Adjudication(String, MemoryFeedbackAdjudicationRequest),
    Consolidation(MemoryConsolidationRequest),
    Ttl(MemoryTtlReapRequest),
    Provenance(ProvenanceWriteRequest),
    Execution(ExecutionReceiptWriteRequest),
}

fn actor() -> MemoryFeedbackPrincipal {
    MemoryFeedbackPrincipal::authenticated("rotation-feedback-actor", 3, [51; 32]).unwrap()
}
fn manager() -> MemoryFeedbackPrincipal {
    MemoryFeedbackPrincipal::reviewed("rotation-manager", 4, [52; 32]).unwrap()
}
fn feedback() -> MemoryFeedbackWriteRequest {
    MemoryFeedbackWriteRequest {
        target: MemoryFeedbackTarget::Memory {
            memory_id: "rotation-memory".into(),
            version: 1,
        },
        actor_kind: MemoryFeedbackActorKind::User,
        signal: MemoryFeedbackSignal::Helpful,
        reason: "independent rotation feedback".into(),
        evidence_ids: Vec::new(),
        execution_receipt_id: None,
    }
}
fn provenance() -> ProvenanceWriteRequest {
    ProvenanceWriteRequest {
        id: Some("rotation-provenance".into()),
        kind: "tool".into(),
        external_id: "external-rotation".into(),
        version: "1".into(),
        digest: "sha256:12345678".into(),
        uri: Some("urn:rotation:provenance".into()),
        producer_system: "rotation-runtime".into(),
    }
}

impl Case {
    pub(super) fn execute_fault(
        &self,
        db: &EncryptedDatabase,
        key: &str,
        fault: crate::engine::encrypted_index_commit::CommitFault,
    ) -> Result<(u64, bool)> {
        let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH + 1_000);
        let response = match self {
            Self::Memory(request) => db
                .runtime
                .upsert_memory_with_fault("tenant-a", key, request, fault),
            Self::Delete => db.runtime.delete_memory_with_fault(
                "tenant-a",
                "rotation-memory",
                key,
                &DeleteRequest {
                    expected_version: 1,
                    reason: "rotation deletion".into(),
                },
                fault,
            ),
            Self::Feedback(request) => db.runtime.record_memory_feedback_with_fault(
                "tenant-a",
                key,
                request,
                &actor(),
                fault,
            ),
            Self::Adjudication(id, request) => db.runtime.adjudicate_memory_feedback_with_fault(
                "tenant-a",
                key,
                id,
                request,
                &manager(),
                fault,
            ),
            Self::Consolidation(request) => db.runtime.consolidate_memory_with_fault(
                "tenant-a",
                key,
                request,
                &manager(),
                fault,
            ),
            Self::Ttl(request) => {
                return db
                    .runtime
                    .reap_expired_memories_with_fault("tenant-a", key, request, fault)
                    .map(|response| (response.commit_seq, response.idempotent_replay));
            }
            Self::Provenance(request) => db
                .runtime
                .register_provenance_with_fault("tenant-a", key, request, fault),
            Self::Execution(request) => db
                .runtime
                .record_execution_with_fault("tenant-a", key, request, fault),
        }?;
        Ok((response.commit_seq, response.idempotent_replay))
    }

    pub(super) fn setup(f: &Fixture, kind: Kind) -> Self {
        Self::setup_database(&f.db, kind)
    }

    pub(in crate::engine::encrypted_database) fn setup_database(
        db: &EncryptedDatabase,
        kind: Kind,
    ) -> Self {
        let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH);
        if matches!(
            kind,
            Kind::Update
                | Kind::Delete
                | Kind::Feedback
                | Kind::Adjudication
                | Kind::Consolidation
                | Kind::Ttl
        ) {
            let mut source = memory();
            if kind == Kind::Ttl {
                source.kind = MemoryKind::Working;
                source.expires_at = Some(EPOCH + 1_000);
            }
            db.upsert_memory("tenant-a", "source-memory", &source)
                .unwrap();
        }
        match kind {
            Kind::Create => Self::Memory(memory()),
            Kind::Update => {
                let mut request = memory();
                request.expected_version = Some(1);
                request.text = "updated original plan".into();
                Self::Memory(request)
            }
            Kind::Delete => Self::Delete,
            Kind::Feedback => Self::Feedback(feedback()),
            Kind::Adjudication => {
                let response = db
                    .record_memory_feedback("tenant-a", "source-feedback", &feedback(), &actor())
                    .unwrap();
                Self::Adjudication(
                    response.id,
                    MemoryFeedbackAdjudicationRequest {
                        disposition: MemoryFeedbackDisposition::Invalidated,
                        expected_revision: 0,
                        expected_revision_commit_seq: response.commit_seq,
                        reason: "independent rotation adjudication".into(),
                        evidence_ids: Vec::new(),
                        deadline_ms: 5_000,
                    },
                )
            }
            Kind::Consolidation => {
                let mut second = memory();
                second.id = Some("rotation-memory-two".into());
                db.upsert_memory("tenant-a", "second-memory", &second)
                    .unwrap();
                db.record_memory_feedback("tenant-a", "source-feedback", &feedback(), &actor())
                    .unwrap();
                Self::Consolidation(MemoryConsolidationRequest {
                    id: Some("rotation-derived-memory".into()),
                    mode: MemoryConsolidationMode::DeriveLesson,
                    source_memories: vec![
                        MemoryVersionRef {
                            memory_id: "rotation-memory".into(),
                            version: 1,
                        },
                        MemoryVersionRef {
                            memory_id: "rotation-memory-two".into(),
                            version: 1,
                        },
                    ],
                    agent_id: "rotation-agent".into(),
                    content: serde_json::json!({"lesson": "same original domain"}),
                    text: "same original domain".into(),
                    event_time: Some(200),
                    deadline_ms: 5_000,
                })
            }
            Kind::Ttl | Kind::EmptyTtl => Self::Ttl(MemoryTtlReapRequest {
                cutoff: Some(EPOCH + 1_000),
                max_items: 2,
                deadline_ms: 5_000,
                ..MemoryTtlReapRequest::default()
            }),
            Kind::Provenance => Self::Provenance(provenance()),
            Kind::Execution => {
                let predecessor = db
                    .register_provenance("tenant-a", "source-provenance", &provenance())
                    .unwrap();
                Self::Execution(ExecutionReceiptWriteRequest {
                    id: Some("rotation-receipt".into()),
                    invocation_id: "rotation-invocation".into(),
                    producer_system: "rotation-runtime".into(),
                    started_at: 10,
                    finished_at: 20,
                    input_digest: "sha256:11111111".into(),
                    output_digest: "sha256:22222222".into(),
                    external_provenance_ids: vec![predecessor.id],
                    knowledge_snapshot: Some(predecessor.commit_seq),
                    status: "succeeded".into(),
                    signature: Some("rotation-signature".into()),
                })
            }
        }
    }

    pub(in crate::engine::encrypted_database) fn execute(
        &self,
        db: &EncryptedDatabase,
        key: &str,
    ) -> Result<(u64, bool)> {
        let _clock = crate::engine::test_clock::ClockGuard::install(EPOCH + 1_000);
        let response = match self {
            Self::Memory(request) => db.upsert_memory("tenant-a", key, request),
            Self::Delete => db.delete_memory(
                "tenant-a",
                "rotation-memory",
                key,
                &DeleteRequest {
                    expected_version: 1,
                    reason: "rotation deletion".into(),
                },
            ),
            Self::Feedback(request) => {
                db.record_memory_feedback("tenant-a", key, request, &actor())
            }
            Self::Adjudication(id, request) => {
                db.adjudicate_memory_feedback("tenant-a", key, id, request, &manager())
            }
            Self::Consolidation(request) => {
                db.consolidate_memory("tenant-a", key, request, &manager())
            }
            Self::Ttl(request) => {
                return db
                    .reap_expired_memories("tenant-a", key, request)
                    .map(|response| (response.commit_seq, response.idempotent_replay));
            }
            Self::Provenance(request) => db.register_provenance("tenant-a", key, request),
            Self::Execution(request) => db.record_execution("tenant-a", key, request),
        }?;
        Ok((response.commit_seq, response.idempotent_replay))
    }
}
