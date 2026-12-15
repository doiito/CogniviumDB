use crate::engine::test_tempdir as tempfile;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::time::Duration;

use cognivium_common::{Digest, ResourceBudget, SharedMemoryBudget};
use cognivium_index_api::{
    CapabilitySet, ConsistencyCapability, FormatVersion, Index, IndexDelta, IndexDescriptor,
    IndexQuery, IndexStatistics, IndexWatermark, MutableIndex, QueryCapability,
};
use cognivium_index_bm25_paged::PagedFullTextResources;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_index_vector_paged::PagedVectorResources;
use cognivium_types::{
    CandidateSet, CommitSeq, Domain, FilterProvenance, Generation, IdSet, ProviderId, ResourceId,
};

use super::*;
use crate::engine::MemoryFeedbackPrincipal;
use crate::engine::initialization::encrypted_bootstrap::{
    EncryptedBootstrap, EncryptedIndexRuntimeResources,
};
use crate::model::{
    MemoryFeedbackActorKind, MemoryFeedbackSignal, MemoryFeedbackTarget,
    MemoryFeedbackWriteRequest, MemoryKind, MemorySearchRequest, MemoryTtlReapRequest,
    MemoryWriteRequest,
};

#[derive(Debug)]
struct QueryPause {
    entered: Mutex<Option<mpsc::Sender<()>>>,
    released: Mutex<bool>,
    release: Condvar,
}

impl QueryPause {
    fn new() -> (Arc<Self>, mpsc::Receiver<()>) {
        let (sender, receiver) = mpsc::channel();
        (
            Arc::new(Self {
                entered: Mutex::new(Some(sender)),
                released: Mutex::new(false),
                release: Condvar::new(),
            }),
            receiver,
        )
    }

    fn block(&self) {
        if let Some(entered) = self.entered.lock().unwrap().take() {
            entered.send(()).unwrap();
        }
        let mut released = self.released.lock().unwrap();
        while !*released {
            released = self.release.wait(released).unwrap();
        }
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.release.notify_all();
    }
}

struct QueryPauseRelease(Arc<QueryPause>);

impl Drop for QueryPauseRelease {
    fn drop(&mut self) {
        self.0.release();
    }
}

#[derive(Debug)]
struct PausedTemporalIndex {
    descriptor: IndexDescriptor,
    watermark: AtomicU64,
    pause: Arc<QueryPause>,
    candidate: ResourceId,
    applied: Mutex<Vec<IndexDelta>>,
}

impl PausedTemporalIndex {
    fn new(snapshot: u64, pause: Arc<QueryPause>) -> Self {
        Self {
            descriptor: IndexDescriptor {
                id: cognivium_types::IndexId::parse("memory-temporal").unwrap(),
                provider: ProviderId::parse("fixture.memory.paused-temporal").unwrap(),
                domain: Domain::Memory,
                capabilities: CapabilitySet {
                    queries: BTreeSet::from([QueryCapability::Exact]),
                    consistency: ConsistencyCapability::DeltaAware,
                    supports_pre_filter: false,
                    supports_delete: true,
                },
                format: FormatVersion { major: 1, minor: 0 },
                generation: Generation(2),
                config_digest: Digest::blake3(b"paused-memory-temporal"),
            },
            watermark: AtomicU64::new(snapshot),
            pause,
            candidate: ResourceId::parse("paused-query-base").unwrap(),
            applied: Mutex::new(Vec::new()),
        }
    }

    fn applied(&self) -> Vec<IndexDelta> {
        self.applied.lock().unwrap().clone()
    }
}

impl Index for PausedTemporalIndex {
    fn descriptor(&self) -> &IndexDescriptor {
        &self.descriptor
    }

    fn watermark(&self) -> IndexWatermark {
        let watermark = CommitSeq(self.watermark.load(Ordering::SeqCst));
        IndexWatermark {
            base_seq: watermark,
            delta_seq: watermark,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        }
    }

    fn search(
        &self,
        query: &IndexQuery,
        budget: &mut ResourceBudget,
    ) -> cognivium_common::Result<CandidateSet> {
        let IndexQuery::Exact {
            field, snapshot, ..
        } = query
        else {
            return Err(cognivium_common::StableError::new(
                "FIXTURE_QUERY",
                "paused temporal fixture requires an exact query",
            ));
        };
        if field != "agent_id" {
            return Err(cognivium_common::StableError::new(
                "FIXTURE_FIELD",
                "paused temporal fixture requires the agent field",
            ));
        }
        budget.consume_candidates(1)?;
        self.pause.block();
        let mut ids = IdSet::default();
        ids.insert(self.candidate.clone());
        Ok(CandidateSet {
            domain: Domain::Memory,
            snapshot: *snapshot,
            ids,
            scores: Vec::new(),
            filter_provenance: FilterProvenance::default(),
            authoritative_acl_checked: false,
        })
    }

    fn statistics(&self) -> cognivium_common::Result<IndexStatistics> {
        Ok(IndexStatistics {
            entries: 1,
            bytes: 1,
            watermark: self.watermark(),
        })
    }

    fn verify(&self) -> cognivium_common::Result<()> {
        Ok(())
    }

    fn resident_memory_bytes(&self) -> cognivium_common::Result<u64> {
        Ok(0)
    }
}

impl MutableIndex for PausedTemporalIndex {
    fn apply(&self, deltas: &[IndexDelta]) -> cognivium_common::Result<IndexWatermark> {
        let Some(delta) = deltas.last() else {
            return Err(cognivium_common::StableError::new(
                "FIXTURE_DELTA",
                "paused temporal fixture requires a commit delta",
            ));
        };
        self.applied.lock().unwrap().extend_from_slice(deltas);
        self.watermark.store(delta.commit_seq.0, Ordering::SeqCst);
        Ok(self.watermark())
    }

    fn flush(&self) -> cognivium_common::Result<IndexWatermark> {
        Ok(self.watermark())
    }
}

fn memory_request(id: &str) -> MemoryWriteRequest {
    MemoryWriteRequest {
        id: Some(id.into()),
        kind: MemoryKind::Episodic,
        agent_id: "paused-query-agent".into(),
        content: serde_json::json!({"writer_progress": id}),
        text: format!("paused query {id}"),
        source_digest: Some(format!("sha256:{id}")),
        provenance_ids: Vec::new(),
        event_time: Some(100),
        expires_at: None,
        expected_version: None,
    }
}

#[test]
fn encrypted_memory_ttl_commit_synchronizes_active_memory_index() {
    const NOW: i64 = 1_700_000_000_000;
    let clock = crate::engine::test_clock::ClockGuard::install(NOW);
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_replayed_for_runtime(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    let expiry = NOW + 5_000;
    let mut request = memory_request("ttl-active-index");
    request.kind = MemoryKind::Working;
    request.source_digest = None;
    request.event_time = None;
    request.expires_at = Some(expiry);
    let created = runtime
        .upsert_memory("tenant-ttl-index", "ttl-index-create", &request)
        .unwrap();
    assert_eq!(created.commit_seq, 1);

    let (pause, _entered) = QueryPause::new();
    let temporal = Arc::new(PausedTemporalIndex::new(1, pause));
    runtime.install_test_active_index(temporal.clone()).unwrap();
    clock.advance_to(expiry);
    let reaped = runtime
        .reap_expired_memories(
            "tenant-ttl-index",
            "ttl-index-reap",
            &MemoryTtlReapRequest {
                cutoff: Some(expiry),
                max_items: 1,
                ..MemoryTtlReapRequest::default()
            },
        )
        .unwrap();
    assert_eq!((reaped.reaped, reaped.commit_seq), (1, 2));
    assert_eq!(temporal.watermark().delta_seq, CommitSeq(2));
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
    assert_eq!(transaction_memory.usage().used, 0);
}

#[test]
fn encrypted_memory_feedback_commit_synchronizes_active_memory_index() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_replayed_for_runtime(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    let created = runtime
        .upsert_memory(
            "tenant-feedback-index",
            "feedback-index-create",
            &memory_request("feedback-active-index"),
        )
        .unwrap();
    assert_eq!(created.commit_seq, 1);

    let (pause, _entered) = QueryPause::new();
    let temporal = Arc::new(PausedTemporalIndex::new(1, pause));
    runtime.install_test_active_index(temporal.clone()).unwrap();
    let feedback = runtime
        .record_memory_feedback(
            "tenant-feedback-index",
            "feedback-index-record",
            &MemoryFeedbackWriteRequest {
                target: MemoryFeedbackTarget::Memory {
                    memory_id: "feedback-active-index".into(),
                    version: 1,
                },
                actor_kind: MemoryFeedbackActorKind::Reviewer,
                signal: MemoryFeedbackSignal::Correct,
                reason: "active index watermark preserved".into(),
                evidence_ids: Vec::new(),
                execution_receipt_id: None,
            },
            &MemoryFeedbackPrincipal::reviewed("feedback-index-reviewer", 2, [0x22; 32]).unwrap(),
        )
        .unwrap();
    assert_eq!(feedback.commit_seq, 2);
    assert_eq!(temporal.watermark().delta_seq, CommitSeq(2));
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
    assert_eq!(transaction_memory.usage().used, 0);
}

#[test]
fn encrypted_memory_consolidation_synchronizes_derived_memory_to_active_index() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_replayed_for_runtime(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let transaction_memory = SharedMemoryBudget::new(32 * 1024 * 1024);
    let runtime = replayed
        .into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &index_memory,
                metadata_memory: &metadata_memory,
                paged_vector: &paged_vector,
                paged_fulltext: &paged_fulltext,
                learned_sparse: None,
            },
            transaction_memory.clone(),
        )
        .unwrap();
    let tenant = "tenant-consolidation-index";
    for (key, id) in [
        ("consolidation-index-source-one", "index-episode-one"),
        ("consolidation-index-source-two", "index-episode-two"),
    ] {
        runtime
            .upsert_memory(tenant, key, &memory_request(id))
            .unwrap();
    }
    runtime
        .record_memory_feedback(
            tenant,
            "consolidation-index-feedback",
            &MemoryFeedbackWriteRequest {
                target: MemoryFeedbackTarget::Memory {
                    memory_id: "index-episode-one".into(),
                    version: 1,
                },
                actor_kind: MemoryFeedbackActorKind::User,
                signal: MemoryFeedbackSignal::Helpful,
                reason: "independent positive signal".into(),
                evidence_ids: Vec::new(),
                execution_receipt_id: None,
            },
            &MemoryFeedbackPrincipal::authenticated("index-user", 2, [0x32; 32]).unwrap(),
        )
        .unwrap();
    assert_eq!(runtime.heads().unwrap(), (3, 3, 3));

    let (pause, _entered) = QueryPause::new();
    let temporal = Arc::new(PausedTemporalIndex::new(3, pause));
    runtime.install_test_active_index(temporal.clone()).unwrap();
    let response = runtime
        .consolidate_memory(
            tenant,
            "consolidation-index-derive",
            &crate::model::MemoryConsolidationRequest {
                id: Some("indexed-derived-lesson".into()),
                mode: crate::model::MemoryConsolidationMode::DeriveLesson,
                source_memories: vec![
                    crate::model::MemoryVersionRef {
                        memory_id: "index-episode-two".into(),
                        version: 1,
                    },
                    crate::model::MemoryVersionRef {
                        memory_id: "index-episode-one".into(),
                        version: 1,
                    },
                ],
                agent_id: "paused-query-agent".into(),
                content: serde_json::json!({"lesson": "indexed derivation"}),
                text: "indexed derived lesson".into(),
                event_time: Some(200),
                deadline_ms: 5_000,
            },
            &MemoryFeedbackPrincipal::reviewed("index-manager", 3, [0x33; 32]).unwrap(),
        )
        .unwrap();
    assert_eq!(response.commit_seq, 4);
    assert_eq!(temporal.watermark().delta_seq, CommitSeq(4));
    assert_eq!(runtime.heads().unwrap(), (4, 4, 4));
    let applied = temporal.applied();
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].commit_seq, CommitSeq(4));
    assert_eq!(applied[0].resource_id.as_str(), "indexed-derived-lesson");
    assert_eq!(
        applied[0].fields.get("kind").map(String::as_str),
        Some("reflective")
    );
    assert_eq!(applied[0].text.as_deref(), Some("indexed derived lesson"));
    assert_eq!(transaction_memory.usage().used, 0);
}

#[test]
fn paused_memory_provider_releases_runtime_writer_and_preserves_snapshot() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let config = DatabaseConfig::new(directory.path());
    let governor = governor();
    let provider = Arc::new(FakeProvider::default());
    let catalog_memory = SharedMemoryBudget::new(config.resources.retained_memory_hard_bytes);
    let replay_memory = MemoryConsolidationMemory::new_replay(catalog_memory.clone());
    let replayed = EncryptedBootstrap::open_replayed_for_runtime(
        &config,
        resources(governor, provider, DATABASE_ID),
        replay_resources(&config, &catalog_memory, &replay_memory),
    )
    .unwrap();
    let index_memory = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let metadata_memory = SharedMemoryBudget::new(64 * 1024);
    let paged_vector = PagedVectorResources::isolated(64 * 1024 * 1024);
    let paged_fulltext = PagedFullTextResources::isolated(64 * 1024 * 1024);
    let transaction_memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = Arc::new(
        replayed
            .into_database_runtime(
                EncryptedIndexRuntimeResources {
                    index_memory: &index_memory,
                    metadata_memory: &metadata_memory,
                    paged_vector: &paged_vector,
                    paged_fulltext: &paged_fulltext,
                    learned_sparse: None,
                },
                transaction_memory,
            )
            .unwrap(),
    );

    let base = runtime
        .upsert_memory(
            "tenant-paused-query",
            "paused-query-base-write",
            &memory_request("paused-query-base"),
        )
        .unwrap();
    assert_eq!(base.commit_seq, 1);

    let (pause, entered) = QueryPause::new();
    let _release_on_failure = QueryPauseRelease(pause.clone());
    let temporal = Arc::new(PausedTemporalIndex::new(1, pause.clone()));
    runtime.install_test_active_index(temporal.clone()).unwrap();

    let query_memory = SharedMemoryBudget::new(64 * 1024 * 1024);
    let query_runtime = runtime.clone();
    let query_memory_owner = query_memory.clone();
    let query = std::thread::spawn(move || {
        let response = query_runtime.search_memories(
            "tenant-paused-query",
            &MemorySearchRequest {
                agent_id: Some("paused-query-agent".into()),
                effective_at: Some(1_000),
                limit: 10,
                max_candidates: 10,
                deadline_ms: 10_000,
                trace: true,
                ..MemorySearchRequest::default()
            },
            &query_memory_owner,
        )?;
        let result = (
            response.snapshot_seq,
            response
                .records
                .iter()
                .map(|record| record.id.clone())
                .collect::<Vec<_>>(),
            response.trace.clone(),
        );
        drop(response);
        assert_eq!(query_memory_owner.usage().used, 0);
        Ok::<_, Error>(result)
    });
    entered
        .recv_timeout(Duration::from_secs(10))
        .expect("Memory query did not reach paused provider I/O");

    let (writer_sender, writer_receiver) = mpsc::channel();
    let writer_runtime = runtime.clone();
    let writer = std::thread::spawn(move || {
        let result = writer_runtime.upsert_memory(
            "tenant-paused-query",
            "paused-query-concurrent-write",
            &memory_request("paused-query-concurrent"),
        );
        writer_sender.send(result).unwrap();
    });
    let written = writer_receiver
        .recv_timeout(Duration::from_secs(10))
        .expect("writer remained blocked behind paused Memory provider")
        .unwrap();
    assert_eq!(written.commit_seq, 2);
    assert_eq!(temporal.watermark().delta_seq, CommitSeq(2));

    pause.release();
    writer.join().unwrap();
    let (snapshot, ids, trace) = query.join().unwrap().unwrap();
    assert_eq!(snapshot, 1);
    assert_eq!(ids, ["paused-query-base"]);
    let trace = trace.expect("trace requested");
    assert_eq!(trace.access_operator, "authority_version_scan");
    assert_eq!(
        trace.fallback_reason.as_deref(),
        Some("MEMORY_INDEX_WATERMARK_RACE")
    );
    assert_eq!(runtime.heads().unwrap(), (2, 2, 2));
    assert_eq!(query_memory.usage().used, 0);
}
