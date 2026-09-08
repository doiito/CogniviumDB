use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::Serialize;
use uuid::Uuid;

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_ann::AnnIndexProvider;
use cognivium_index_api::{
    AnalyzerRegistry, ArtifactKey, ArtifactManifestSeed, ArtifactStore, DeltaOperation,
    FormatVersion, Index, IndexBuildOutput, IndexDelta, IndexDescriptor, IndexProvider, IndexQuery,
    IndexRegistry, MutableIndex, QueryCapability, VectorAlgorithmRegistry, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_bm25::Bm25IndexProvider;
use cognivium_index_catalog::{GenerationArtifact, IndexCatalog};
use cognivium_index_memory::MemoryIndexProvider;
use cognivium_index_scalar::ScalarIndexProvider;
use cognivium_query::{
    AccessMethod, AccessPathCandidate, BoundPredicate, BoundProjection, BoundQuery,
    BuiltinCostPlanner, EntityKind, ExplainMode, PhysicalOperator, PhysicalPlan, PhysicalPlanner,
    PredicateOperator, QueryStatistics, RelationshipKind, StatisticsProvider, StatisticsSource,
};
use cognivium_semantic::{
    CompiledOntology, CompiledProjectionSet, CompiledShapeSet, SemanticLimits, ShapeTarget,
    canonical_json, compile_context, compile_ontology, compile_projection, compile_shapes,
    execute_projection, infer_document, process_document, validate_node,
};
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_local::LocalStorage;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_graph::DeterministicLayeredGraph;

use crate::error::{Error, Result};
use crate::model::*;
use crate::retrieval;
use crate::statistics::{StatisticsCatalog, StatisticsDocument, StatisticsDomain};
use crate::wal::{self, Wal};

const FORMAT_CONTENT: &str = "cogniviumdb\nformat=1\nwal=1\n";

type IndexGenerationKey = (IndexId, Generation);
type RetainedIndexHandles = BTreeMap<IndexGenerationKey, Arc<dyn MutableIndex>>;

#[derive(Debug, Clone)]
pub struct DatabaseConfig {
    pub data_dir: PathBuf,
    pub max_text_bytes: usize,
    pub max_embedding_dimensions: usize,
    pub auto_promote_confidence: f32,
    pub min_source_trust: f32,
}

impl DatabaseConfig {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            max_text_bytes: 1024 * 1024,
            max_embedding_dimensions: 4096,
            auto_promote_confidence: 0.80,
            min_source_trust: 0.60,
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct State {
    pub commit_seq: u64,
    pub observations: HashMap<String, Observation>,
    pub claims: HashMap<String, Claim>,
    pub claim_versions: Vec<Claim>,
    pub evidence: HashMap<String, Evidence>,
    pub idempotency: HashMap<(String, String), IngestResponse>,
    pub management_idempotency: HashMap<(String, String), ManagementResponse>,
    pub contexts: HashMap<(String, String), ContextRecord>,
    pub active_contexts: HashMap<(String, String), String>,
    pub shape_sets: BTreeMap<(String, String, u64), ShapeSetRecord>,
    pub active_shape_sets: BTreeMap<(String, String), u64>,
    pub compiled_shapes: BTreeMap<(String, String, u64), CompiledShapeSet>,
    pub ontologies: BTreeMap<(String, String, u64), OntologyRecord>,
    pub active_ontologies: BTreeMap<(String, String), u64>,
    pub compiled_ontologies: BTreeMap<(String, String, u64), CompiledOntology>,
    pub projection_sets: BTreeMap<(String, String, u64), ProjectionSetRecord>,
    pub active_projection_sets: BTreeMap<(String, String), u64>,
    pub compiled_projection_sets: BTreeMap<(String, String, u64), CompiledProjectionSet>,
    pub semantic_documents: HashMap<String, SemanticDocumentRecord>,
    pub semantic_document_versions: Vec<SemanticDocumentRecord>,
    pub derived_semantics: Vec<DerivedSemanticRecord>,
    pub projection_rows: Vec<TypedProjectionRecord>,
    pub resources: HashMap<String, ResourceObject>,
    pub resource_versions: Vec<ResourceObject>,
    pub memories: HashMap<String, MemoryRecord>,
    pub memory_versions: Vec<MemoryRecord>,
    pub provenance: HashMap<String, ExternalProvenanceRef>,
    pub receipts: HashMap<String, ExecutionReceipt>,
    pub integration_idempotency: HashMap<(String, String), ManagedWriteResponse>,
    pub outbox_cursors: HashMap<(String, String), OutboxCursor>,
    pub index_catalog: IndexCatalog,
    pub statistics: StatisticsCatalog,
    pub audits: Vec<AuditEvent>,
    pub outbox: Vec<OutboxEvent>,
}

#[derive(Debug, Default)]
pub struct Metrics {
    ingested: AtomicU64,
    rejected: AtomicU64,
    reviewed: AtomicU64,
    queries: AtomicU64,
    recoveries: AtomicU64,
    index_artifact_opens: AtomicU64,
    index_artifact_fallbacks: AtomicU64,
    index_artifact_quarantines: AtomicU64,
    index_generations_reclaimed: AtomicU64,
    index_reclaim_lease_skips: AtomicU64,
    index_artifact_physical_pending: AtomicU64,
    index_quarantine_purged: AtomicU64,
    index_quarantine_purged_bytes: AtomicU64,
    index_sync_failures: AtomicU64,
    index_exact_fallbacks: AtomicU64,
    index_rebuild_attempts: AtomicU64,
    index_rebuild_successes: AtomicU64,
    index_rebuild_failures: AtomicU64,
    ready: AtomicBool,
}

#[derive(Debug, Serialize)]
pub struct MetricsSnapshot {
    pub commit_seq: u64,
    pub observations: usize,
    pub claims: usize,
    pub evidence: usize,
    pub resources: usize,
    pub memories: usize,
    pub provenance_refs: usize,
    pub execution_receipts: usize,
    pub semantic_documents: usize,
    pub derived_semantics: usize,
    pub projection_rows: usize,
    pub outbox_pending: usize,
    pub outbox_consumer_lag_max: u64,
    pub ingested_total: u64,
    pub rejected_total: u64,
    pub reviewed_total: u64,
    pub queries_total: u64,
    pub recoveries_total: u64,
    pub index_artifact_opens_total: u64,
    pub index_artifact_fallbacks_total: u64,
    pub index_artifact_quarantines_total: u64,
    pub index_generations_reclaimed_total: u64,
    pub index_reclaim_lease_skips_total: u64,
    pub index_artifact_physical_pending_total: u64,
    pub index_quarantine_purged_total: u64,
    pub index_quarantine_purged_bytes_total: u64,
    pub index_sync_failures_total: u64,
    pub index_exact_fallbacks_total: u64,
    pub index_rebuild_attempts_total: u64,
    pub index_rebuild_successes_total: u64,
    pub index_rebuild_failures_total: u64,
    pub index_rebuild_pending: usize,
    pub index_rebuild_oldest_lag: u64,
    pub ready: bool,
    pub index_delta_seq: u64,
    pub claim_index_generation: u64,
    pub claim_vector_index_delta_seq: u64,
    pub claim_vector_index_generation: u64,
    pub resource_index_delta_seq: u64,
    pub resource_index_generation: u64,
    pub storage_head: u64,
}

#[derive(Debug)]
struct DatabaseLock {
    path: PathBuf,
}

impl DatabaseLock {
    fn acquire(data_dir: &Path) -> Result<Self> {
        let path = data_dir.join("LOCK");
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(mut file) => {
                writeln!(file, "{}", std::process::id())?;
                file.sync_all()?;
                Ok(Self { path })
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                let active = fs::read_to_string(&path)
                    .ok()
                    .and_then(|value| value.trim().parse::<u32>().ok())
                    .is_some_and(|pid| Path::new("/proc").join(pid.to_string()).exists());
                if active {
                    Err(Error::AlreadyOpen(path.display().to_string()))
                } else {
                    fs::remove_file(&path)?;
                    Self::acquire(data_dir)
                }
            }
            Err(error) => Err(error.into()),
        }
    }
}

impl Drop for DatabaseLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

#[derive(Debug)]
pub struct Database {
    config: DatabaseConfig,
    state: RwLock<State>,
    wal: Mutex<Wal>,
    commit_lock: Mutex<()>,
    metrics: Metrics,
    claim_index: RwLock<Arc<dyn MutableIndex>>,
    claim_vector_index: RwLock<Arc<dyn MutableIndex>>,
    resource_index: RwLock<Arc<dyn MutableIndex>>,
    index_registry: Arc<IndexRegistry>,
    artifact_store: LocalArtifactStore,
    retained_indexes: Mutex<RetainedIndexHandles>,
    rebuild_queue: Mutex<BTreeMap<IndexId, PendingRebuild>>,
    storage: LocalStorage,
    _lock: DatabaseLock,
}

#[derive(Debug)]
struct BuiltIndexes {
    registry: Arc<IndexRegistry>,
    claim: Arc<dyn MutableIndex>,
    claim_vector: Arc<dyn MutableIndex>,
    resource: Arc<dyn MutableIndex>,
    artifact_opens: u64,
    artifact_fallbacks: u64,
    artifact_quarantines: u64,
    pending_rebuilds: BTreeMap<IndexId, PendingRebuild>,
}

#[derive(Debug, Default)]
struct ArtifactReconcileReport {
    quarantined: u64,
    quarantined_bytes: u64,
    physical_pending: u64,
}

#[derive(Debug, Clone)]
struct PendingRebuild {
    trigger_seq: u64,
    reason_code: String,
    attempts: u32,
    status: IndexHealthStatus,
    next_retry_at: TimestampMillis,
}

impl Database {
    pub fn open(config: DatabaseConfig) -> Result<Self> {
        initialize_directory(&config.data_dir)?;
        let lock = DatabaseLock::acquire(&config.data_dir)?;
        validate_format(&config.data_dir)?;
        let (wal, records) = Wal::open(&config.data_dir)?;
        let storage = LocalStorage::open(&config.data_dir).map_err(storage_error)?;
        let artifact_store = LocalArtifactStore::open(config.data_dir.join("index-artifacts"))
            .map_err(index_error)?;
        let storage_head = storage.head().map_err(storage_error)?.0;
        let wal_head = records.last().map_or(0, DurableRecord::commit_seq);
        if storage_head > wal_head {
            return Err(Error::Corruption {
                offset: 0,
                reason: "checkpoint head is newer than WAL durable head".into(),
            });
        }
        let mut state = State::default();
        let checkpoint_records = load_checkpoint_records(&storage, storage_head)?;
        let checkpoint_payloads: BTreeMap<_, _> = checkpoint_records
            .iter()
            .map(|record| Ok((record.commit_seq(), serde_json::to_vec(record)?)))
            .collect::<Result<_>>()?;
        for record in checkpoint_records {
            apply_durable_record(&mut state, record)?;
        }
        if state.commit_seq != storage_head {
            return Err(Error::Corruption {
                offset: 0,
                reason: format!(
                    "checkpoint sequence mismatch: expected {storage_head}, recovered {}",
                    state.commit_seq
                ),
            });
        }
        for record in records {
            if record.commit_seq() <= storage_head {
                let wal_payload = serde_json::to_vec(&record)?;
                if checkpoint_payloads.get(&record.commit_seq()) != Some(&wal_payload) {
                    return Err(Error::Corruption {
                        offset: 0,
                        reason: format!(
                            "checkpoint and WAL disagree at commit {}",
                            record.commit_seq()
                        ),
                    });
                }
                continue;
            }
            publish_storage_record(&storage, &record)?;
            apply_durable_record(&mut state, record)?;
        }
        let artifact_recovery =
            reconcile_reclaimed_artifacts(&state, &artifact_store, None).map_err(index_error)?;
        let indexes = build_indexes(&state, &artifact_store)?;
        let mut retained_indexes = BTreeMap::new();
        for index in [&indexes.claim, &indexes.claim_vector, &indexes.resource] {
            retained_indexes.insert(
                (index.descriptor().id.clone(), index.descriptor().generation),
                index.clone(),
            );
        }
        let metrics = Metrics::default();
        metrics.recoveries.store(1, Ordering::Relaxed);
        metrics
            .index_artifact_opens
            .store(indexes.artifact_opens, Ordering::Relaxed);
        metrics
            .index_artifact_fallbacks
            .store(indexes.artifact_fallbacks, Ordering::Relaxed);
        metrics.index_artifact_quarantines.store(
            indexes
                .artifact_quarantines
                .saturating_add(artifact_recovery.quarantined),
            Ordering::Relaxed,
        );
        metrics
            .index_artifact_physical_pending
            .store(artifact_recovery.physical_pending, Ordering::Relaxed);
        metrics.ready.store(true, Ordering::Release);
        Ok(Self {
            config,
            state: RwLock::new(state),
            wal: Mutex::new(wal),
            commit_lock: Mutex::new(()),
            metrics,
            claim_index: RwLock::new(indexes.claim),
            claim_vector_index: RwLock::new(indexes.claim_vector),
            resource_index: RwLock::new(indexes.resource),
            index_registry: indexes.registry,
            artifact_store,
            retained_indexes: Mutex::new(retained_indexes),
            rebuild_queue: Mutex::new(indexes.pending_rebuilds),
            storage,
            _lock: lock,
        })
    }

    pub fn ingest(
        &self,
        tenant: &str,
        idempotency_key: &str,
        input: ObservationInput,
    ) -> Result<IngestResponse> {
        if tenant.is_empty() || idempotency_key.is_empty() || idempotency_key.len() > 512 {
            return Err(Error::InvalidInput(
                "tenant and idempotency key are required; key max is 512 bytes".into(),
            ));
        }
        let _commit_guard = self
            .commit_lock
            .lock()
            .map_err(|_| Error::Conflict("commit lock poisoned".into()))?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }

        let mut violations = validate_observation(&self.config, &input);
        if let Some(context_hash) = &input.context_hash
            && !self
                .state
                .read()
                .map_err(lock_error)?
                .contexts
                .contains_key(&(tenant.to_owned(), context_hash.clone()))
        {
            violations.push(GateViolation {
                rule_id: "context.registered".into(),
                rule_version: 1,
                reason_code: "INVALID_CONTEXT_HASH".into(),
                message: "context hash is not registered for this tenant".into(),
            });
        }
        let rejected = violations.iter().any(|item| {
            item.reason_code.starts_with("INVALID_") || item.reason_code.starts_with("LIMIT_")
        });
        let requires_review = !rejected
            && (input.confidence < self.config.auto_promote_confidence
                || input.evidence.trust < self.config.min_source_trust);
        let status = if rejected {
            ObservationStatus::Rejected
        } else if requires_review {
            ObservationStatus::ReviewRequired
        } else {
            ObservationStatus::Committed
        };
        let now = now_millis();
        let seq = self
            .state
            .read()
            .map_err(lock_error)?
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let observation_id = resource_id(tenant, "observation");
        let trace_id = Uuid::now_v7().to_string();
        let evidence = matches!(status, ObservationStatus::Committed).then(|| Evidence {
            id: resource_id(tenant, "evidence"),
            tenant_id: tenant.to_owned(),
            artifact_uri: input.evidence.artifact_uri.clone(),
            content_hash: input.evidence.content_hash.clone(),
            locator: input.evidence.locator.clone(),
            trust: input.evidence.trust,
            commit_seq: seq,
        });
        let claim = evidence.as_ref().map(|evidence| Claim {
            id: resource_id(tenant, "claim"),
            tenant_id: tenant.to_owned(),
            subject: input.subject.clone(),
            predicate: input.predicate.clone(),
            object: input.object.clone(),
            status: ClaimStatus::Verified,
            valid_from: input.valid_from,
            valid_to: input.valid_to,
            system_from: seq,
            system_to: None,
            evidence_ids: vec![evidence.id.clone()],
            confidence: input.confidence,
            text: input.text.clone(),
            embedding: input.embedding.clone(),
            observation_id: observation_id.clone(),
            attributes: input.attributes.clone(),
            superseded_by: None,
        });
        let observation = Observation {
            id: observation_id.clone(),
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            status,
            input,
            violations: violations.clone(),
            created_at: now,
            commit_seq: seq,
        };
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "knowledge.ingest".into(),
            subject: "api-client".into(),
            object_ids: vec![observation_id.clone()],
            outcome: format!("{status:?}").to_lowercase(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = claim.as_ref().map(|claim| OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "claim.verified".into(),
            aggregate_id: claim.id.clone(),
            commit_seq: seq,
            created_at: now,
        });
        let response = IngestResponse {
            status,
            external_observation_id: observation_id,
            claim_ids: claim.iter().map(|item| item.id.clone()).collect(),
            commit_seq: seq,
            violations,
            trace_id,
            idempotent_replay: false,
        };
        let record = TransactionRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            observation,
            evidence,
            claim,
            audit,
            outbox,
        };

        let durable = DurableRecord::Knowledge(Box::new(record.clone()));
        if let Err(error) = self.wal.lock().map_err(lock_error)?.append(&durable) {
            self.metrics.ready.store(false, Ordering::Release);
            return Err(error);
        }
        if publish_storage_record(&self.storage, &durable).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        let mut state = self.state.write().map_err(lock_error)?;
        apply_record(&mut state, record)?;
        if self.synchronize_indexes_after_commit(&state, seq).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        match status {
            ObservationStatus::Committed => {
                self.metrics.ingested.fetch_add(1, Ordering::Relaxed);
            }
            ObservationStatus::ReviewRequired => {
                self.metrics.reviewed.fetch_add(1, Ordering::Relaxed);
            }
            ObservationStatus::Rejected => {
                self.metrics.rejected.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(response)
    }

    pub fn promote(
        &self,
        tenant: &str,
        observation_id: &str,
        idempotency_key: &str,
        request: &PromotionRequest,
    ) -> Result<IngestResponse> {
        if request.reviewer.trim().is_empty()
            || request.reason.trim().is_empty()
            || idempotency_key.is_empty()
        {
            return Err(Error::InvalidInput(
                "reviewer, reason and idempotency key are required".into(),
            ));
        }
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        let mut observation = self
            .state
            .read()
            .map_err(lock_error)?
            .observations
            .get(observation_id)
            .filter(|item| item.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)?;
        if observation.commit_seq != request.expected_commit_seq {
            return Err(Error::Conflict(
                "observation changed after review began".into(),
            ));
        }
        if observation.status != ObservationStatus::ReviewRequired {
            return Err(Error::Conflict(
                "only review-required observations can be promoted".into(),
            ));
        }
        let now = now_millis();
        let seq = self
            .state
            .read()
            .map_err(lock_error)?
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        observation.status = ObservationStatus::Committed;
        observation.commit_seq = seq;
        observation.idempotency_key = idempotency_key.to_owned();
        let evidence = Evidence {
            id: resource_id(tenant, "evidence"),
            tenant_id: tenant.to_owned(),
            artifact_uri: observation.input.evidence.artifact_uri.clone(),
            content_hash: observation.input.evidence.content_hash.clone(),
            locator: observation.input.evidence.locator.clone(),
            trust: observation.input.evidence.trust,
            commit_seq: seq,
        };
        let claim = Claim {
            id: resource_id(tenant, "claim"),
            tenant_id: tenant.to_owned(),
            subject: observation.input.subject.clone(),
            predicate: observation.input.predicate.clone(),
            object: observation.input.object.clone(),
            status: ClaimStatus::Verified,
            valid_from: observation.input.valid_from,
            valid_to: observation.input.valid_to,
            system_from: seq,
            system_to: None,
            evidence_ids: vec![evidence.id.clone()],
            confidence: observation.input.confidence,
            text: observation.input.text.clone(),
            embedding: observation.input.embedding.clone(),
            observation_id: observation.id.clone(),
            attributes: observation.input.attributes.clone(),
            superseded_by: None,
        };
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "knowledge.promote".into(),
            subject: request.reviewer.clone(),
            object_ids: vec![observation.id.clone(), claim.id.clone()],
            outcome: format!("committed:{}", request.reason),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "claim.verified".into(),
            aggregate_id: claim.id.clone(),
            commit_seq: seq,
            created_at: now,
        };
        let response = IngestResponse {
            status: ObservationStatus::Committed,
            external_observation_id: observation.id.clone(),
            claim_ids: vec![claim.id.clone()],
            commit_seq: seq,
            violations: observation.violations.clone(),
            trace_id: audit.id.clone(),
            idempotent_replay: false,
        };
        let record = TransactionRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            observation,
            evidence: Some(evidence),
            claim: Some(claim),
            audit,
            outbox: Some(outbox),
        };
        let durable = DurableRecord::Knowledge(Box::new(record.clone()));
        self.wal.lock().map_err(lock_error)?.append(&durable)?;
        if publish_storage_record(&self.storage, &durable).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        let mut state = self.state.write().map_err(lock_error)?;
        apply_record(&mut state, record)?;
        if self.synchronize_indexes_after_commit(&state, seq).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(response)
    }

    pub fn retrieve(&self, tenant: &str, request: &RetrievalRequest) -> Result<EvidenceBundle> {
        if request.max_hops > 8
            || request.max_candidates == 0
            || request.max_candidates > 100_000
            || request.max_evidence > 10_000
        {
            return Err(Error::InvalidInput(
                "retrieval budget is outside allowed bounds".into(),
            ));
        }
        self.metrics.queries.fetch_add(1, Ordering::Relaxed);
        let state = self.state.read().map_err(lock_error)?;
        let claim_index = self.claim_index.read().map_err(lock_error)?.clone();
        let claim_vector_index = self.claim_vector_index.read().map_err(lock_error)?.clone();
        let mut result = retrieval::retrieve(
            &state,
            claim_index.as_ref(),
            claim_vector_index.as_ref(),
            tenant,
            request,
        )?;
        let queue = self.rebuild_queue.lock().map_err(lock_error)?;
        let mut reasons = ["claim-fulltext", "claim-vector"]
            .into_iter()
            .filter_map(|name| IndexId::parse(name).ok())
            .filter_map(|id| queue.get(&id).map(|item| item.reason_code.clone()))
            .collect::<Vec<_>>();
        reasons.sort();
        reasons.dedup();
        if !reasons.is_empty() {
            let reason = reasons.join(",");
            result.degradation.push(format!(
                "persistent index degraded to exact retrieval: {reason}"
            ));
            result.trace.index_degradation_reason = Some(reason);
        }
        Ok(result)
    }

    pub fn transition_claim(
        &self,
        tenant: &str,
        claim_id: &str,
        idempotency_key: &str,
        request: &ClaimTransitionRequest,
    ) -> Result<ManagementResponse> {
        if idempotency_key.is_empty()
            || request.actor.trim().is_empty()
            || request.reason.trim().is_empty()
        {
            return Err(Error::InvalidInput(
                "idempotency key, actor and reason are required".into(),
            ));
        }
        if !matches!(
            request.new_status,
            ClaimStatus::Contested
                | ClaimStatus::Rejected
                | ClaimStatus::Superseded
                | ClaimStatus::Expired
        ) {
            return Err(Error::InvalidInput(
                "transition target must be contested, rejected, superseded or expired".into(),
            ));
        }
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        {
            let state = self.state.read().map_err(lock_error)?;
            let claim = state
                .claims
                .get(claim_id)
                .filter(|item| item.tenant_id == tenant)
                .ok_or(Error::NotFound)?;
            if claim.system_from != request.expected_system_from {
                return Err(Error::Conflict(
                    "claim changed after the transition was prepared".into(),
                ));
            }
            if claim.system_to.is_some()
                || matches!(
                    claim.status,
                    ClaimStatus::Rejected | ClaimStatus::Superseded | ClaimStatus::Expired
                )
            {
                return Err(Error::Conflict("claim is already terminal".into()));
            }
            if request.new_status == ClaimStatus::Superseded {
                let replacement = request
                    .superseded_by
                    .as_ref()
                    .ok_or_else(|| Error::InvalidInput("superseded_by is required".into()))?;
                if replacement == claim_id
                    || state
                        .claims
                        .get(replacement)
                        .is_none_or(|item| item.tenant_id != tenant)
                {
                    return Err(Error::InvalidInput(
                        "replacement claim must exist in the same tenant".into(),
                    ));
                }
            }
        }
        let now = now_millis();
        let seq = self
            .state
            .read()
            .map_err(lock_error)?
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "claim.transition".into(),
            subject: request.actor.clone(),
            object_ids: vec![claim_id.to_owned()],
            outcome: format!("{:?}:{}", request.new_status, request.reason).to_lowercase(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "claim.transitioned".into(),
            aggregate_id: claim_id.to_owned(),
            commit_seq: seq,
            created_at: now,
        };
        let record = ManagementRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation: ManagementOperation::ClaimTransition {
                claim_id: claim_id.to_owned(),
                expected_system_from: request.expected_system_from,
                new_status: request.new_status,
                superseded_by: request.superseded_by.clone(),
                reason: request.reason.clone(),
            },
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Management(Box::new(record.clone()));
        self.wal.lock().map_err(lock_error)?.append(&durable)?;
        if publish_storage_record(&self.storage, &durable).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        if self.synchronize_indexes_after_commit(&state, seq).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ManagementResponse {
            commit_seq: seq,
            resource_id: claim_id.to_owned(),
            trace_id: audit.id,
            idempotent_replay: false,
        })
    }

    pub fn register_context(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ContextRegistrationRequest,
    ) -> Result<ManagementResponse> {
        if tenant.is_empty() || idempotency_key.is_empty() || request.actor.trim().is_empty() {
            return Err(Error::InvalidInput(
                "tenant, idempotency key and actor are required".into(),
            ));
        }
        validate_context_document(&request.context_id, &request.document)?;
        let compiled = compile_context(&request.document, SemanticLimits::default())
            .map_err(semantic_error)?;
        let content_hash = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
        let compiled_digest = content_hash.clone();
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        let now = now_millis();
        let seq = self
            .state
            .read()
            .map_err(lock_error)?
            .commit_seq
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))?;
        let context = ContextRecord {
            context_id: request.context_id.clone(),
            tenant_id: tenant.to_owned(),
            content_hash: content_hash.clone(),
            document: request.document.clone(),
            compiled_digest,
            processing_profile: cognivium_semantic::SEMANTIC_PROFILE.into(),
            generation: seq,
            registered_at: now,
            active: true,
        };
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: "context.register".into(),
            subject: request.actor.clone(),
            object_ids: vec![request.context_id.clone(), content_hash.clone()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: "context.registered".into(),
            aggregate_id: content_hash.clone(),
            commit_seq: seq,
            created_at: now,
        };
        let record = ManagementRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation: ManagementOperation::RegisterContext { context },
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Management(Box::new(record.clone()));
        self.wal.lock().map_err(lock_error)?.append(&durable)?;
        if publish_storage_record(&self.storage, &durable).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        if self.synchronize_indexes_after_commit(&state, seq).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ManagementResponse {
            commit_seq: seq,
            resource_id: content_hash,
            trace_id: audit.id,
            idempotent_replay: false,
        })
    }

    pub fn contexts(&self, tenant: &str) -> Result<Vec<ContextRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        let mut contexts: Vec<_> = state
            .contexts
            .values()
            .filter(|context| context.tenant_id == tenant)
            .cloned()
            .collect();
        contexts.sort_by_key(|context| context.generation);
        Ok(contexts)
    }

    pub fn process_semantic_document(
        &self,
        tenant: &str,
        request: &SemanticProcessRequest,
    ) -> Result<ProcessedDocument> {
        if tenant.trim().is_empty() {
            return Err(Error::Unauthorized);
        }
        if request.deadline_ms == 0 || request.deadline_ms > 30_000 {
            return Err(Error::InvalidInput(
                "deadline_ms must be within 1..30000".into(),
            ));
        }
        let state = self.state.read().map_err(lock_error)?;
        let context = state
            .contexts
            .get(&(tenant.to_owned(), request.context_hash.clone()))
            .filter(|context| context.active)
            .ok_or(Error::NotFound)?;
        let compiled = compile_context(&context.document, SemanticLimits::default())
            .map_err(semantic_error)?;
        let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
        if actual_digest != context.content_hash
            || (!context.compiled_digest.is_empty() && actual_digest != context.compiled_digest)
            || (!context.processing_profile.is_empty()
                && context.processing_profile != cognivium_semantic::SEMANTIC_PROFILE)
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "registered Context compiler proof does not match durable metadata".into(),
            });
        }
        process_document(
            &request.document,
            &compiled,
            SemanticLimits::default(),
            Deadline::after(Duration::from_millis(request.deadline_ms)),
        )
        .map_err(semantic_error)
    }

    pub fn register_shape_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ShapeSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(
            tenant,
            idempotency_key,
            &request.shape_set_id,
            &request.actor,
        )?;
        let compiled =
            compile_shapes(&request.document, SemanticLimits::default()).map_err(semantic_error)?;
        let content_hash = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        let state = self.state.read().map_err(lock_error)?;
        let generation = state
            .shape_sets
            .keys()
            .filter(|(owner, id, _)| owner == tenant && id == &request.shape_set_id)
            .map(|(_, _, generation)| *generation)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("ShapeSet generation exhausted".into()))?;
        drop(state);
        let shape_set = ShapeSetRecord {
            shape_set_id: request.shape_set_id.clone(),
            tenant_id: tenant.to_owned(),
            document: request.document.clone(),
            content_hash: content_hash.clone(),
            compiled_digest: content_hash,
            processing_profile: compiled.profile,
            generation,
            registered_at: now_millis(),
            active: false,
        };
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::RegisterShapeSet { shape_set },
            "shape_set.register",
            "shape_set.registered",
            &request.shape_set_id,
        )
    }

    pub fn activate_shape_set(
        &self,
        tenant: &str,
        shape_set_id: &str,
        idempotency_key: &str,
        request: &ShapeSetActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, shape_set_id, &request.actor)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self
            .state
            .read()
            .map_err(lock_error)?
            .management_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
        {
            let mut replay = response.clone();
            replay.idempotent_replay = true;
            return Ok(replay);
        }
        let state = self.state.read().map_err(lock_error)?;
        let key = (
            tenant.to_owned(),
            shape_set_id.to_owned(),
            request.generation,
        );
        if !state.shape_sets.contains_key(&key) {
            return Err(Error::NotFound);
        }
        let active = state
            .active_shape_sets
            .get(&(tenant.to_owned(), shape_set_id.to_owned()))
            .copied();
        if active != request.expected_active_generation {
            return Err(Error::Conflict("active ShapeSet generation changed".into()));
        }
        drop(state);
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::ActivateShapeSet {
                shape_set_id: shape_set_id.to_owned(),
                generation: request.generation,
                expected_active_generation: request.expected_active_generation,
            },
            "shape_set.activate",
            "shape_set.activated",
            shape_set_id,
        )
    }

    pub fn shape_sets(&self, tenant: &str) -> Result<Vec<ShapeSetRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .shape_sets
            .values()
            .filter(|shape_set| shape_set.tenant_id == tenant)
            .cloned()
            .collect())
    }

    pub fn register_ontology(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OntologyRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(
            tenant,
            idempotency_key,
            &request.ontology_id,
            &request.actor,
        )?;
        validate_semantic_deadline(request.deadline_ms)?;
        let compiled = compile_ontology(
            &request.document,
            SemanticLimits::default(),
            Deadline::after(Duration::from_millis(request.deadline_ms)),
        )
        .map_err(semantic_error)?;
        let content_hash = digest_string(&compiled.digest);
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let generation = next_schema_generation(
            state
                .ontologies
                .keys()
                .filter(|(owner, id, _)| owner == tenant && id == &request.ontology_id)
                .map(|(_, _, generation)| *generation),
            "Ontology",
        )?;
        drop(state);
        let ontology = OntologyRecord {
            ontology_id: request.ontology_id.clone(),
            tenant_id: tenant.into(),
            document: request.document.clone(),
            content_hash: content_hash.clone(),
            compiled_digest: content_hash,
            processing_profile: compiled.profile,
            generation,
            registered_at: now_millis(),
            active: false,
        };
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::RegisterOntology { ontology },
            "ontology.register",
            "ontology.registered",
            &request.ontology_id,
        )
    }

    pub fn activate_ontology(
        &self,
        tenant: &str,
        ontology_id: &str,
        idempotency_key: &str,
        request: &OntologyActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, ontology_id, &request.actor)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let key = (tenant.into(), ontology_id.into(), request.generation);
        if !state.ontologies.contains_key(&key) {
            return Err(Error::NotFound);
        }
        let active = state
            .active_ontologies
            .get(&(tenant.into(), ontology_id.into()))
            .copied();
        if active != request.expected_active_generation {
            return Err(Error::Conflict("active Ontology generation changed".into()));
        }
        drop(state);
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::ActivateOntology {
                ontology_id: ontology_id.into(),
                generation: request.generation,
                expected_active_generation: request.expected_active_generation,
            },
            "ontology.activate",
            "ontology.activated",
            ontology_id,
        )
    }

    pub fn ontologies(&self, tenant: &str) -> Result<Vec<OntologyRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .ontologies
            .values()
            .filter(|record| record.tenant_id == tenant)
            .cloned()
            .collect())
    }

    pub fn register_projection_set(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProjectionSetRegistrationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(
            tenant,
            idempotency_key,
            &request.projection_set_id,
            &request.actor,
        )?;
        let compiled = compile_projection(&request.document, SemanticLimits::default())
            .map_err(semantic_error)?;
        let content_hash = digest_string(&compiled.digest);
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let generation = next_schema_generation(
            state
                .projection_sets
                .keys()
                .filter(|(owner, id, _)| owner == tenant && id == &request.projection_set_id)
                .map(|(_, _, generation)| *generation),
            "ProjectionSet",
        )?;
        drop(state);
        let projection_set = ProjectionSetRecord {
            projection_set_id: request.projection_set_id.clone(),
            tenant_id: tenant.into(),
            document: request.document.clone(),
            content_hash: content_hash.clone(),
            compiled_digest: content_hash,
            processing_profile: compiled.profile,
            generation,
            registered_at: now_millis(),
            status: ProjectionGenerationStatus::Registered,
            build_snapshot: None,
            row_count: 0,
            failure_count: 0,
            result_digest: None,
        };
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::RegisterProjectionSet { projection_set },
            "projection_set.register",
            "projection_set.registered",
            &request.projection_set_id,
        )
    }

    pub fn projection_sets(&self, tenant: &str) -> Result<Vec<ProjectionSetRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .projection_sets
            .values()
            .filter(|record| record.tenant_id == tenant)
            .cloned()
            .collect())
    }

    pub fn build_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetBuildRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, projection_set_id, &request.actor)?;
        validate_semantic_deadline(request.deadline_ms)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let key = (tenant.into(), projection_set_id.into(), request.generation);
        let metadata = state.projection_sets.get(&key).ok_or(Error::NotFound)?;
        if metadata.status != ProjectionGenerationStatus::Registered {
            return Err(Error::Conflict(
                "ProjectionSet generation is not registered".into(),
            ));
        }
        let compiled = state
            .compiled_projection_sets
            .get(&key)
            .ok_or_else(|| corrupt_message("ProjectionSet compiled program is missing"))?;
        let snapshot_seq = state.commit_seq;
        let seq = next_sequence(&state)?;
        let (rows, failure_count) = project_snapshot(
            &state,
            tenant,
            projection_set_id,
            request.generation,
            compiled,
            seq,
            deadline,
        )?;
        let result_digest = projection_result_digest(&rows)?;
        drop(state);
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::BuildProjectionSet {
                projection_set_id: projection_set_id.into(),
                generation: request.generation,
                snapshot_seq,
                rows,
                failure_count,
                result_digest,
            },
            "projection_set.build",
            "projection_set.built",
            projection_set_id,
        )
    }

    pub fn activate_projection_set(
        &self,
        tenant: &str,
        projection_set_id: &str,
        idempotency_key: &str,
        request: &ProjectionSetActivationRequest,
    ) -> Result<ManagementResponse> {
        validate_schema_identity(tenant, idempotency_key, projection_set_id, &request.actor)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = management_replay(&self.state, tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let key = (tenant.into(), projection_set_id.into(), request.generation);
        let target = state.projection_sets.get(&key).ok_or(Error::NotFound)?;
        if !matches!(
            target.status,
            ProjectionGenerationStatus::Ready | ProjectionGenerationStatus::Retired
        ) {
            return Err(Error::Conflict(
                "ProjectionSet generation is not ready".into(),
            ));
        }
        let active = state
            .active_projection_sets
            .get(&(tenant.into(), projection_set_id.into()))
            .copied();
        if active != request.expected_active_generation {
            return Err(Error::Conflict(
                "active ProjectionSet generation changed".into(),
            ));
        }
        drop(state);
        self.commit_schema_management(
            tenant,
            idempotency_key,
            &request.actor,
            ManagementOperation::ActivateProjectionSet {
                projection_set_id: projection_set_id.into(),
                generation: request.generation,
                expected_active_generation: request.expected_active_generation,
            },
            "projection_set.activate",
            "projection_set.activated",
            projection_set_id,
        )
    }

    pub fn upsert_semantic_document(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &SemanticDocumentWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        validate_semantic_deadline(request.deadline_ms)?;
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, "semantic-document"));
        if id.trim().is_empty() || id.len() > 1_024 {
            return Err(Error::InvalidInput(
                "semantic document ID must contain 1..1024 bytes".into(),
            ));
        }
        let existing = state
            .semantic_documents
            .get(&id)
            .filter(|record| record.tenant_id == tenant);
        if state
            .semantic_documents
            .get(&id)
            .is_some_and(|record| record.tenant_id != tenant)
        {
            return Err(Error::NotFound);
        }
        let version = next_object_version(
            existing.map(|record| record.version),
            request.expected_version,
        )?;
        let context_record = state
            .contexts
            .get(&(tenant.into(), request.context_hash.clone()))
            .filter(|record| record.active)
            .ok_or(Error::NotFound)?;
        let context = compile_context(&context_record.document, SemanticLimits::default())
            .map_err(semantic_error)?;
        if digest_string(&context.digest) != context_record.compiled_digest {
            return Err(corrupt_message("Context compiler proof changed"));
        }
        let processed = process_document(
            &request.document,
            &context,
            SemanticLimits::default(),
            deadline,
        )
        .map_err(semantic_error)?;
        let shape_generations = validate_semantic_shapes(&state, tenant, &processed, deadline)?;
        let ontology_entry = active_ontology(&state, tenant, request.ontology_id.as_deref())?;
        let derived_kernel = ontology_entry
            .as_ref()
            .map(|(_, _, compiled)| {
                infer_document(&processed, compiled, SemanticLimits::default(), deadline)
                    .map_err(semantic_error)
            })
            .transpose()?
            .unwrap_or_default();
        let projection_entry =
            active_projection(&state, tenant, request.projection_set_id.as_deref())?;
        let (projected_kernel, projection_error_code) =
            if let Some((_, _, compiled)) = projection_entry.as_ref() {
                match execute_projection(
                    &processed,
                    ontology_entry.as_ref().map(|(_, _, value)| *value),
                    compiled,
                    SemanticLimits::default(),
                    deadline,
                ) {
                    Ok(rows) => (rows, None),
                    Err(error) => (Vec::new(), Some(error.code)),
                }
            } else {
                (Vec::new(), None)
            };
        let seq = next_sequence(&state)?;
        let derived = ontology_entry
            .as_ref()
            .map_or_else(Vec::new, |(record, _, _)| {
                derived_kernel
                    .into_iter()
                    .map(|statement| DerivedSemanticRecord {
                        tenant_id: tenant.into(),
                        semantic_document_id: id.clone(),
                        semantic_document_version: version,
                        ontology_id: record.ontology_id.clone(),
                        ontology_generation: record.generation,
                        statement,
                        system_from: seq,
                        system_to: None,
                    })
                    .collect()
            });
        let rows = projection_entry
            .as_ref()
            .map_or_else(Vec::new, |(record, _, _)| {
                projected_kernel
                    .into_iter()
                    .map(|row| TypedProjectionRecord {
                        tenant_id: tenant.into(),
                        semantic_document_id: id.clone(),
                        semantic_document_version: version,
                        projection_set_id: record.projection_set_id.clone(),
                        projection_generation: record.generation,
                        row,
                        system_from: seq,
                        system_to: None,
                    })
                    .collect()
            });
        let document = SemanticDocumentRecord {
            id: id.clone(),
            tenant_id: tenant.into(),
            source_document: request.document.clone(),
            context_hash: request.context_hash.clone(),
            context_generation: context_record.generation,
            processed,
            shape_generations,
            ontology_id: ontology_entry
                .as_ref()
                .map(|(record, _, _)| record.ontology_id.clone()),
            ontology_generation: ontology_entry
                .as_ref()
                .map(|(record, _, _)| record.generation),
            ontology_digest: ontology_entry
                .as_ref()
                .map(|(_, compiled, _)| digest_string(compiled)),
            projection_set_id: projection_entry
                .as_ref()
                .map(|(record, _, _)| record.projection_set_id.clone()),
            projection_generation: projection_entry
                .as_ref()
                .map(|(record, _, _)| record.generation),
            projection_digest: projection_entry
                .as_ref()
                .map(|(_, compiled, _)| digest_string(compiled)),
            projection_status: if projection_entry.is_none() {
                SemanticProjectionStatus::NotRequested
            } else if projection_error_code.is_some() {
                SemanticProjectionStatus::Failed
            } else {
                SemanticProjectionStatus::Succeeded
            },
            projection_error_code,
            version,
            system_from: seq,
            system_to: None,
            deleted: false,
        };
        drop(state);
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::UpsertSemanticDocument {
                document: Box::new(document),
                derived,
                rows,
            },
            "semantic_document.upsert",
            "semantic_document.changed",
            &id,
            version,
        )
    }

    pub fn semantic_document(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<SemanticDocumentRecord> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        state
            .semantic_document_versions
            .iter()
            .rev()
            .find(|record| {
                record.tenant_id == tenant
                    && record.id == id
                    && record.system_from <= snapshot
                    && record.system_to.is_none_or(|end| snapshot < end)
                    && !record.deleted
            })
            .cloned()
            .ok_or(Error::NotFound)
    }

    pub fn semantic_derived(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<Vec<DerivedSemanticRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        if !state.semantic_document_versions.iter().any(|record| {
            record.tenant_id == tenant
                && record.id == id
                && record.system_from <= snapshot
                && record.system_to.is_none_or(|end| snapshot < end)
                && !record.deleted
        }) {
            return Err(Error::NotFound);
        }
        Ok(state
            .derived_semantics
            .iter()
            .filter(|record| {
                record.tenant_id == tenant
                    && record.semantic_document_id == id
                    && record.system_from <= snapshot
                    && record.system_to.is_none_or(|end| snapshot < end)
            })
            .cloned()
            .collect())
    }

    pub fn projection_rows(
        &self,
        tenant: &str,
        projection_set_id: &str,
        generation: Option<u64>,
    ) -> Result<Vec<TypedProjectionRecord>> {
        let state = self.state.read().map_err(lock_error)?;
        let generation = generation.or_else(|| {
            state
                .active_projection_sets
                .get(&(tenant.into(), projection_set_id.into()))
                .copied()
        });
        let generation = generation.ok_or(Error::NotFound)?;
        if !state.projection_sets.contains_key(&(
            tenant.into(),
            projection_set_id.into(),
            generation,
        )) {
            return Err(Error::NotFound);
        }
        Ok(state
            .projection_rows
            .iter()
            .filter(|record| {
                record.tenant_id == tenant
                    && record.projection_set_id == projection_set_id
                    && record.projection_generation == generation
                    && record.system_to.is_none()
            })
            .cloned()
            .collect())
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_schema_management(
        &self,
        tenant: &str,
        idempotency_key: &str,
        actor: &str,
        operation: ManagementOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
    ) -> Result<ManagementResponse> {
        let state = self.state.read().map_err(lock_error)?;
        let seq = next_sequence(&state)?;
        drop(state);
        let now = now_millis();
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: action.into(),
            subject: actor.into(),
            object_ids: vec![aggregate_id.into()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: event_type.into(),
            aggregate_id: aggregate_id.into(),
            commit_seq: seq,
            created_at: now,
        };
        let record = ManagementRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation,
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Management(Box::new(record.clone()));
        self.wal.lock().map_err(lock_error)?.append(&durable)?;
        if publish_storage_record(&self.storage, &durable).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        let mut state = self.state.write().map_err(lock_error)?;
        apply_management_record(&mut state, record)?;
        if self.synchronize_indexes_after_commit(&state, seq).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ManagementResponse {
            commit_seq: seq,
            resource_id: aggregate_id.into(),
            trace_id: audit.id,
            idempotent_replay: false,
        })
    }

    pub fn upsert_resource(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ResourceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.payload.validate().map_err(resource_error)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        validate_resource_references(&state, tenant, &request.payload)?;
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, request.payload.type_name()));
        validate_resource_shapes(&state, tenant, &id, request)?;
        if state
            .resources
            .get(&id)
            .is_some_and(|item| item.tenant_id != tenant)
        {
            return Err(Error::NotFound);
        }
        let existing = state
            .resources
            .get(&id)
            .filter(|item| item.tenant_id == tenant);
        let version = match (existing, request.expected_version) {
            (None, None) => 1,
            (Some(item), Some(expected)) if !item.deleted && item.version == expected => {
                expected + 1
            }
            (None, Some(_)) => return Err(Error::NotFound),
            _ => return Err(Error::Conflict("resource expected_version mismatch".into())),
        };
        validate_entity_identity(&state, tenant, &id, &request.payload)?;
        let seq = next_sequence(&state)?;
        drop(state);
        let object = ResourceObject {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            payload: request.payload.clone(),
            attributes: request.attributes.clone(),
            version,
            system_from: seq,
            system_to: None,
            deleted: false,
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::UpsertResource { object },
            "resource.upsert",
            "resource.changed",
            &id,
            version,
        )
    }

    pub fn delete_resource(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let current = state
            .resources
            .get(id)
            .filter(|item| item.tenant_id == tenant && !item.deleted)
            .cloned()
            .ok_or(Error::NotFound)?;
        if current.version != request.expected_version {
            return Err(Error::Conflict("resource expected_version mismatch".into()));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let object = ResourceObject {
            version: current.version + 1,
            system_from: seq,
            system_to: None,
            deleted: true,
            ..current
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::DeleteResource { object },
            "resource.delete",
            "resource.deleted",
            id,
            request.expected_version + 1,
        )
    }

    pub fn resource(
        &self,
        tenant: &str,
        id: &str,
        snapshot_seq: Option<u64>,
    ) -> Result<ResourceObject> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        state
            .resource_versions
            .iter()
            .rev()
            .find(|item| {
                item.id == id
                    && item.tenant_id == tenant
                    && item.system_from <= snapshot
                    && item.system_to.is_none_or(|end| snapshot < end)
                    && !item.deleted
            })
            .cloned()
            .ok_or(Error::NotFound)
    }

    pub fn search_resources(
        &self,
        tenant: &str,
        request: &ResourceSearchRequest,
    ) -> Result<Vec<ResourceObject>> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = request.snapshot_seq.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        let limit = request.limit.clamp(1, 10_000);
        let query = resource_query(tenant, snapshot, limit, &request.filter)?;
        let candidate_ids = if snapshot == state.commit_seq {
            let mut budget = ResourceBudget::new(
                limit.saturating_mul(4).max(100),
                8 * 1024 * 1024,
                Deadline::after(Duration::from_millis(100)),
            );
            self.resource_index
                .read()
                .map_err(lock_error)?
                .search(&query, &mut budget)
                .ok()
                .map(|candidates| {
                    candidates
                        .ids
                        .iter()
                        .map(|id| id.as_str().to_owned())
                        .collect::<std::collections::BTreeSet<_>>()
                })
        } else {
            None
        };
        let mut values: Vec<_> = state
            .resource_versions
            .iter()
            .filter(|item| {
                item.tenant_id == tenant
                    && item.system_from <= snapshot
                    && item.system_to.is_none_or(|end| snapshot < end)
                    && !item.deleted
                    && candidate_ids
                        .as_ref()
                        .is_none_or(|ids| ids.contains(&item.id))
                    && resource_matches(item, &request.filter)
            })
            .cloned()
            .collect();
        values.sort_by(|left, right| left.id.cmp(&right.id));
        values.truncate(limit);
        Ok(values)
    }

    pub fn upsert_memory(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &MemoryWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let now = now_millis();
        request.validate(now).map_err(resource_error)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        for provenance_id in &request.provenance_ids {
            if state
                .provenance
                .get(provenance_id)
                .is_none_or(|item| item.tenant_id != tenant)
            {
                return Err(Error::InvalidInput(
                    "memory provenance reference does not exist in tenant".into(),
                ));
            }
        }
        let id = request
            .id
            .clone()
            .unwrap_or_else(|| resource_id(tenant, "memory"));
        if state
            .memories
            .get(&id)
            .is_some_and(|item| item.tenant_id != tenant)
        {
            return Err(Error::NotFound);
        }
        let existing = state
            .memories
            .get(&id)
            .filter(|item| item.tenant_id == tenant);
        let version = match (existing, request.expected_version) {
            (None, None) => 1,
            (Some(item), Some(expected)) if !item.deleted && item.version == expected => {
                expected + 1
            }
            (None, Some(_)) => return Err(Error::NotFound),
            _ => return Err(Error::Conflict("memory expected_version mismatch".into())),
        };
        let seq = next_sequence(&state)?;
        drop(state);
        let memory = MemoryRecord {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            kind: request.kind,
            agent_id: request.agent_id.clone(),
            content: request.content.clone(),
            text: request.text.clone(),
            source_digest: request.source_digest.clone(),
            provenance_ids: request.provenance_ids.clone(),
            expires_at: request.expires_at,
            version,
            system_from: seq,
            system_to: None,
            deleted: false,
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::UpsertMemory { memory },
            "memory.upsert",
            "memory.changed",
            &id,
            version,
        )
    }

    pub fn memories(&self, tenant: &str, agent_id: Option<&str>) -> Result<Vec<MemoryRecord>> {
        let now = now_millis();
        let state = self.state.read().map_err(lock_error)?;
        let mut values: Vec<_> = state
            .memories
            .values()
            .filter(|item| {
                item.tenant_id == tenant
                    && !item.deleted
                    && item.expires_at.is_none_or(|expiry| now < expiry)
                    && agent_id.is_none_or(|expected| item.agent_id == expected)
            })
            .cloned()
            .collect();
        values.sort_by(|left, right| left.id.cmp(&right.id));
        Ok(values)
    }

    pub fn delete_memory(
        &self,
        tenant: &str,
        id: &str,
        idempotency_key: &str,
        request: &DeleteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let current = state
            .memories
            .get(id)
            .filter(|item| item.tenant_id == tenant && !item.deleted)
            .cloned()
            .ok_or(Error::NotFound)?;
        if current.version != request.expected_version {
            return Err(Error::Conflict("memory expected_version mismatch".into()));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let memory = MemoryRecord {
            version: current.version + 1,
            system_from: seq,
            system_to: None,
            deleted: true,
            ..current
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::DeleteMemory { memory },
            "memory.delete",
            "memory.deleted",
            id,
            request.expected_version + 1,
        )
    }

    pub fn register_provenance(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ProvenanceWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.validate().map_err(resource_error)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        if state.provenance.values().any(|item| {
            item.tenant_id == tenant
                && item.kind == request.kind
                && item.external_id == request.external_id
                && item.version == request.version
        }) {
            return Err(Error::Conflict(
                "provenance kind/external_id/version already exists".into(),
            ));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let id = resource_id(tenant, "provenance");
        let reference = ExternalProvenanceRef {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            kind: request.kind.clone(),
            external_id: request.external_id.clone(),
            version: request.version.clone(),
            digest: request.digest.clone(),
            uri: request.uri.clone(),
            producer_system: request.producer_system.clone(),
            commit_seq: seq,
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::RegisterProvenance { reference },
            "provenance.register",
            "provenance.registered",
            &id,
            1,
        )
    }

    pub fn record_execution(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &ExecutionReceiptWriteRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        request.validate().map_err(resource_error)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        for id in &request.external_provenance_ids {
            if state
                .provenance
                .get(id)
                .is_none_or(|item| item.tenant_id != tenant)
            {
                return Err(Error::InvalidInput(
                    "execution provenance reference does not exist in tenant".into(),
                ));
            }
        }
        if request
            .knowledge_snapshot
            .is_some_and(|snapshot| snapshot > state.commit_seq)
        {
            return Err(Error::InvalidInput(
                "execution knowledge snapshot is newer than durable head".into(),
            ));
        }
        if state
            .receipts
            .values()
            .any(|item| item.tenant_id == tenant && item.invocation_id == request.invocation_id)
        {
            return Err(Error::Conflict("invocation ID already exists".into()));
        }
        let seq = next_sequence(&state)?;
        drop(state);
        let id = resource_id(tenant, "execution");
        let receipt = ExecutionReceipt {
            id: id.clone(),
            tenant_id: tenant.to_owned(),
            invocation_id: request.invocation_id.clone(),
            producer_system: request.producer_system.clone(),
            started_at: request.started_at,
            finished_at: request.finished_at,
            input_digest: request.input_digest.clone(),
            output_digest: request.output_digest.clone(),
            external_provenance_ids: request.external_provenance_ids.clone(),
            knowledge_snapshot: request.knowledge_snapshot,
            status: request.status.clone(),
            signature: request.signature.clone(),
            commit_seq: seq,
        };
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::RecordExecution { receipt },
            "execution.record",
            "execution.recorded",
            &id,
            1,
        )
    }

    pub fn provenance_ref(&self, tenant: &str, id: &str) -> Result<ExternalProvenanceRef> {
        self.state
            .read()
            .map_err(lock_error)?
            .provenance
            .get(id)
            .filter(|item| item.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }

    pub fn execution_receipt(&self, tenant: &str, id: &str) -> Result<ExecutionReceipt> {
        self.state
            .read()
            .map_err(lock_error)?
            .receipts
            .get(id)
            .filter(|item| item.tenant_id == tenant)
            .cloned()
            .ok_or(Error::NotFound)
    }

    pub fn outbox_for_consumer(
        &self,
        tenant: &str,
        consumer: &str,
        after_seq: Option<u64>,
        limit: usize,
    ) -> Result<Vec<OutboxEvent>> {
        if consumer.trim().is_empty() || consumer.len() > 512 {
            return Err(Error::InvalidInput(
                "consumer must contain 1..512 bytes".into(),
            ));
        }
        let state = self.state.read().map_err(lock_error)?;
        let cursor = state
            .outbox_cursors
            .get(&(tenant.to_owned(), consumer.to_owned()))
            .map_or(0, |item| item.acknowledged_seq);
        let start = after_seq.map_or(cursor, |requested| requested.max(cursor));
        Ok(state
            .outbox
            .iter()
            .filter(|item| item.tenant_id == tenant && item.commit_seq > start)
            .take(limit.min(10_000))
            .cloned()
            .collect())
    }

    pub fn ack_outbox(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &OutboxAckRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_integration_identity(tenant, idempotency_key)?;
        if request.consumer.trim().is_empty() || request.consumer.len() > 512 {
            return Err(Error::InvalidInput(
                "consumer must contain 1..512 bytes".into(),
            ));
        }
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let state = self.state.read().map_err(lock_error)?;
        let current = state
            .outbox_cursors
            .get(&(tenant.to_owned(), request.consumer.clone()))
            .map_or(0, |item| item.acknowledged_seq);
        if request.acknowledged_seq < current || request.acknowledged_seq > state.commit_seq {
            return Err(Error::Conflict(
                "outbox acknowledgement must be monotonic and not exceed durable head".into(),
            ));
        }
        drop(state);
        self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::AckOutbox {
                consumer: request.consumer.clone(),
                acknowledged_seq: request.acknowledged_seq,
            },
            "outbox.ack",
            "",
            &format!("outbox-cursor:{}", request.consumer),
            request.acknowledged_seq,
        )
    }

    pub fn build_index_generation(
        &self,
        tenant: &str,
        idempotency_key: &str,
        request: &IndexBuildRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let index_id = IndexId::parse(&request.index_id).map_err(index_error)?;
        let provider_id = ProviderId::parse(&request.provider).map_err(index_error)?;
        let domain = index_domain(&index_id, &provider_id)?;
        let provider = self
            .index_registry
            .provider(&provider_id)
            .map_err(index_error)?;
        let config = serde_json::to_vec(&request.config)?;
        let config_digest = provider.validate(&config).map_err(index_error)?;
        let state = self.state.read().map_err(lock_error)?;
        let generation = state
            .index_catalog
            .records(&index_id)
            .map_err(index_error)?
            .into_iter()
            .map(|record| record.descriptor.generation.0)
            .max()
            .unwrap_or(1)
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("index generation exhausted".into()))?;
        let commit_seq = next_sequence(&state)?;
        let descriptor = IndexDescriptor {
            id: index_id.clone(),
            provider: provider_id,
            domain,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(generation),
            config_digest,
        };
        let output = build_shadow_index(&state, &self.index_registry, descriptor.clone(), &config)?;
        let artifact_base_watermark = output.index.watermark();
        let verification = output.verification;
        let mut published_key = None;
        let (index, artifact) = if output.artifact_files.is_empty() {
            (output.index, None)
        } else {
            let key = ArtifactKey {
                index_id: index_id.clone(),
                generation: Generation(generation),
            };
            let manifest = self
                .artifact_store
                .publish(
                    ArtifactManifestSeed {
                        format: descriptor.format,
                        key: key.clone(),
                        provider: descriptor.provider.clone(),
                        descriptor_digest: descriptor_digest(&descriptor).map_err(index_error)?,
                        config_digest: descriptor.config_digest.clone(),
                        watermark: artifact_base_watermark,
                    },
                    output.artifact_files,
                )
                .map_err(index_error)?;
            published_key = Some(key.clone());
            let snapshot = match self.artifact_store.open(&key, &manifest.manifest_digest) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    self.quarantine_artifact(&key, "post-publish open failed");
                    return Err(index_error(error));
                }
            };
            let reopened = match provider.open(descriptor.clone(), &config, snapshot) {
                Ok(index) => index,
                Err(error) => {
                    self.quarantine_artifact(&key, "post-publish provider verify failed");
                    return Err(index_error(error));
                }
            };
            self.metrics
                .index_artifact_opens
                .fetch_add(1, Ordering::Relaxed);
            (
                reopened,
                Some(GenerationArtifact {
                    manifest_digest: manifest.manifest_digest,
                    watermark: artifact_base_watermark,
                    total_bytes: manifest.body.total_bytes,
                    verification,
                }),
            )
        };
        if let Err(error) = index
            .apply(&[noop_index_delta(commit_seq)?])
            .and_then(|_| index.verify())
        {
            if let Some(key) = &published_key {
                self.quarantine_artifact(key, "post-publish catch-up or verification failed");
            }
            return Err(index_error(error));
        }
        let record = GenerationRecord {
            descriptor,
            provider_config: config,
            state: LifecycleState::Ready,
            target_seq: CommitSeq(commit_seq),
            watermark: index.watermark(),
            artifact,
            activated_at: None,
            retired_at: None,
            reclaimed_at: None,
            failure_code: None,
        };
        drop(state);
        let index: Arc<dyn MutableIndex> = Arc::from(index);
        self.retained_indexes
            .lock()
            .map_err(lock_error)?
            .insert((index_id.clone(), Generation(generation)), index);
        let result = self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::PublishIndexGeneration { generation: record },
            "index.generation.build",
            "index.generation.ready",
            index_id.as_str(),
            generation,
        );
        if result.is_err() {
            self.retained_indexes
                .lock()
                .map_err(lock_error)?
                .remove(&(index_id, Generation(generation)));
            if let Some(key) = published_key {
                self.quarantine_artifact(&key, "catalog commit failed");
            }
        }
        result
    }

    pub fn activate_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexActivationRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        let generation = Generation(request.generation);
        let state = self.state.read().map_err(lock_error)?;
        let active = state
            .index_catalog
            .active(&index_id)
            .map_err(index_error)?
            .map(|record| record.descriptor.generation);
        let expected_matches = if active.is_none() {
            matches!(request.expected_active_generation, None | Some(1))
        } else {
            active.map(|value| value.0) == request.expected_active_generation
        };
        if !expected_matches {
            return Err(Error::Conflict("active index generation changed".into()));
        }
        let target = state
            .index_catalog
            .get(&index_id, generation)
            .map_err(index_error)?
            .filter(|record| record.state == LifecycleState::Ready)
            .ok_or_else(|| Error::Conflict("target index generation is not ready".into()))?;
        let commit_seq = next_sequence(&state)?;
        let index = self.index_handle_or_rebuild(&state, &target)?;
        index
            .apply(&[noop_index_delta(commit_seq)?])
            .map_err(index_error)?;
        index.verify().map_err(index_error)?;
        drop(state);
        self.retained_indexes
            .lock()
            .map_err(lock_error)?
            .insert((index_id.clone(), generation), index.clone());
        let activation = IndexActivation {
            index_id: index_id.clone(),
            previous: active,
            current: generation,
            commit_seq: CommitSeq(commit_seq),
        };
        let response = self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::ActivateIndexGeneration { activation },
            "index.generation.activate",
            "index.generation.activated",
            index_id.as_str(),
            generation.0,
        )?;
        self.set_active_index(&index_id, index)?;
        Ok(response)
    }

    pub fn rollback_index_generation(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexRollbackRequest,
    ) -> Result<ManagedWriteResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(response) = self.integration_replay(tenant, idempotency_key)? {
            return Ok(response);
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        let target_generation = Generation(request.target_generation);
        let expected_active = Generation(request.expected_active_generation);
        let state = self.state.read().map_err(lock_error)?;
        let active = state
            .index_catalog
            .active(&index_id)
            .map_err(index_error)?
            .map(|record| record.descriptor.generation);
        if active != Some(expected_active) {
            return Err(Error::Conflict("active index generation changed".into()));
        }
        let target = state
            .index_catalog
            .get(&index_id, target_generation)
            .map_err(index_error)?
            .filter(|record| record.state == LifecycleState::Retired)
            .ok_or_else(|| Error::Conflict("rollback generation is not retained".into()))?;
        let commit_seq = next_sequence(&state)?;
        let index = self.index_handle_or_rebuild(&state, &target)?;
        index
            .apply(&[noop_index_delta(commit_seq)?])
            .map_err(index_error)?;
        index.verify().map_err(index_error)?;
        drop(state);
        self.retained_indexes
            .lock()
            .map_err(lock_error)?
            .insert((index_id.clone(), target_generation), index.clone());
        let activation = IndexActivation {
            index_id: index_id.clone(),
            previous: Some(expected_active),
            current: target_generation,
            commit_seq: CommitSeq(commit_seq),
        };
        let response = self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::RollbackIndexGeneration { activation },
            "index.generation.rollback",
            "index.generation.rolled_back",
            index_id.as_str(),
            target_generation.0,
        )?;
        self.set_active_index(&index_id, index)?;
        Ok(response)
    }

    pub fn reclaim_index_generations(
        &self,
        tenant: &str,
        index_id: &str,
        idempotency_key: &str,
        request: &IndexReclaimRequest,
    ) -> Result<IndexReclaimResponse> {
        validate_index_admin(tenant, idempotency_key)?;
        if request.retain_retired_generations > 64
            || request.max_reclaims == 0
            || request.max_reclaims > 256
            || !(3_600..=31_536_000).contains(&request.quarantine_grace_seconds)
        {
            return Err(Error::InvalidInput(
                "index reclamation policy is outside allowed bounds".into(),
            ));
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        if !matches!(
            index_id.as_str(),
            "claim-current" | "claim-fulltext" | "claim-vector" | "resource-current"
        ) {
            return Err(Error::InvalidInput("unknown logical index".into()));
        }
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        if let Some(transaction) = self.integration_replay(tenant, idempotency_key)? {
            let reclaimed_generations = self
                .state
                .read()
                .map_err(lock_error)?
                .index_catalog
                .records(&index_id)
                .map_err(index_error)?
                .into_iter()
                .filter(|record| record.reclaimed_at == Some(CommitSeq(transaction.commit_seq)))
                .map(|record| record.descriptor.generation.0)
                .collect();
            return self.finish_index_reclamation(
                transaction,
                &index_id,
                reclaimed_generations,
                Vec::new(),
                0,
                request.quarantine_grace_seconds,
            );
        }

        let state = self.state.read().map_err(lock_error)?;
        let mut retired = state
            .index_catalog
            .records(&index_id)
            .map_err(index_error)?
            .into_iter()
            .filter(|record| record.state == LifecycleState::Retired)
            .collect::<Vec<_>>();
        retired.sort_by(|left, right| right.descriptor.generation.cmp(&left.descriptor.generation));
        let mut retained_by_policy = retired.len().min(request.retain_retired_generations);
        let mut eligible = Vec::new();
        let mut leased = Vec::new();
        let handles = self.retained_indexes.lock().map_err(lock_error)?;
        for record in retired.into_iter().skip(request.retain_retired_generations) {
            let retired_at = record
                .retired_at
                .ok_or_else(|| corrupt_message("retired index generation has no retirement"))?;
            if state.commit_seq.saturating_sub(retired_at.0) < request.minimum_retired_commits
                || eligible.len() >= request.max_reclaims
            {
                retained_by_policy = retained_by_policy.saturating_add(1);
                continue;
            }
            let key = (index_id.clone(), record.descriptor.generation);
            if handles
                .get(&key)
                .is_some_and(|handle| Arc::strong_count(handle) > 1)
            {
                leased.push(record.descriptor.generation.0);
            } else {
                eligible.push(record.descriptor.generation);
            }
        }
        drop(handles);
        let commit_seq = next_sequence(&state)?;
        drop(state);
        let reclamation = IndexReclamation {
            index_id: index_id.clone(),
            generations: eligible.clone(),
            commit_seq: CommitSeq(commit_seq),
        };
        let transaction = self.commit_integration(
            tenant,
            idempotency_key,
            IntegrationOperation::ReclaimIndexGenerations { reclamation },
            "index.generation.reclaim",
            "index.generation.reclaimed",
            index_id.as_str(),
            u64::try_from(eligible.len()).unwrap_or(u64::MAX),
        )?;
        let reclaimed_generations = eligible.iter().map(|value| value.0).collect::<Vec<_>>();
        let mut handles = self.retained_indexes.lock().map_err(lock_error)?;
        for generation in &eligible {
            handles.remove(&(index_id.clone(), *generation));
        }
        drop(handles);
        self.metrics.index_generations_reclaimed.fetch_add(
            u64::try_from(eligible.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.metrics.index_reclaim_lease_skips.fetch_add(
            u64::try_from(leased.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.finish_index_reclamation(
            transaction,
            &index_id,
            reclaimed_generations,
            leased,
            retained_by_policy,
            request.quarantine_grace_seconds,
        )
    }

    fn finish_index_reclamation(
        &self,
        transaction: ManagedWriteResponse,
        index_id: &IndexId,
        reclaimed_generations: Vec<u64>,
        leased_generations: Vec<u64>,
        retained_by_policy: usize,
        quarantine_grace_seconds: u64,
    ) -> Result<IndexReclaimResponse> {
        let state = self.state.read().map_err(lock_error)?;
        let reconciliation =
            reconcile_reclaimed_artifacts(&state, &self.artifact_store, Some(index_id))
                .map_err(index_error)?;
        drop(state);
        self.metrics
            .index_artifact_quarantines
            .fetch_add(reconciliation.quarantined, Ordering::Relaxed);
        self.metrics
            .index_artifact_physical_pending
            .fetch_add(reconciliation.physical_pending, Ordering::Relaxed);
        let now = u64::try_from(now_millis()).unwrap_or(0);
        let before = now.saturating_sub(quarantine_grace_seconds.saturating_mul(1_000));
        let (quarantine_purged, purged_bytes, sweep_pending) = self
            .artifact_store
            .sweep_quarantine(before, 256)
            .map_or((0, 0, 1_usize), |report| {
                (report.purged, report.purged_bytes, 0)
            });
        if sweep_pending > 0 {
            self.metrics
                .index_artifact_physical_pending
                .fetch_add(1, Ordering::Relaxed);
        }
        self.metrics
            .index_quarantine_purged
            .fetch_add(u64::from(quarantine_purged), Ordering::Relaxed);
        self.metrics
            .index_quarantine_purged_bytes
            .fetch_add(purged_bytes, Ordering::Relaxed);
        Ok(IndexReclaimResponse {
            transaction,
            reclaimed_generations,
            leased_generations,
            retained_by_policy,
            physical_pending: usize::try_from(reconciliation.physical_pending)
                .unwrap_or(usize::MAX)
                .saturating_add(sweep_pending),
            quarantined_bytes: reconciliation.quarantined_bytes,
            quarantine_purged,
            purged_bytes,
        })
    }

    pub fn index_generations(&self, tenant: &str, index_id: &str) -> Result<Vec<GenerationRecord>> {
        if tenant != "system" {
            return Err(Error::Forbidden);
        }
        let index_id = IndexId::parse(index_id).map_err(index_error)?;
        self.state
            .read()
            .map_err(lock_error)?
            .index_catalog
            .records(&index_id)
            .map_err(index_error)
    }

    pub fn index_health(&self, tenant: &str) -> Result<Vec<IndexHealthRecord>> {
        if tenant != "system" {
            return Err(Error::Forbidden);
        }
        let state = self.state.read().map_err(lock_error)?;
        let queue = self.rebuild_queue.lock().map_err(lock_error)?.clone();
        let runtime = [
            (
                "claim-fulltext",
                self.claim_index.read().map_err(lock_error)?.clone(),
            ),
            (
                "claim-vector",
                self.claim_vector_index.read().map_err(lock_error)?.clone(),
            ),
            (
                "resource-current",
                self.resource_index.read().map_err(lock_error)?.clone(),
            ),
        ];
        runtime
            .into_iter()
            .map(|(name, runtime)| {
                let index_id = IndexId::parse(name).map_err(index_error)?;
                let catalog = state.index_catalog.active(&index_id).map_err(index_error)?;
                let pending = queue.get(&index_id);
                Ok(IndexHealthRecord {
                    index_id: name.into(),
                    status: pending.map_or(IndexHealthStatus::Healthy, |value| value.status),
                    runtime_generation: runtime.descriptor().generation.0,
                    runtime_watermark: runtime.watermark().delta_seq.0,
                    catalog_generation: catalog
                        .as_ref()
                        .map(|record| record.descriptor.generation.0),
                    catalog_watermark: catalog.as_ref().map(|record| record.watermark.delta_seq.0),
                    reason_code: pending.map(|value| value.reason_code.clone()),
                    trigger_seq: pending.map(|value| value.trigger_seq),
                    attempts: pending.map_or(0, |value| value.attempts),
                    next_retry_at: pending.map(|value| value.next_retry_at),
                })
            })
            .collect()
    }

    pub fn run_index_maintenance(&self, tenant: &str) -> Result<IndexMaintenanceResponse> {
        if tenant != "system" {
            return Err(Error::Forbidden);
        }
        let pending = {
            let mut queue = self.rebuild_queue.lock().map_err(lock_error)?;
            let now = now_millis();
            let Some(index_id) = queue
                .iter()
                .find(|(_, pending)| {
                    pending.status != IndexHealthStatus::Blocked && pending.next_retry_at <= now
                })
                .map(|(index_id, _)| index_id.clone())
            else {
                return Ok(IndexMaintenanceResponse {
                    attempted: false,
                    index_id: None,
                    previous_generation: None,
                    current_generation: None,
                    success: true,
                    reason_code: None,
                });
            };
            let pending = queue
                .get_mut(&index_id)
                .expect("selected queue item exists");
            pending.status = IndexHealthStatus::Rebuilding;
            pending.attempts = pending.attempts.saturating_add(1);
            (index_id, pending.clone())
        };
        self.metrics
            .index_rebuild_attempts
            .fetch_add(1, Ordering::Relaxed);
        let (index_id, pending) = pending;
        let prepared = (|| -> Result<(Generation, Generation)> {
            let state = self.state.read().map_err(lock_error)?;
            let active = state
                .index_catalog
                .active(&index_id)
                .map_err(index_error)?
                .ok_or_else(|| Error::Conflict("rebuild target has no active generation".into()))?;
            let active_generation = active.descriptor.generation;
            let ready = state
                .index_catalog
                .records(&index_id)
                .map_err(index_error)?
                .into_iter()
                .filter(|record| {
                    record.state == LifecycleState::Ready
                        && record.descriptor.generation > active_generation
                        && record.descriptor.provider == active.descriptor.provider
                        && record.provider_config == active.provider_config
                })
                .max_by_key(|record| record.descriptor.generation);
            drop(state);
            let target = if let Some(ready) = ready {
                ready.descriptor.generation
            } else {
                let config = serde_json::from_slice(&active.provider_config)?;
                let response = self.build_index_generation(
                    "system",
                    &format!(
                        "auto-index/{}/{}/{}/build",
                        index_id.as_str(),
                        active_generation.0,
                        pending.trigger_seq
                    ),
                    &IndexBuildRequest {
                        index_id: index_id.as_str().into(),
                        provider: active.descriptor.provider.as_str().into(),
                        config,
                    },
                )?;
                Generation(response.version)
            };
            self.activate_index_generation(
                "system",
                index_id.as_str(),
                &format!(
                    "auto-index/{}/{}/{}/activate/{}",
                    index_id.as_str(),
                    active_generation.0,
                    pending.trigger_seq,
                    target.0
                ),
                &IndexActivationRequest {
                    generation: target.0,
                    expected_active_generation: Some(active_generation.0),
                },
            )?;
            Ok((active_generation, target))
        })();
        match prepared {
            Ok((previous, current)) => {
                self.rebuild_queue
                    .lock()
                    .map_err(lock_error)?
                    .remove(&index_id);
                self.metrics
                    .index_rebuild_successes
                    .fetch_add(1, Ordering::Relaxed);
                Ok(IndexMaintenanceResponse {
                    attempted: true,
                    index_id: Some(index_id.as_str().into()),
                    previous_generation: Some(previous.0),
                    current_generation: Some(current.0),
                    success: true,
                    reason_code: None,
                })
            }
            Err(error) => {
                let reason = maintenance_error_code(&error).to_owned();
                if let Some(item) = self
                    .rebuild_queue
                    .lock()
                    .map_err(lock_error)?
                    .get_mut(&index_id)
                {
                    item.reason_code.clone_from(&reason);
                    item.status = if matches!(error, Error::InvalidInput(_)) {
                        IndexHealthStatus::Blocked
                    } else {
                        IndexHealthStatus::RebuildPending
                    };
                    let exponent = item.attempts.min(8);
                    let delay = 1_000_i64.saturating_mul(1_i64 << exponent);
                    item.next_retry_at = now_millis().saturating_add(delay.min(300_000));
                }
                self.metrics
                    .index_rebuild_failures
                    .fetch_add(1, Ordering::Relaxed);
                Ok(IndexMaintenanceResponse {
                    attempted: true,
                    index_id: Some(index_id.as_str().into()),
                    previous_generation: None,
                    current_generation: None,
                    success: false,
                    reason_code: Some(reason),
                })
            }
        }
    }

    pub fn query(&self, tenant: &str, request: &QueryRequest) -> Result<QueryResponse> {
        if tenant.trim().is_empty() {
            return Err(Error::Unauthorized);
        }
        if request.consistency != "strict" {
            return Err(Error::InvalidInput(
                "query v1 supports only strict consistency".into(),
            ));
        }
        if request.deadline_ms == 0 || request.deadline_ms > 30_000 {
            return Err(Error::InvalidInput(
                "deadline_ms must be within 1..30000".into(),
            ));
        }
        if request.max_scan_rows == 0 || request.max_scan_rows > 10_000_000 {
            return Err(Error::InvalidInput(
                "max_scan_rows must be within 1..10000000".into(),
            ));
        }
        if request.max_join_build_rows == 0 || request.max_join_build_rows > 1_000_000 {
            return Err(Error::InvalidInput(
                "max_join_build_rows must be within 1..1000000".into(),
            ));
        }
        if request.max_path_frontier == 0 || request.max_path_frontier > 1_000_000 {
            return Err(Error::InvalidInput(
                "max_path_frontier must be within 1..1000000".into(),
            ));
        }
        if request.max_expanded_edges == 0 || request.max_expanded_edges > 10_000_000 {
            return Err(Error::InvalidInput(
                "max_expanded_edges must be within 1..10000000".into(),
            ));
        }
        if request.max_sort_rows == 0 || request.max_sort_rows > 1_000_000 {
            return Err(Error::InvalidInput(
                "max_sort_rows must be within 1..1000000".into(),
            ));
        }
        let state = self.state.read().map_err(lock_error)?;
        let (query, logical_plan) = cognivium_query::compile(
            &request.cypher,
            &request.parameters,
            state.commit_seq,
            request.valid_time.unwrap_or_else(now_millis),
            request.max_rows,
        )
        .map_err(query_error)?;
        let claim_index = self.claim_index.read().map_err(lock_error)?;
        let claim_vector_index = self.claim_vector_index.read().map_err(lock_error)?;
        let resource_index = self.resource_index.read().map_err(lock_error)?;
        let resource_index_handle = Arc::clone(&resource_index);
        let index_watermark = claim_index
            .watermark()
            .delta_seq
            .0
            .min(resource_index.watermark().delta_seq.0);
        let statistics = EngineQueryStatistics {
            state: &state,
            tenant,
            index_watermark,
            resource_exact_watermark: (resource_index.descriptor().domain == Domain::Resource
                && resource_index
                    .descriptor()
                    .capabilities
                    .queries
                    .contains(&QueryCapability::Exact))
            .then_some(resource_index.watermark().delta_seq.0),
        }
        .statistics(&query)
        .map_err(query_error)?;
        let physical_plan = BuiltinCostPlanner
            .plan(&query, &logical_plan, &statistics)
            .map_err(query_error)?;
        let estimated_rows = usize::try_from(physical_plan.estimated_rows).unwrap_or(usize::MAX);
        let mut trace = QueryPlanTrace {
            plan_digest: format!(
                "{}:{}",
                logical_plan.digest.algorithm, logical_plan.digest.value
            ),
            physical_plan_digest: format!(
                "{}:{}",
                physical_plan.digest.algorithm, physical_plan.digest.value
            ),
            planner_profile: physical_plan.planner_profile.clone(),
            operators: logical_plan.operators,
            physical_operators: physical_plan.operators.clone(),
            estimated_rows,
            estimated_cost: physical_plan.estimated_cost,
            statistics_snapshot: physical_plan.statistics_snapshot,
            statistics_stale: physical_plan.statistics_stale,
            statistics_source: physical_plan.statistics_source,
            actual_rows: None,
            filtered_rows: None,
            actual_access_operator: None,
            candidate_rows: None,
            scanned_rows: None,
            join_build_rows: None,
            join_probe_rows: None,
            path_frontier_rows: None,
            expanded_edges: None,
            sort_rows: None,
            elapsed_micros: None,
            claim_index_generation: claim_index.descriptor().generation.0,
            claim_vector_index_generation: claim_vector_index.descriptor().generation.0,
            resource_index_generation: resource_index.descriptor().generation.0,
            index_watermarks: BTreeMap::from([
                ("claim-current".into(), claim_index.watermark().delta_seq.0),
                (
                    "claim-vector".into(),
                    claim_vector_index.watermark().delta_seq.0,
                ),
                (
                    "resource-current".into(),
                    resource_index.watermark().delta_seq.0,
                ),
            ]),
            degraded: false,
            degradation_reason: None,
        };
        drop(resource_index);
        drop(claim_vector_index);
        drop(claim_index);
        if query.explain == ExplainMode::Explain {
            return Ok(QueryResponse {
                mode: query.explain,
                snapshot_seq: query.snapshot,
                valid_time: query.valid_time,
                rows: Vec::new(),
                plan: trace,
            });
        }
        let started = Instant::now();
        let deadline = Duration::from_millis(request.deadline_ms);
        let execution = execute_bound_query(
            &state,
            tenant,
            &query,
            &physical_plan,
            QueryExecutionContext {
                started,
                deadline,
                limits: QueryExecutionLimits {
                    max_scan_rows: request.max_scan_rows,
                    max_join_build_rows: request.max_join_build_rows,
                    max_path_frontier: request.max_path_frontier,
                    max_expanded_edges: request.max_expanded_edges,
                    max_sort_rows: request.max_sort_rows,
                },
                resource_index: resource_index_handle.as_ref(),
            },
        )?;
        let rows = execution.rows;
        trace.actual_rows = Some(rows.len());
        trace.filtered_rows = Some(execution.scanned_rows.saturating_sub(rows.len()));
        trace.actual_access_operator = execution.actual_access_operator;
        trace.candidate_rows = execution.candidate_rows;
        trace.scanned_rows = Some(execution.scanned_rows);
        trace.join_build_rows = Some(execution.join_build_rows);
        trace.join_probe_rows = Some(execution.join_probe_rows);
        trace.path_frontier_rows = Some(execution.path_frontier_rows);
        trace.expanded_edges = Some(execution.expanded_edges);
        trace.sort_rows = Some(execution.sort_rows);
        trace.elapsed_micros = Some(started.elapsed().as_micros().try_into().unwrap_or(u64::MAX));
        trace.degraded = execution.degraded;
        trace.degradation_reason = execution.degradation_reason;
        Ok(QueryResponse {
            mode: query.explain,
            snapshot_seq: query.snapshot,
            valid_time: query.valid_time,
            rows,
            plan: trace,
        })
    }

    fn index_handle_or_rebuild(
        &self,
        state: &State,
        generation: &GenerationRecord,
    ) -> Result<Arc<dyn MutableIndex>> {
        let key = (
            generation.descriptor.id.clone(),
            generation.descriptor.generation,
        );
        if let Some(index) = self
            .retained_indexes
            .lock()
            .map_err(lock_error)?
            .get(&key)
            .cloned()
        {
            if index.watermark().delta_seq >= CommitSeq(state.commit_seq) && index.verify().is_ok()
            {
                return Ok(index);
            }
        }
        if generation.artifact.is_some() {
            match open_persistent_generation(
                state,
                &self.index_registry,
                &self.artifact_store,
                generation,
            ) {
                Ok(index) => {
                    self.metrics
                        .index_artifact_opens
                        .fetch_add(1, Ordering::Relaxed);
                    return Ok(index);
                }
                Err(error) => {
                    self.metrics
                        .index_artifact_fallbacks
                        .fetch_add(1, Ordering::Relaxed);
                    let key = ArtifactKey {
                        index_id: generation.descriptor.id.clone(),
                        generation: generation.descriptor.generation,
                    };
                    self.quarantine_artifact(&key, "activation open or verify failed");
                    return Err(error);
                }
            }
        }
        let output = build_shadow_index(
            state,
            &self.index_registry,
            generation.descriptor.clone(),
            &generation.provider_config,
        )?;
        Ok(Arc::from(output.index))
    }

    fn set_active_index(&self, index_id: &IndexId, index: Arc<dyn MutableIndex>) -> Result<()> {
        match index_id.as_str() {
            "claim-current" => {
                *self.claim_index.write().map_err(lock_error)? = index.clone();
                *self.claim_vector_index.write().map_err(lock_error)? = index;
            }
            "claim-fulltext" => *self.claim_index.write().map_err(lock_error)? = index,
            "claim-vector" => *self.claim_vector_index.write().map_err(lock_error)? = index,
            "resource-current" => *self.resource_index.write().map_err(lock_error)? = index,
            _ => return Err(Error::InvalidInput("unknown logical index".into())),
        }
        Ok(())
    }

    fn quarantine_artifact(&self, key: &ArtifactKey, reason: &str) {
        if self.artifact_store.quarantine(key, reason).is_ok() {
            self.metrics
                .index_artifact_quarantines
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn synchronize_indexes_after_commit(&self, state: &State, seq: u64) -> Result<()> {
        let failures = sync_indexes(&self.retained_indexes, state, seq)?;
        if failures.is_empty() {
            return Ok(());
        }
        self.metrics.index_sync_failures.fetch_add(
            u64::try_from(failures.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let mut fallback_indexes = Vec::new();
        {
            let mut handles = self.retained_indexes.lock().map_err(lock_error)?;
            for failure in &failures {
                if matches!(failure.index_id.as_str(), "claim-fulltext" | "claim-vector") {
                    handles.remove(&(failure.index_id.clone(), failure.generation));
                }
            }
        }
        for failure in failures {
            let is_active = state
                .index_catalog
                .active(&failure.index_id)
                .map_err(index_error)?
                .is_some_and(|record| record.descriptor.generation == failure.generation);
            if !is_active {
                continue;
            }
            if !matches!(failure.index_id.as_str(), "claim-fulltext" | "claim-vector") {
                return Err(Error::Conflict(format!(
                    "authoritative index {} failed to synchronize",
                    failure.index_id.as_str()
                )));
            }
            fallback_indexes.push((failure.index_id.clone(), failure.reason_code.clone()));
            let mut queue = self.rebuild_queue.lock().map_err(lock_error)?;
            queue
                .entry(failure.index_id)
                .and_modify(|pending| {
                    pending.trigger_seq = pending.trigger_seq.max(seq);
                    pending.reason_code.clone_from(&failure.reason_code);
                    pending.status = IndexHealthStatus::RebuildPending;
                    pending.next_retry_at = 0;
                })
                .or_insert(PendingRebuild {
                    trigger_seq: seq,
                    reason_code: failure.reason_code,
                    attempts: 0,
                    status: IndexHealthStatus::RebuildPending,
                    next_retry_at: 0,
                });
        }
        for (index_id, _) in &fallback_indexes {
            let fallback = build_exact_claim_fallback(state, &self.index_registry)?;
            self.set_active_index(index_id, fallback)?;
        }
        self.metrics.index_exact_fallbacks.fetch_add(
            u64::try_from(fallback_indexes.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        Ok(())
    }

    fn integration_replay(
        &self,
        tenant: &str,
        idempotency_key: &str,
    ) -> Result<Option<ManagedWriteResponse>> {
        Ok(self
            .state
            .read()
            .map_err(lock_error)?
            .integration_idempotency
            .get(&(tenant.to_owned(), idempotency_key.to_owned()))
            .cloned()
            .map(|mut response| {
                response.idempotent_replay = true;
                response
            }))
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_integration(
        &self,
        tenant: &str,
        idempotency_key: &str,
        operation: IntegrationOperation,
        action: &str,
        event_type: &str,
        aggregate_id: &str,
        version: u64,
    ) -> Result<ManagedWriteResponse> {
        let state = self.state.read().map_err(lock_error)?;
        let seq = next_sequence(&state)?;
        drop(state);
        let now = now_millis();
        let audit = AuditEvent {
            id: resource_id(tenant, "audit"),
            tenant_id: tenant.to_owned(),
            action: action.to_owned(),
            subject: tenant.to_owned(),
            object_ids: vec![aggregate_id.to_owned()],
            outcome: "committed".into(),
            timestamp: now,
            commit_seq: seq,
        };
        let outbox = (!event_type.is_empty()).then(|| OutboxEvent {
            id: resource_id(tenant, "outbox"),
            tenant_id: tenant.to_owned(),
            event_type: event_type.to_owned(),
            aggregate_id: aggregate_id.to_owned(),
            commit_seq: seq,
            created_at: now,
        });
        let record = IntegrationRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: now,
            tenant_id: tenant.to_owned(),
            idempotency_key: idempotency_key.to_owned(),
            operation,
            audit: audit.clone(),
            outbox,
        };
        let durable = DurableRecord::Integration(Box::new(record.clone()));
        self.wal.lock().map_err(lock_error)?.append(&durable)?;
        if publish_storage_record(&self.storage, &durable).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        let mut state = self.state.write().map_err(lock_error)?;
        apply_integration_record(&mut state, record)?;
        if self.synchronize_indexes_after_commit(&state, seq).is_err() {
            self.metrics.ready.store(false, Ordering::Release);
        }
        Ok(ManagedWriteResponse {
            id: aggregate_id.to_owned(),
            version,
            commit_seq: seq,
            trace_id: audit.id,
            idempotent_replay: false,
        })
    }

    pub fn current_claims(
        &self,
        tenant: &str,
        valid_time: TimestampMillis,
        snapshot: Option<u64>,
        limit: usize,
    ) -> Result<Vec<Claim>> {
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = snapshot.unwrap_or(state.commit_seq);
        if snapshot > state.commit_seq {
            return Err(Error::InvalidInput(
                "snapshot is newer than durable head".into(),
            ));
        }
        let mut claims: Vec<_> = state
            .claim_versions
            .iter()
            .filter(|claim| claim.tenant_id == tenant && claim.visible_at(snapshot, valid_time))
            .cloned()
            .collect();
        claims.sort_by(|a, b| a.id.cmp(&b.id));
        claims.truncate(limit.min(10_000));
        Ok(claims)
    }

    pub fn verify_answer(
        &self,
        tenant: &str,
        request: &VerifyAnswerRequest,
    ) -> Result<Vec<VerifyAnswerItem>> {
        let state = self.state.read().map_err(lock_error)?;
        let valid_time = request.valid_time.unwrap_or_else(now_millis);
        Ok(request
            .claims
            .iter()
            .cloned()
            .map(|input| {
                let supporting: Vec<_> = state
                    .claim_versions
                    .iter()
                    .filter(|claim| {
                        claim.tenant_id == tenant
                            && claim.visible_at(state.commit_seq, valid_time)
                            && claim.subject == input.subject
                            && claim.predicate == input.predicate
                            && claim.object == input.object
                    })
                    .map(|claim| claim.id.clone())
                    .collect();
                let contradicted = state.claim_versions.iter().any(|claim| {
                    claim.tenant_id == tenant
                        && claim.visible_at(state.commit_seq, valid_time)
                        && claim.subject == input.subject
                        && claim.predicate == input.predicate
                        && claim.object != input.object
                });
                let verdict = if !supporting.is_empty() {
                    "supported"
                } else if contradicted {
                    "contradicted"
                } else {
                    "unknown"
                };
                VerifyAnswerItem {
                    input,
                    verdict: verdict.into(),
                    supporting_claim_ids: supporting,
                }
            })
            .collect())
    }

    pub fn outbox(&self, tenant: &str, after_seq: u64, limit: usize) -> Result<Vec<OutboxEvent>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .outbox
            .iter()
            .filter(|item| item.tenant_id == tenant && item.commit_seq > after_seq)
            .take(limit.min(10_000))
            .cloned()
            .collect())
    }

    pub fn audit(&self, tenant: &str, after_seq: u64, limit: usize) -> Result<Vec<AuditEvent>> {
        let state = self.state.read().map_err(lock_error)?;
        Ok(state
            .audits
            .iter()
            .filter(|item| item.tenant_id == tenant && item.commit_seq > after_seq)
            .take(limit.min(10_000))
            .cloned()
            .collect())
    }

    pub fn metrics(&self) -> Result<MetricsSnapshot> {
        let state = self.state.read().map_err(lock_error)?;
        let rebuild_queue = self.rebuild_queue.lock().map_err(lock_error)?;
        let index_rebuild_pending = rebuild_queue.len();
        let index_rebuild_oldest_lag = rebuild_queue
            .values()
            .map(|pending| state.commit_seq.saturating_sub(pending.trigger_seq))
            .max()
            .unwrap_or(0);
        let now = now_millis();
        let claim_index = self.claim_index.read().map_err(lock_error)?;
        let claim_index_delta_seq = claim_index.watermark().delta_seq.0;
        let claim_index_generation = claim_index.descriptor().generation.0;
        let claim_vector_index = self.claim_vector_index.read().map_err(lock_error)?;
        let claim_vector_index_delta_seq = claim_vector_index.watermark().delta_seq.0;
        let claim_vector_index_generation = claim_vector_index.descriptor().generation.0;
        let resource_index = self.resource_index.read().map_err(lock_error)?;
        let resource_index_delta_seq = resource_index.watermark().delta_seq.0;
        let resource_index_generation = resource_index.descriptor().generation.0;
        Ok(MetricsSnapshot {
            commit_seq: state.commit_seq,
            observations: state.observations.len(),
            claims: state.claims.len(),
            evidence: state.evidence.len(),
            resources: state
                .resources
                .values()
                .filter(|item| !item.deleted)
                .count(),
            memories: state
                .memories
                .values()
                .filter(|item| !item.deleted && item.expires_at.is_none_or(|expiry| now < expiry))
                .count(),
            provenance_refs: state.provenance.len(),
            execution_receipts: state.receipts.len(),
            semantic_documents: state
                .semantic_documents
                .values()
                .filter(|item| !item.deleted)
                .count(),
            derived_semantics: state
                .derived_semantics
                .iter()
                .filter(|item| item.system_to.is_none())
                .count(),
            projection_rows: state
                .projection_rows
                .iter()
                .filter(|item| item.system_to.is_none())
                .count(),
            outbox_pending: state.outbox.len(),
            outbox_consumer_lag_max: state
                .outbox_cursors
                .values()
                .map(|cursor| state.commit_seq.saturating_sub(cursor.acknowledged_seq))
                .max()
                .unwrap_or(0),
            ingested_total: self.metrics.ingested.load(Ordering::Relaxed),
            rejected_total: self.metrics.rejected.load(Ordering::Relaxed),
            reviewed_total: self.metrics.reviewed.load(Ordering::Relaxed),
            queries_total: self.metrics.queries.load(Ordering::Relaxed),
            recoveries_total: self.metrics.recoveries.load(Ordering::Relaxed),
            index_artifact_opens_total: self.metrics.index_artifact_opens.load(Ordering::Relaxed),
            index_artifact_fallbacks_total: self
                .metrics
                .index_artifact_fallbacks
                .load(Ordering::Relaxed),
            index_artifact_quarantines_total: self
                .metrics
                .index_artifact_quarantines
                .load(Ordering::Relaxed),
            index_generations_reclaimed_total: self
                .metrics
                .index_generations_reclaimed
                .load(Ordering::Relaxed),
            index_reclaim_lease_skips_total: self
                .metrics
                .index_reclaim_lease_skips
                .load(Ordering::Relaxed),
            index_artifact_physical_pending_total: self
                .metrics
                .index_artifact_physical_pending
                .load(Ordering::Relaxed),
            index_quarantine_purged_total: self
                .metrics
                .index_quarantine_purged
                .load(Ordering::Relaxed),
            index_quarantine_purged_bytes_total: self
                .metrics
                .index_quarantine_purged_bytes
                .load(Ordering::Relaxed),
            index_sync_failures_total: self.metrics.index_sync_failures.load(Ordering::Relaxed),
            index_exact_fallbacks_total: self.metrics.index_exact_fallbacks.load(Ordering::Relaxed),
            index_rebuild_attempts_total: self
                .metrics
                .index_rebuild_attempts
                .load(Ordering::Relaxed),
            index_rebuild_successes_total: self
                .metrics
                .index_rebuild_successes
                .load(Ordering::Relaxed),
            index_rebuild_failures_total: self
                .metrics
                .index_rebuild_failures
                .load(Ordering::Relaxed),
            index_rebuild_pending,
            index_rebuild_oldest_lag,
            ready: self.metrics.ready.load(Ordering::Acquire),
            index_delta_seq: claim_index_delta_seq,
            claim_index_generation,
            claim_vector_index_delta_seq,
            claim_vector_index_generation,
            resource_index_delta_seq,
            resource_index_generation,
            storage_head: self.storage.head().map_err(storage_error)?.0,
        })
    }

    pub fn is_ready(&self) -> bool {
        self.metrics.ready.load(Ordering::Acquire)
    }

    pub fn verify(&self) -> Result<VerificationReport> {
        self.wal.lock().map_err(lock_error)?.sync()?;
        let records = wal::verify_database(&self.config.data_dir)?;
        verify_records(&records)
    }

    pub fn checkpoint(&self) -> Result<StorageCheckpointReport> {
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        let seq = self.state.read().map_err(lock_error)?.commit_seq;
        let checkpoint = self
            .storage
            .checkpoint(CommitSeq(seq))
            .map_err(storage_error)?;
        Ok(StorageCheckpointReport {
            commit_seq: checkpoint.commit_seq.0,
            manifest_digest: format!(
                "{}:{}",
                checkpoint.manifest_digest.algorithm, checkpoint.manifest_digest.value
            ),
        })
    }

    pub fn backup(&self, output: &Path) -> Result<BackupManifest> {
        let _commit_guard = self.commit_lock.lock().map_err(lock_error)?;
        let wal_files = {
            let wal = self.wal.lock().map_err(lock_error)?;
            wal.sync()?;
            wal.backup_files()
        };
        let storage_files = self.storage.backup_files().map_err(storage_error)?;
        fs::create_dir(output).map_err(|error| {
            if error.kind() == std::io::ErrorKind::AlreadyExists {
                Error::Conflict("backup target already exists".into())
            } else {
                error.into()
            }
        })?;
        fs::create_dir(output.join("wal"))?;
        if !storage_files.is_empty() {
            fs::create_dir(output.join("base"))?;
        }
        let backup_artifact_store =
            LocalArtifactStore::open(output.join("index-artifacts")).map_err(index_error)?;
        let artifact_records = {
            let state = self.state.read().map_err(lock_error)?;
            ["claim-fulltext", "claim-vector"]
                .into_iter()
                .map(|id| {
                    state
                        .index_catalog
                        .records(&IndexId::parse(id).map_err(index_error)?)
                        .map_err(index_error)
                })
                .collect::<Result<Vec<_>>>()?
                .into_iter()
                .flatten()
                .filter(|record| {
                    record.artifact.is_some() && record.state != LifecycleState::Reclaimed
                })
                .collect::<Vec<_>>()
        };
        for record in artifact_records {
            let binding = record.artifact.as_ref().expect("filtered artifact binding");
            let key = ArtifactKey {
                index_id: record.descriptor.id,
                generation: record.descriptor.generation,
            };
            let snapshot = self
                .artifact_store
                .open(&key, &binding.manifest_digest)
                .map_err(index_error)?;
            let copied = backup_artifact_store
                .publish(snapshot.manifest.body.seed, snapshot.files)
                .map_err(index_error)?;
            if copied.manifest_digest != binding.manifest_digest {
                return Err(corrupt_message(
                    "backup artifact manifest changed during replication",
                ));
            }
        }
        let mut files = vec![
            (self.config.data_dir.join("FORMAT"), output.join("FORMAT")),
            (self.config.data_dir.join("CURRENT"), output.join("CURRENT")),
        ];
        files.extend(wal_files.into_iter().map(|source| {
            let name = source.file_name().expect("WAL file has name");
            (source.clone(), output.join("wal").join(name))
        }));
        files.extend(storage_files.into_iter().map(|source| {
            let name = source.file_name().expect("storage file has name");
            (source.clone(), output.join("base").join(name))
        }));
        let mut entries = BTreeMap::new();
        for (source, target) in files {
            fs::copy(&source, &target)?;
            let bytes = fs::read(&target)?;
            entries.insert(
                target
                    .strip_prefix(output)
                    .unwrap_or(&target)
                    .display()
                    .to_string(),
                BackupFile {
                    bytes: bytes.len() as u64,
                    blake3: blake3::hash(&bytes).to_hex().to_string(),
                },
            );
        }
        for target in regular_files_below(&output.join("index-artifacts/generations"))? {
            let bytes = fs::read(&target)?;
            entries.insert(
                target
                    .strip_prefix(output)
                    .unwrap_or(&target)
                    .display()
                    .to_string(),
                BackupFile {
                    bytes: bytes.len() as u64,
                    blake3: blake3::hash(&bytes).to_hex().to_string(),
                },
            );
        }
        let seq = self.state.read().map_err(lock_error)?.commit_seq;
        let manifest = BackupManifest {
            format_version: 1,
            commit_seq: seq,
            created_at: now_millis(),
            files: entries,
        };
        let bytes = serde_json::to_vec_pretty(&manifest)?;
        let temporary = output.join("BACKUP-MANIFEST.json.tmp");
        let final_path = output.join("BACKUP-MANIFEST.json");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(temporary, final_path)?;
        OpenOptions::new().read(true).open(output)?.sync_all()?;
        Ok(manifest)
    }
}

#[derive(Debug, Serialize)]
pub struct VerificationReport {
    pub valid: bool,
    pub transaction_count: usize,
    pub commit_seq: u64,
    pub claims: usize,
    pub evidence: usize,
}

#[derive(Debug, Serialize)]
pub struct StorageCheckpointReport {
    pub commit_seq: u64,
    pub manifest_digest: String,
}
#[derive(Debug, Serialize)]
pub struct BackupFile {
    pub bytes: u64,
    pub blake3: String,
}
#[derive(Debug, Serialize)]
pub struct BackupManifest {
    pub format_version: u16,
    pub commit_seq: u64,
    pub created_at: TimestampMillis,
    pub files: BTreeMap<String, BackupFile>,
}

fn regular_files_below(root: &Path) -> Result<Vec<PathBuf>> {
    if !root.exists() {
        return Ok(Vec::new());
    }
    let mut directories = vec![root.to_owned()];
    let mut files = Vec::new();
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory)? {
            let entry = entry?;
            let metadata = fs::symlink_metadata(entry.path())?;
            if metadata.file_type().is_symlink() {
                return Err(corrupt_message("backup tree contains a symbolic link"));
            }
            if metadata.is_dir() {
                directories.push(entry.path());
            } else if metadata.is_file() {
                files.push(entry.path());
            } else {
                return Err(corrupt_message("backup tree contains a special file"));
            }
        }
    }
    files.sort();
    Ok(files)
}

fn reconcile_reclaimed_artifacts(
    state: &State,
    artifact_store: &dyn ArtifactStore,
    index_id: Option<&IndexId>,
) -> cognivium_common::Result<ArtifactReconcileReport> {
    let mut report = ArtifactReconcileReport::default();
    for record in state
        .index_catalog
        .all_records()?
        .into_iter()
        .filter(|record| {
            record.state == LifecycleState::Reclaimed
                && record.artifact.is_some()
                && index_id.is_none_or(|id| id == &record.descriptor.id)
        })
    {
        let key = ArtifactKey {
            index_id: record.descriptor.id,
            generation: record.descriptor.generation,
        };
        match artifact_store.contains(&key) {
            Ok(true) => match artifact_store.quarantine(&key, "catalog reclaimed") {
                Ok(receipt) => {
                    report.quarantined = report.quarantined.saturating_add(1);
                    report.quarantined_bytes =
                        report.quarantined_bytes.saturating_add(receipt.moved_bytes);
                }
                Err(_) => report.physical_pending = report.physical_pending.saturating_add(1),
            },
            Ok(false) => {}
            Err(_) => report.physical_pending = report.physical_pending.saturating_add(1),
        }
    }
    Ok(report)
}

fn build_exact_claim_fallback(
    state: &State,
    registry: &IndexRegistry,
) -> Result<Arc<dyn MutableIndex>> {
    let provider_id = ProviderId::parse("builtin.memory.hybrid").map_err(index_error)?;
    let provider = registry.provider(&provider_id).map_err(index_error)?;
    let config = b"{}";
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-current").map_err(index_error)?,
        provider: provider_id,
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: provider.validate(config).map_err(index_error)?,
    };
    let output = build_shadow_index(state, registry, descriptor, config)?;
    Ok(Arc::from(output.index))
}

fn build_indexes(state: &State, artifact_store: &dyn ArtifactStore) -> Result<BuiltIndexes> {
    let registry = Arc::new(IndexRegistry::default());
    let provider_id = ProviderId::parse("builtin.memory.hybrid").map_err(index_error)?;
    let provider = Arc::new(MemoryIndexProvider::new(provider_id.clone()));
    registry.register(provider.clone()).map_err(index_error)?;
    let analyzers = Arc::new(AnalyzerRegistry::default());
    analyzers
        .register(Arc::new(
            UnicodeAnalyzer::standard(
                ProviderId::parse("builtin.analyzer.unicode").map_err(index_error)?,
            )
            .map_err(index_error)?,
        ))
        .map_err(index_error)?;
    registry
        .register(Arc::new(Bm25IndexProvider::new(
            ProviderId::parse("builtin.bm25").map_err(index_error)?,
            analyzers,
        )))
        .map_err(index_error)?;
    let vector_algorithms = Arc::new(VectorAlgorithmRegistry::default());
    vector_algorithms
        .register(Arc::new(DeterministicLayeredGraph::new(
            ProviderId::parse("builtin.vector.graph").map_err(index_error)?,
        )))
        .map_err(index_error)?;
    registry
        .register(Arc::new(AnnIndexProvider::new(
            ProviderId::parse("builtin.ann").map_err(index_error)?,
            vector_algorithms,
        )))
        .map_err(index_error)?;
    let claim_id = IndexId::parse("claim-current").map_err(index_error)?;
    let mut descriptor = IndexDescriptor {
        id: claim_id.clone(),
        provider: provider_id,
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(b"{}"),
    };
    let mut provider_config = b"{}".to_vec();
    if let Some(active) = state.index_catalog.active(&claim_id).map_err(index_error)? {
        validate_index_generation(&active)?;
        descriptor = active.descriptor;
        provider_config = active.provider_config;
    }
    let mut builder = provider
        .create(descriptor, &provider_config)
        .map_err(index_error)?;
    let mut deltas: Vec<_> = state
        .claims
        .values()
        .filter(|claim| matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested))
        .map(|claim| claim_index_delta(claim, state.commit_seq, DeltaOperation::Upsert))
        .collect::<Result<_>>()?;
    if deltas.is_empty() {
        deltas.push(noop_index_delta(state.commit_seq)?);
    }
    builder.ingest(&deltas).map_err(index_error)?;
    let claim_index: Arc<dyn MutableIndex> =
        Arc::from(builder.finish().map_err(index_error)?.index);
    let mut claim_text_index = claim_index.clone();
    let mut claim_vector_index = claim_index;
    let mut artifact_opens = 0_u64;
    let mut artifact_fallbacks = 0_u64;
    let mut artifact_quarantines = 0_u64;
    let mut pending_rebuilds = BTreeMap::new();

    for (logical_id, target) in [
        ("claim-fulltext", &mut claim_text_index),
        ("claim-vector", &mut claim_vector_index),
    ] {
        let id = IndexId::parse(logical_id).map_err(index_error)?;
        let Some(active) = state.index_catalog.active(&id).map_err(index_error)? else {
            continue;
        };
        validate_index_generation(&active)?;
        match open_persistent_generation(state, &registry, artifact_store, &active) {
            Ok(index) => {
                *target = index;
                artifact_opens = artifact_opens.saturating_add(1);
            }
            Err(_) => {
                artifact_fallbacks = artifact_fallbacks.saturating_add(1);
                pending_rebuilds.insert(
                    id.clone(),
                    PendingRebuild {
                        trigger_seq: state.commit_seq,
                        reason_code: "INDEX_OPEN_FAILED".into(),
                        attempts: 0,
                        status: IndexHealthStatus::RebuildPending,
                        next_retry_at: 0,
                    },
                );
                let key = ArtifactKey {
                    index_id: active.descriptor.id.clone(),
                    generation: active.descriptor.generation,
                };
                if artifact_store
                    .quarantine(&key, "startup open or verify failed")
                    .is_ok()
                {
                    artifact_quarantines = artifact_quarantines.saturating_add(1);
                }
            }
        }
    }

    let scalar_provider_id = ProviderId::parse("builtin.scalar").map_err(index_error)?;
    let scalar_provider = Arc::new(ScalarIndexProvider::new(scalar_provider_id.clone()));
    registry
        .register(scalar_provider.clone())
        .map_err(index_error)?;
    let resource_id = IndexId::parse("resource-current").map_err(index_error)?;
    let mut descriptor = IndexDescriptor {
        id: resource_id.clone(),
        provider: scalar_provider_id,
        domain: Domain::Resource,
        capabilities: scalar_provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(b"{}"),
    };
    let mut provider_config = b"{}".to_vec();
    if let Some(active) = state
        .index_catalog
        .active(&resource_id)
        .map_err(index_error)?
    {
        validate_index_generation(&active)?;
        descriptor = active.descriptor;
        provider_config = active.provider_config;
    }
    let mut builder = scalar_provider
        .create(descriptor, &provider_config)
        .map_err(index_error)?;
    let mut resource_deltas: Vec<_> = state
        .resources
        .values()
        .filter(|object| !object.deleted)
        .map(|object| resource_index_delta(object, state.commit_seq, DeltaOperation::Upsert))
        .collect::<Result<_>>()?;
    if resource_deltas.is_empty() {
        resource_deltas.push(noop_index_delta(state.commit_seq)?);
    }
    builder.ingest(&resource_deltas).map_err(index_error)?;
    let resource_index = Arc::from(builder.finish().map_err(index_error)?.index);
    Ok(BuiltIndexes {
        registry,
        claim: claim_text_index,
        claim_vector: claim_vector_index,
        resource: resource_index,
        artifact_opens,
        artifact_fallbacks,
        artifact_quarantines,
        pending_rebuilds,
    })
}

fn open_persistent_generation(
    state: &State,
    registry: &IndexRegistry,
    artifact_store: &dyn ArtifactStore,
    generation: &GenerationRecord,
) -> Result<Arc<dyn MutableIndex>> {
    let binding = generation
        .artifact
        .as_ref()
        .ok_or_else(|| Error::Conflict("persistent generation has no artifact binding".into()))?;
    if binding.watermark.base_seq > CommitSeq(state.commit_seq) {
        return Err(corrupt_message(
            "index artifact base watermark exceeds durable head",
        ));
    }
    let key = ArtifactKey {
        index_id: generation.descriptor.id.clone(),
        generation: generation.descriptor.generation,
    };
    let artifact = artifact_store
        .open(&key, &binding.manifest_digest)
        .map_err(index_error)?;
    if artifact.manifest.body.seed.watermark != binding.watermark
        || artifact.manifest.body.total_bytes != binding.total_bytes
    {
        return Err(corrupt_message(
            "catalog and artifact manifest binding disagree",
        ));
    }
    let provider = registry
        .provider(&generation.descriptor.provider)
        .map_err(index_error)?;
    let index = provider
        .open(
            generation.descriptor.clone(),
            &generation.provider_config,
            artifact,
        )
        .map_err(index_error)?;
    catch_up_index(state, generation.descriptor.id.as_str(), index.as_ref())?;
    index.verify().map_err(index_error)?;
    if index.watermark().delta_seq < generation.watermark.delta_seq {
        return Err(corrupt_message(
            "recovered index watermark is behind durable catalog",
        ));
    }
    Ok(Arc::from(index))
}

fn catch_up_index(state: &State, index_id: &str, index: &dyn MutableIndex) -> Result<()> {
    let base_seq = index.watermark().delta_seq.0;
    if base_seq > state.commit_seq {
        return Err(corrupt_message("index watermark exceeds durable head"));
    }
    let mut deltas = match index_id {
        "claim-fulltext" | "claim-vector" => state
            .claims
            .values()
            .filter(|claim| claim.system_from > base_seq)
            .map(|claim| {
                let operation =
                    if matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested) {
                        DeltaOperation::Upsert
                    } else {
                        DeltaOperation::Delete
                    };
                claim_index_delta(claim, claim.system_from, operation)
            })
            .collect::<Result<Vec<_>>>()?,
        "resource-current" => state
            .resources
            .values()
            .filter(|object| object.system_from > base_seq)
            .map(|object| {
                resource_index_delta(
                    object,
                    object.system_from,
                    if object.deleted {
                        DeltaOperation::Delete
                    } else {
                        DeltaOperation::Upsert
                    },
                )
            })
            .collect::<Result<Vec<_>>>()?,
        _ => Vec::new(),
    };
    deltas.sort_by(|left, right| {
        left.commit_seq
            .cmp(&right.commit_seq)
            .then_with(|| left.resource_id.cmp(&right.resource_id))
    });
    for delta in deltas {
        index.apply(&[delta]).map_err(index_error)?;
    }
    if index.watermark().delta_seq < CommitSeq(state.commit_seq) {
        index
            .apply(&[noop_index_delta(state.commit_seq)?])
            .map_err(index_error)?;
    }
    Ok(())
}

fn build_shadow_index(
    state: &State,
    registry: &IndexRegistry,
    descriptor: IndexDescriptor,
    provider_config: &[u8],
) -> Result<IndexBuildOutput> {
    index_domain(&descriptor.id, &descriptor.provider)?;
    let provider = registry
        .provider(&descriptor.provider)
        .map_err(index_error)?;
    if provider.capabilities() != descriptor.capabilities {
        return Err(Error::Conflict(
            "index descriptor capabilities do not match provider".into(),
        ));
    }
    let index_id = descriptor.id.clone();
    let mut builder = provider
        .create(descriptor, provider_config)
        .map_err(index_error)?;
    let mut deltas = match index_id.as_str() {
        "claim-current" | "claim-fulltext" | "claim-vector" => state
            .claims
            .values()
            .filter(|claim| matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested))
            .map(|claim| claim_index_delta(claim, state.commit_seq, DeltaOperation::Upsert))
            .collect::<Result<Vec<_>>>()?,
        "resource-current" => state
            .resources
            .values()
            .filter(|object| !object.deleted)
            .map(|object| resource_index_delta(object, state.commit_seq, DeltaOperation::Upsert))
            .collect::<Result<Vec<_>>>()?,
        _ => return Err(Error::InvalidInput("unknown logical index".into())),
    };
    if deltas.is_empty() {
        deltas.push(noop_index_delta(state.commit_seq)?);
    }
    builder.ingest(&deltas).map_err(index_error)?;
    let output = builder.finish().map_err(index_error)?;
    output.index.verify().map_err(index_error)?;
    Ok(output)
}

fn index_domain(index_id: &IndexId, provider_id: &ProviderId) -> Result<Domain> {
    match (index_id.as_str(), provider_id.as_str()) {
        ("claim-current", "builtin.memory.hybrid") => Ok(Domain::Claim),
        ("claim-fulltext", "builtin.bm25") => Ok(Domain::Claim),
        ("claim-vector", "builtin.ann") => Ok(Domain::Claim),
        ("resource-current", "builtin.scalar") => Ok(Domain::Resource),
        _ => Err(Error::InvalidInput(
            "provider is not compatible with the logical index".into(),
        )),
    }
}

#[derive(Debug)]
struct IndexSyncFailure {
    index_id: IndexId,
    generation: Generation,
    reason_code: String,
}

fn sync_indexes(
    indexes: &Mutex<RetainedIndexHandles>,
    state: &State,
    seq: u64,
) -> Result<Vec<IndexSyncFailure>> {
    let claim_delta = state
        .claims
        .values()
        .find(|claim| claim.system_from == seq)
        .map_or_else(
            || noop_index_delta(seq),
            |claim| {
                let operation =
                    if matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested) {
                        DeltaOperation::Upsert
                    } else {
                        DeltaOperation::Delete
                    };
                claim_index_delta(claim, seq, operation)
            },
        )?;
    let resource_delta = state
        .resource_versions
        .iter()
        .rev()
        .find(|object| object.system_from == seq)
        .map_or_else(
            || noop_index_delta(seq),
            |object| {
                resource_index_delta(
                    object,
                    seq,
                    if object.deleted {
                        DeltaOperation::Delete
                    } else {
                        DeltaOperation::Upsert
                    },
                )
            },
        )?;
    let indexes = indexes.lock().map_err(lock_error)?;
    let mut failures = Vec::new();
    for ((index_id, generation), index) in indexes.iter() {
        let delta = match index_id.as_str() {
            "claim-current" | "claim-fulltext" | "claim-vector" => &claim_delta,
            "resource-current" => &resource_delta,
            other => {
                return Err(Error::Conflict(format!(
                    "index coordinator does not support logical index {other}"
                )));
            }
        };
        if let Err(error) = index.apply(std::slice::from_ref(delta)) {
            failures.push(IndexSyncFailure {
                index_id: index_id.clone(),
                generation: *generation,
                reason_code: error.code,
            });
        }
    }
    Ok(failures)
}

fn resource_index_delta(
    object: &ResourceObject,
    seq: u64,
    operation: DeltaOperation,
) -> Result<IndexDelta> {
    let fields = resource_fields(object);
    Ok(IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse(&object.tenant_id).map_err(index_error)?,
        resource_id: ResourceId::parse(&object.id).map_err(index_error)?,
        operation,
        fields,
        text: None,
        vector: None,
        links: Vec::new(),
    })
}

fn resource_fields(object: &ResourceObject) -> BTreeMap<String, String> {
    let mut fields = BTreeMap::from([("kind".into(), object.payload.type_name().into())]);
    match &object.payload {
        ResourcePayload::Resource { iri, types, scope } => {
            fields.insert("iri".into(), iri.clone());
            fields.insert("types".into(), types.join(" "));
            fields.insert("scope".into(), scope.clone());
        }
        ResourcePayload::Entity {
            canonical_id,
            entity_type,
            state,
            aliases,
        } => {
            fields.insert("canonical_id".into(), canonical_id.clone());
            fields.insert("entity_type".into(), entity_type.clone());
            fields.insert("state".into(), state.clone());
            fields.insert("aliases".into(), aliases.join(" "));
        }
        ResourcePayload::Artifact {
            uri,
            content_digest,
            mime_type,
            license,
            retention_class,
            legal_hold,
        } => {
            fields.insert("uri".into(), uri.clone());
            fields.insert("content_digest".into(), content_digest.clone());
            fields.insert("mime_type".into(), mime_type.clone());
            fields.insert("legal_hold".into(), legal_hold.to_string());
            if let Some(value) = license {
                fields.insert("license".into(), value.clone());
            }
            if let Some(value) = retention_class {
                fields.insert("retention_class".into(), value.clone());
            }
        }
        ResourcePayload::Chunk {
            artifact_id,
            locator,
            content_digest,
            ..
        } => {
            fields.insert("artifact_id".into(), artifact_id.clone());
            fields.insert("locator".into(), locator.clone());
            if let Some(value) = content_digest {
                fields.insert("content_digest".into(), value.clone());
            }
        }
    }
    for (key, value) in &object.attributes {
        if let Some(value) = scalar_value(value) {
            fields.insert(format!("attr.{key}"), value.clone());
            if matches!(key.as_str(), "valid_from" | "valid_to") {
                fields.insert(key.clone(), value);
            }
        }
    }
    fields
}

fn scalar_value(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(value) => Some(value.clone()),
        serde_json::Value::Number(value) => Some(value.to_string()),
        serde_json::Value::Bool(value) => Some(value.to_string()),
        _ => None,
    }
}

fn resource_query(
    tenant: &str,
    snapshot: u64,
    limit: usize,
    filter: &ResourceFilter,
) -> Result<cognivium_index_api::IndexQuery> {
    let tenant = TenantId::parse(tenant).map_err(index_error)?;
    let snapshot = CommitSeq(snapshot);
    Ok(match filter {
        ResourceFilter::Exact { field, value } => cognivium_index_api::IndexQuery::Exact {
            tenant,
            field: field.clone(),
            value: value.clone(),
            snapshot,
        },
        ResourceFilter::Range {
            field,
            lower,
            upper,
            include_lower,
            include_upper,
        } => cognivium_index_api::IndexQuery::Range {
            tenant,
            field: field.clone(),
            lower: lower.clone(),
            upper: upper.clone(),
            include_lower: *include_lower,
            include_upper: *include_upper,
            limit,
            snapshot,
        },
        ResourceFilter::Prefix { field, prefix } => cognivium_index_api::IndexQuery::Prefix {
            tenant,
            field: field.clone(),
            prefix: prefix.clone(),
            limit,
            snapshot,
        },
        ResourceFilter::Temporal { valid_at } => cognivium_index_api::IndexQuery::Temporal {
            tenant,
            valid_at: *valid_at,
            limit,
            snapshot,
        },
    })
}

fn resource_matches(object: &ResourceObject, filter: &ResourceFilter) -> bool {
    let fields = resource_fields(object);
    match filter {
        ResourceFilter::Exact { field, value } => fields.get(field) == Some(value),
        ResourceFilter::Prefix { field, prefix } => fields
            .get(field)
            .is_some_and(|value| value.starts_with(prefix)),
        ResourceFilter::Range {
            field,
            lower,
            upper,
            include_lower,
            include_upper,
        } => fields.get(field).is_some_and(|value| {
            let lower_matches = lower.as_ref().is_none_or(|bound| {
                if *include_lower {
                    value >= bound
                } else {
                    value > bound
                }
            });
            let upper_matches = upper.as_ref().is_none_or(|bound| {
                if *include_upper {
                    value <= bound
                } else {
                    value < bound
                }
            });
            lower_matches && upper_matches
        }),
        ResourceFilter::Temporal { valid_at } => fields
            .get("attr.valid_from")
            .and_then(|value| value.parse::<i64>().ok())
            .is_some_and(|start| {
                start <= *valid_at
                    && fields
                        .get("attr.valid_to")
                        .and_then(|value| value.parse::<i64>().ok())
                        .is_none_or(|end| *valid_at < end)
            }),
    }
}

fn claim_index_delta(claim: &Claim, seq: u64, operation: DeltaOperation) -> Result<IndexDelta> {
    let links = claim
        .object
        .resource_id()
        .and_then(|value| ResourceId::parse(value).ok())
        .into_iter()
        .collect();
    Ok(IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse(&claim.tenant_id).map_err(index_error)?,
        resource_id: ResourceId::parse(&claim.id).map_err(index_error)?,
        operation,
        fields: BTreeMap::from([
            ("subject".into(), claim.subject.clone()),
            ("predicate".into(), claim.predicate.clone()),
            (
                "status".into(),
                format!("{:?}", claim.status).to_lowercase(),
            ),
        ]),
        text: Some(format!(
            "{} {} {} {}",
            claim.subject,
            claim.predicate,
            claim.object.as_search_text(),
            claim.text
        )),
        vector: (!claim.embedding.is_empty()).then(|| claim.embedding.clone()),
        links,
    })
}

fn noop_index_delta(seq: u64) -> Result<IndexDelta> {
    Ok(IndexDelta {
        commit_seq: CommitSeq(seq),
        tenant: TenantId::parse("system").map_err(index_error)?,
        resource_id: ResourceId::parse("system:index-watermark").map_err(index_error)?,
        operation: DeltaOperation::Noop,
        fields: BTreeMap::new(),
        text: None,
        vector: None,
        links: Vec::new(),
    })
}

fn index_error(error: cognivium_common::StableError) -> Error {
    Error::Conflict(format!("index {}: {}", error.code, error.message))
}

fn semantic_error(error: cognivium_common::StableError) -> Error {
    if error.code == "DEADLINE_EXCEEDED" {
        Error::DeadlineExceeded
    } else {
        Error::InvalidInput(format!("semantic {}: {}", error.code, error.message))
    }
}

fn publish_storage_record(storage: &LocalStorage, record: &DurableRecord) -> Result<()> {
    let seq = record.commit_seq();
    let batch = MutationBatch {
        mutations: vec![Mutation {
            resource_id: ResourceId::parse(format!("system:wal-record:{seq}"))
                .map_err(storage_error)?,
            type_url: "cognivium.durable_record".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: serde_json::to_vec(record)?,
        }],
    };
    let prepared = storage.prepare(&batch).map_err(storage_error)?;
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(seq),
                durable_lsn: seq,
            },
        )
        .map_err(storage_error)
}

fn load_checkpoint_records(storage: &LocalStorage, head: u64) -> Result<Vec<DurableRecord>> {
    if head == 0 {
        return Ok(Vec::new());
    }
    let snapshot = storage.snapshot(CommitSeq(head)).map_err(storage_error)?;
    let mut records: Vec<DurableRecord> = snapshot
        .scan_type("cognivium.durable_record")
        .map_err(storage_error)?
        .into_iter()
        .map(|(_, payload)| {
            serde_json::from_slice(&payload).map_err(|error| Error::Corruption {
                offset: 0,
                reason: format!("checkpoint contains an invalid durable record: {error}"),
            })
        })
        .collect::<Result<_>>()?;
    records.sort_by_key(DurableRecord::commit_seq);
    Ok(records)
}

fn storage_error(error: cognivium_common::StableError) -> Error {
    Error::Corruption {
        offset: 0,
        reason: format!("storage {}: {}", error.code, error.message),
    }
}

fn resource_error(error: cognivium_common::StableError) -> Error {
    Error::InvalidInput(format!("{}: {}", error.code, error.message))
}

fn integration_corruption(error: cognivium_common::StableError) -> Error {
    corrupt_message(format!("{}: {}", error.code, error.message))
}

fn as_corruption(error: Error) -> Error {
    corrupt_message(error.to_string())
}

fn corrupt_message(reason: impl Into<String>) -> Error {
    Error::Corruption {
        offset: 0,
        reason: reason.into(),
    }
}

fn validate_integration_identity(tenant: &str, idempotency_key: &str) -> Result<()> {
    if tenant.trim().is_empty() || idempotency_key.trim().is_empty() || idempotency_key.len() > 512
    {
        return Err(Error::InvalidInput(
            "tenant and idempotency key are required; key max is 512 bytes".into(),
        ));
    }
    Ok(())
}

fn validate_index_admin(tenant: &str, idempotency_key: &str) -> Result<()> {
    validate_integration_identity(tenant, idempotency_key)?;
    if tenant != "system" {
        return Err(Error::Forbidden);
    }
    Ok(())
}

fn next_sequence(state: &State) -> Result<u64> {
    state
        .commit_seq
        .checked_add(1)
        .ok_or_else(|| Error::Conflict("commit sequence exhausted".into()))
}

fn validate_resource_references(
    state: &State,
    tenant: &str,
    payload: &ResourcePayload,
) -> Result<()> {
    if let ResourcePayload::Chunk { artifact_id, .. } = payload {
        let valid = state.resources.get(artifact_id).is_some_and(|item| {
            item.tenant_id == tenant
                && !item.deleted
                && matches!(item.payload, ResourcePayload::Artifact { .. })
        });
        if !valid {
            return Err(Error::InvalidInput(
                "chunk artifact does not exist in tenant".into(),
            ));
        }
    }
    Ok(())
}

fn validate_entity_identity(
    state: &State,
    tenant: &str,
    id: &str,
    payload: &ResourcePayload,
) -> Result<()> {
    if let ResourcePayload::Entity { canonical_id, .. } = payload
        && state.resources.values().any(|item| {
            item.id != id
                && item.tenant_id == tenant
                && !item.deleted
                && matches!(
                    &item.payload,
                    ResourcePayload::Entity {
                        canonical_id: existing,
                        ..
                    } if existing == canonical_id
                )
        })
    {
        return Err(Error::Conflict(
            "entity canonical_id already exists in tenant".into(),
        ));
    }
    Ok(())
}

fn statistics_value(value: &serde_json::Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| "null".into())
}

fn claim_statistics_document(claim: &Claim) -> Option<StatisticsDocument> {
    if claim.system_to.is_some()
        || !matches!(claim.status, ClaimStatus::Verified | ClaimStatus::Contested)
    {
        return None;
    }
    let fields = [
        "id",
        "subject",
        "predicate",
        "object",
        "status",
        "valid_from",
        "valid_to",
        "system_from",
        "system_to",
    ]
    .into_iter()
    .filter_map(|field| {
        claim_field(claim, field).map(|value| (field.into(), statistics_value(&value)))
    })
    .collect();
    Some(StatisticsDocument {
        fields,
        identities: claim_relationship_identities(claim).into_iter().collect(),
    })
}

fn resource_statistics_document(resource: &ResourceObject) -> Option<StatisticsDocument> {
    if resource.deleted || resource.system_to.is_some() {
        return None;
    }
    let mut fields = BTreeMap::new();
    for field in [
        "id",
        "kind",
        "version",
        "system_from",
        "system_to",
        "deleted",
    ] {
        if let Some(value) = resource_field(resource, field) {
            fields.insert(field.into(), statistics_value(&value));
        }
    }
    for (name, value) in &resource.attributes {
        fields.insert(format!("attr.{name}"), statistics_value(value));
    }
    Some(StatisticsDocument {
        fields,
        identities: BTreeSet::new(),
    })
}

fn evidence_statistics_document(evidence: &Evidence) -> StatisticsDocument {
    let fields = [
        "id",
        "artifact_uri",
        "content_hash",
        "locator",
        "trust",
        "commit_seq",
    ]
    .into_iter()
    .filter_map(|field| {
        evidence_field(evidence, field).map(|value| (field.into(), statistics_value(&value)))
    })
    .collect();
    StatisticsDocument {
        fields,
        identities: BTreeSet::new(),
    }
}

fn query_statistics(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    index_watermark: u64,
    resource_exact_watermark: Option<u64>,
) -> QueryStatistics {
    if query.snapshot == state.commit_seq && state.statistics.watermark() == state.commit_seq {
        return catalog_query_statistics(
            state,
            tenant,
            query,
            index_watermark,
            resource_exact_watermark,
        );
    }
    scan_query_statistics(
        state,
        tenant,
        query,
        index_watermark,
        resource_exact_watermark,
    )
}

fn scan_query_statistics(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    index_watermark: u64,
    resource_exact_watermark: Option<u64>,
) -> QueryStatistics {
    let claims: Vec<_> = state
        .claim_versions
        .iter()
        .filter(|claim| {
            claim.tenant_id == tenant && claim.visible_at(query.snapshot, query.valid_time)
        })
        .collect();
    let resources: Vec<_> = state
        .resource_versions
        .iter()
        .filter(|resource| {
            resource.tenant_id == tenant
                && resource.system_from <= query.snapshot
                && resource.system_to.is_none_or(|end| query.snapshot < end)
                && !resource.deleted
                && resource_valid_at(resource, query.valid_time)
        })
        .collect();
    let evidence: Vec<_> = state
        .evidence
        .values()
        .filter(|evidence| evidence.tenant_id == tenant && evidence.commit_seq <= query.snapshot)
        .collect();
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let left_filtered_rows = match query.entity {
        EntityKind::Claim => claims
            .iter()
            .filter(|claim| {
                left_predicates
                    .iter()
                    .all(|predicate| claim_predicate_matches(claim, predicate))
            })
            .count(),
        EntityKind::Resource => resources
            .iter()
            .filter(|resource| {
                left_predicates
                    .iter()
                    .all(|predicate| resource_predicate_matches(resource, predicate))
            })
            .count(),
        EntityKind::Evidence => 0,
    };
    let right_filtered_rows = query.relationship.as_ref().map_or(0, |relationship| {
        let predicates: Vec<_> = query
            .predicates
            .iter()
            .filter(|predicate| predicate.alias == relationship.alias)
            .collect();
        match relationship.entity {
            EntityKind::Claim => claims
                .iter()
                .filter(|claim| {
                    predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claim, predicate))
                })
                .count(),
            EntityKind::Resource => resources
                .iter()
                .filter(|resource| {
                    predicates
                        .iter()
                        .all(|predicate| resource_predicate_matches(resource, predicate))
                })
                .count(),
            EntityKind::Evidence => evidence
                .iter()
                .filter(|item| {
                    predicates
                        .iter()
                        .all(|predicate| evidence_predicate_matches(item, predicate))
                })
                .count(),
        }
    });
    let mut degrees = BTreeMap::<String, u64>::new();
    for claim in &claims {
        for identity in claim_relationship_identities(claim) {
            let degree = degrees.entry(identity).or_default();
            *degree = degree.saturating_add(1);
        }
    }
    let total_degree = degrees.values().copied().sum::<u64>();
    let average_degree_milli = if degrees.is_empty() {
        0
    } else {
        total_degree
            .saturating_mul(1_000)
            .checked_div(degrees.len() as u64)
            .unwrap_or_default()
    };
    let mut access_paths = Vec::new();
    if query.entity == EntityKind::Resource
        && query.relationship.is_none()
        && query.snapshot == state.commit_seq
        && let Some(watermark) =
            resource_exact_watermark.filter(|watermark| *watermark >= query.snapshot)
    {
        for (ordinal, predicate) in query.predicates.iter().enumerate() {
            if query_scalar_key(predicate).is_none() {
                continue;
            }
            let estimated_rows = resources
                .iter()
                .filter(|resource| resource_predicate_matches(resource, predicate))
                .count() as u64;
            let estimated_cost = estimated_rows.saturating_add(1);
            if let Ok(predicate_ordinal) = u32::try_from(ordinal) {
                access_paths.push(AccessPathCandidate {
                    method: AccessMethod::ExactLookup,
                    entity: EntityKind::Resource,
                    alias: query.primary_alias.clone(),
                    predicate_ordinal,
                    estimated_rows,
                    estimated_cost,
                    watermark,
                });
            }
        }
    }
    QueryStatistics {
        snapshot: query.snapshot,
        fresh: index_watermark >= query.snapshot,
        source: StatisticsSource::AuthorityScan,
        claim_rows: claims.len() as u64,
        resource_rows: resources.len() as u64,
        evidence_rows: evidence.len() as u64,
        left_filtered_rows: left_filtered_rows as u64,
        right_filtered_rows: right_filtered_rows as u64,
        average_degree_milli,
        index_watermark,
        access_paths,
    }
}

fn catalog_query_statistics(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    index_watermark: u64,
    resource_exact_watermark: Option<u64>,
) -> QueryStatistics {
    let estimate = |alias: &str, entity: EntityKind| {
        let values: Vec<_> = query
            .predicates
            .iter()
            .filter(|predicate| {
                predicate.alias == alias && predicate.operator == PredicateOperator::Equal
            })
            .map(|predicate| (predicate.field.as_str(), statistics_value(&predicate.value)))
            .collect();
        state.statistics.estimate_conjunction(
            tenant,
            statistics_domain(entity),
            values.iter().map(|(field, value)| (*field, value.as_str())),
        )
    };
    let left_filtered_rows = estimate(&query.primary_alias, query.entity);
    let right_filtered_rows = query.relationship.as_ref().map_or(0, |relationship| {
        estimate(&relationship.alias, relationship.entity)
    });
    let mut access_paths = Vec::new();
    if query.entity == EntityKind::Resource
        && query.relationship.is_none()
        && let Some(watermark) =
            resource_exact_watermark.filter(|watermark| *watermark >= query.snapshot)
    {
        for (ordinal, predicate) in query.predicates.iter().enumerate() {
            if query_scalar_key(predicate).is_none() {
                continue;
            }
            let estimated_rows = state.statistics.frequency(
                tenant,
                StatisticsDomain::Resource,
                &predicate.field,
                &statistics_value(&predicate.value),
            );
            if let Ok(predicate_ordinal) = u32::try_from(ordinal) {
                access_paths.push(AccessPathCandidate {
                    method: AccessMethod::ExactLookup,
                    entity: EntityKind::Resource,
                    alias: query.primary_alias.clone(),
                    predicate_ordinal,
                    estimated_rows,
                    estimated_cost: estimated_rows.saturating_add(1),
                    watermark,
                });
            }
        }
    }
    QueryStatistics {
        snapshot: query.snapshot,
        fresh: true,
        source: StatisticsSource::IncrementalCatalog,
        claim_rows: state.statistics.rows(tenant, StatisticsDomain::Claim),
        resource_rows: state.statistics.rows(tenant, StatisticsDomain::Resource),
        evidence_rows: state.statistics.rows(tenant, StatisticsDomain::Evidence),
        left_filtered_rows,
        right_filtered_rows,
        average_degree_milli: state.statistics.average_claim_degree_milli(tenant),
        index_watermark,
        access_paths,
    }
}

const fn statistics_domain(entity: EntityKind) -> StatisticsDomain {
    match entity {
        EntityKind::Claim => StatisticsDomain::Claim,
        EntityKind::Resource => StatisticsDomain::Resource,
        EntityKind::Evidence => StatisticsDomain::Evidence,
    }
}

fn query_scalar_key(predicate: &BoundPredicate) -> Option<(String, String)> {
    if predicate.operator != PredicateOperator::Equal
        || predicate.field != "kind"
            && predicate
                .field
                .strip_prefix("attr.")
                .is_none_or(|name| name.is_empty())
    {
        return None;
    }
    let value = match &predicate.value {
        serde_json::Value::String(value) => value.clone(),
        serde_json::Value::Number(value) => value.to_string(),
        serde_json::Value::Bool(value) => value.to_string(),
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            return None;
        }
    };
    Some((predicate.field.clone(), value))
}

struct EngineQueryStatistics<'a> {
    state: &'a State,
    tenant: &'a str,
    index_watermark: u64,
    resource_exact_watermark: Option<u64>,
}

impl StatisticsProvider for EngineQueryStatistics<'_> {
    fn statistics(&self, query: &BoundQuery) -> cognivium_common::Result<QueryStatistics> {
        Ok(query_statistics(
            self.state,
            self.tenant,
            query,
            self.index_watermark,
            self.resource_exact_watermark,
        ))
    }
}

struct QueryExecution {
    rows: Vec<serde_json::Value>,
    scanned_rows: usize,
    join_build_rows: usize,
    join_probe_rows: usize,
    path_frontier_rows: usize,
    expanded_edges: usize,
    sort_rows: usize,
    actual_access_operator: Option<PhysicalOperator>,
    candidate_rows: Option<usize>,
    degraded: bool,
    degradation_reason: Option<String>,
}

#[derive(Clone, Copy)]
struct QueryExecutionLimits {
    max_scan_rows: usize,
    max_join_build_rows: usize,
    max_path_frontier: usize,
    max_expanded_edges: usize,
    max_sort_rows: usize,
}

#[derive(Clone, Copy)]
struct QueryExecutionContext<'a> {
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
    resource_index: &'a dyn Index,
}

fn execute_bound_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    physical_plan: &PhysicalPlan,
    context: QueryExecutionContext<'_>,
) -> Result<QueryExecution> {
    let QueryExecutionContext {
        started,
        deadline,
        limits,
        resource_index: _,
    } = context;
    if query
        .relationship
        .as_ref()
        .is_some_and(|relationship| relationship.kind == RelationshipKind::Related)
    {
        return execute_related_query(state, tenant, query, started, deadline, limits);
    }
    if query
        .relationship
        .as_ref()
        .is_some_and(|relationship| relationship.kind == RelationshipKind::EvidencedBy)
    {
        return execute_evidence_query(state, tenant, query, started, deadline, limits);
    }
    if query.relationship.is_some() {
        return execute_relationship_query(
            state,
            tenant,
            query,
            started,
            deadline,
            limits,
            physical_plan,
        );
    }
    let mut degradation_reason = None;
    if physical_plan.access_path.is_some() {
        match try_execute_resource_exact_query(state, tenant, query, physical_plan, context)? {
            IndexAccessAttempt::Executed(execution) => return Ok(execution),
            IndexAccessAttempt::Fallback(reason) => degradation_reason = Some(reason.into()),
        }
    }
    let mut scanned = 0_usize;
    let mut rows = Vec::new();
    let mut count = 0_usize;
    match query.entity {
        EntityKind::Claim => {
            for claim in &state.claim_versions {
                query_deadline(started, deadline)?;
                if claim.tenant_id != tenant {
                    continue;
                }
                consume_query_scan(&mut scanned, limits.max_scan_rows)?;
                if !claim.visible_at(query.snapshot, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claim, predicate))
                {
                    continue;
                }
                if query.aggregate_count {
                    count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                } else {
                    rows.push((
                        claim.id.clone(),
                        project_claim(claim, query).map_err(Error::Serialization)?,
                    ));
                }
            }
        }
        EntityKind::Resource => {
            for resource in &state.resource_versions {
                query_deadline(started, deadline)?;
                if resource.tenant_id != tenant {
                    continue;
                }
                consume_query_scan(&mut scanned, limits.max_scan_rows)?;
                if resource.system_from > query.snapshot
                    || resource.system_to.is_some_and(|end| query.snapshot >= end)
                    || resource.deleted
                    || !resource_valid_at(resource, query.valid_time)
                    || !query
                        .predicates
                        .iter()
                        .all(|predicate| resource_predicate_matches(resource, predicate))
                {
                    continue;
                }
                if query.aggregate_count {
                    count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                } else {
                    rows.push((
                        resource.id.clone(),
                        project_resource(resource, query).map_err(Error::Serialization)?,
                    ));
                }
            }
        }
        EntityKind::Evidence => {
            return Err(Error::InvalidInput(
                "Evidence requires an EVIDENCED_BY relationship".into(),
            ));
        }
    }
    if query.aggregate_count {
        let (rows, sort_rows) = finalize_query_rows(
            vec![("count".into(), serde_json::json!({ "count": count }))],
            query,
            limits.max_sort_rows,
        )?;
        return Ok(QueryExecution {
            rows,
            scanned_rows: scanned,
            join_build_rows: 0,
            join_probe_rows: 0,
            path_frontier_rows: 0,
            expanded_edges: 0,
            sort_rows,
            actual_access_operator: Some(match query.entity {
                EntityKind::Claim => PhysicalOperator::AuthorityClaimScan,
                EntityKind::Resource => PhysicalOperator::AuthorityResourceScan,
                EntityKind::Evidence => unreachable!("evidence scan was rejected"),
            }),
            candidate_rows: None,
            degraded: degradation_reason.is_some(),
            degradation_reason,
        });
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        scanned_rows: scanned,
        join_build_rows: 0,
        join_probe_rows: 0,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(match query.entity {
            EntityKind::Claim => PhysicalOperator::AuthorityClaimScan,
            EntityKind::Resource => PhysicalOperator::AuthorityResourceScan,
            EntityKind::Evidence => unreachable!("evidence scan was rejected"),
        }),
        candidate_rows: None,
        degraded: degradation_reason.is_some(),
        degradation_reason,
    })
}

enum IndexAccessAttempt {
    Executed(QueryExecution),
    Fallback(&'static str),
}

fn try_execute_resource_exact_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    physical_plan: &PhysicalPlan,
    context: QueryExecutionContext<'_>,
) -> Result<IndexAccessAttempt> {
    let QueryExecutionContext {
        started,
        deadline,
        limits,
        resource_index,
    } = context;
    let Some(access) = &physical_plan.access_path else {
        return Ok(IndexAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    };
    if access.method != AccessMethod::ExactLookup
        || access.entity != EntityKind::Resource
        || query.entity != EntityKind::Resource
        || query.relationship.is_some()
        || query.snapshot != state.commit_seq
        || access.alias != query.primary_alias
    {
        return Ok(IndexAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    }
    let Some(predicate) = usize::try_from(access.predicate_ordinal)
        .ok()
        .and_then(|ordinal| query.predicates.get(ordinal))
    else {
        return Ok(IndexAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    };
    let Some((field, value)) = query_scalar_key(predicate) else {
        return Ok(IndexAccessAttempt::Fallback("INDEX_PLAN_INVALID"));
    };
    if resource_index.descriptor().domain != Domain::Resource
        || !resource_index
            .descriptor()
            .capabilities
            .queries
            .contains(&QueryCapability::Exact)
        || resource_index.watermark().delta_seq.0 < query.snapshot
    {
        return Ok(IndexAccessAttempt::Fallback("INDEX_ACCESS_UNAVAILABLE"));
    }
    let tenant_id = TenantId::parse(tenant).map_err(index_error)?;
    let remaining = deadline.saturating_sub(started.elapsed());
    let mut budget = ResourceBudget::new(
        limits.max_scan_rows,
        8 * 1024 * 1024,
        Deadline::after(remaining),
    );
    let candidates = match resource_index.search(
        &IndexQuery::Exact {
            tenant: tenant_id,
            field,
            value,
            snapshot: CommitSeq(query.snapshot),
        },
        &mut budget,
    ) {
        Ok(candidates) => candidates,
        Err(_) => return Ok(IndexAccessAttempt::Fallback("INDEX_ACCESS_FAILED")),
    };
    if candidates.domain != Domain::Resource
        || candidates.snapshot != CommitSeq(query.snapshot)
        || candidates.ids.len() > limits.max_scan_rows
    {
        return Ok(IndexAccessAttempt::Fallback("INDEX_CANDIDATE_CONTRACT"));
    }

    let candidate_rows = candidates.ids.len();
    let mut scanned_rows = 0_usize;
    let mut count = 0_usize;
    let mut rows = Vec::new();
    for id in candidates.ids.iter() {
        query_deadline(started, deadline)?;
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        let Some(resource) = state.resources.get(id.as_str()) else {
            continue;
        };
        if resource.tenant_id != tenant
            || resource.system_from > query.snapshot
            || resource.system_to.is_some_and(|end| query.snapshot >= end)
            || resource.deleted
            || !resource_valid_at(resource, query.valid_time)
            || !query
                .predicates
                .iter()
                .all(|predicate| resource_predicate_matches(resource, predicate))
        {
            continue;
        }
        if query.aggregate_count {
            count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
        } else {
            rows.push((
                resource.id.clone(),
                project_resource(resource, query).map_err(Error::Serialization)?,
            ));
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(IndexAccessAttempt::Executed(QueryExecution {
        rows,
        scanned_rows,
        join_build_rows: 0,
        join_probe_rows: 0,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: Some(PhysicalOperator::ExactIndexLookup),
        candidate_rows: Some(candidate_rows),
        degraded: false,
        degradation_reason: None,
    }))
}

fn finalize_query_rows(
    mut rows: Vec<(String, serde_json::Value)>,
    query: &BoundQuery,
    max_sort_rows: usize,
) -> Result<(Vec<serde_json::Value>, usize)> {
    let sort_rows = if query.order_by.is_empty() {
        rows.sort_by(|left, right| left.0.cmp(&right.0));
        0
    } else {
        if rows.len() > max_sort_rows {
            return Err(query_budget_exceeded());
        }
        rows.sort_by(|left, right| {
            for sort in &query.order_by {
                let key = if query.relationship.is_some() {
                    format!("{}.{}", sort.alias, sort.field)
                } else {
                    sort.field.clone()
                };
                let mut order = compare_query_values(left.1.get(&key), right.1.get(&key));
                if sort.direction == cognivium_query::SortDirection::Descending {
                    order = order.reverse();
                }
                if !order.is_eq() {
                    return order;
                }
            }
            left.0.cmp(&right.0)
        });
        rows.len()
    };
    Ok((
        rows.into_iter()
            .skip(query.skip)
            .take(query.limit)
            .map(|(_, row)| row)
            .collect(),
        sort_rows,
    ))
}

fn should_materialize_query_row(query: &BoundQuery, current_rows: usize) -> bool {
    !query.order_by.is_empty() || current_rows < query.skip.saturating_add(query.limit)
}

fn compare_query_values(
    left: Option<&serde_json::Value>,
    right: Option<&serde_json::Value>,
) -> std::cmp::Ordering {
    let rank = |value: Option<&serde_json::Value>| match value {
        None | Some(serde_json::Value::Null) => 0_u8,
        Some(serde_json::Value::Bool(_)) => 1,
        Some(serde_json::Value::Number(_)) => 2,
        Some(serde_json::Value::String(_)) => 3,
        Some(serde_json::Value::Array(_)) => 4,
        Some(serde_json::Value::Object(_)) => 5,
    };
    rank(left)
        .cmp(&rank(right))
        .then_with(|| match (left, right) {
            (Some(serde_json::Value::Bool(left)), Some(serde_json::Value::Bool(right))) => {
                left.cmp(right)
            }
            (Some(serde_json::Value::Number(left)), Some(serde_json::Value::Number(right))) => left
                .as_f64()
                .unwrap_or_default()
                .total_cmp(&right.as_f64().unwrap_or_default()),
            (Some(serde_json::Value::String(left)), Some(serde_json::Value::String(right))) => {
                left.cmp(right)
            }
            (Some(left), Some(right)) => {
                canonical_query_value(left).cmp(&canonical_query_value(right))
            }
            _ => std::cmp::Ordering::Equal,
        })
}

fn canonical_query_value(value: &serde_json::Value) -> Vec<u8> {
    fn normalize(value: &serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Array(values) => {
                serde_json::Value::Array(values.iter().map(normalize).collect())
            }
            serde_json::Value::Object(values) => serde_json::Value::Object(
                values
                    .iter()
                    .map(|(key, value)| (key.clone(), normalize(value)))
                    .collect::<BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
            ),
            value => value.clone(),
        }
    }
    serde_json::to_vec(&normalize(value)).unwrap_or_default()
}

fn execute_relationship_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
    physical_plan: &PhysicalPlan,
) -> Result<QueryExecution> {
    if physical_plan
        .operators
        .contains(&PhysicalOperator::ResourceThenClaimAdjacency)
    {
        return execute_resource_then_claim_relationship(
            state, tenant, query, started, deadline, limits,
        );
    }
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("relationship plan is missing".into()))?;
    if query.entity != EntityKind::Claim || relationship.entity != EntityKind::Resource {
        return Err(Error::InvalidInput(
            "relationship plan has incompatible endpoint types".into(),
        ));
    }

    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let mut scanned_rows = 0_usize;
    let mut join_build_rows = 0_usize;
    let mut resources: BTreeMap<String, Vec<&ResourceObject>> = BTreeMap::new();
    for resource in &state.resource_versions {
        query_deadline(started, deadline)?;
        if resource.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if resource.system_from > query.snapshot
            || resource.system_to.is_some_and(|end| query.snapshot >= end)
            || resource.deleted
            || !resource_valid_at(resource, query.valid_time)
            || !right_predicates
                .iter()
                .all(|predicate| resource_predicate_matches(resource, predicate))
        {
            continue;
        }
        join_build_rows = join_build_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if join_build_rows > limits.max_join_build_rows {
            return Err(query_budget_exceeded());
        }
        resources
            .entry(resource.id.clone())
            .or_default()
            .push(resource);
        if let ResourcePayload::Entity { canonical_id, .. } = &resource.payload
            && canonical_id != &resource.id
        {
            resources
                .entry(canonical_id.clone())
                .or_default()
                .push(resource);
        }
    }
    for values in resources.values_mut() {
        values.sort_by(|left, right| left.id.cmp(&right.id));
    }

    let mut claims = Vec::new();
    for claim in &state.claim_versions {
        query_deadline(started, deadline)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if claim.visible_at(query.snapshot, query.valid_time)
            && left_predicates
                .iter()
                .all(|predicate| claim_predicate_matches(claim, predicate))
        {
            claims.push(claim);
        }
    }
    claims.sort_by(|left, right| left.id.cmp(&right.id));

    let mut rows = Vec::new();
    let mut count = 0_usize;
    let mut join_probe_rows = 0_usize;
    for claim in claims {
        query_deadline(started, deadline)?;
        let identity = match relationship.kind {
            RelationshipKind::Subject => Some(claim.subject.as_str()),
            RelationshipKind::Object => claim.object.resource_id(),
            RelationshipKind::EvidencedBy => {
                return Err(Error::InvalidInput(
                    "EVIDENCED_BY reached the Resource relationship executor".into(),
                ));
            }
            RelationshipKind::Related => {
                return Err(Error::InvalidInput(
                    "RELATED reached the Resource relationship executor".into(),
                ));
            }
        };
        let Some(identity) = identity else {
            continue;
        };
        let Some(matches) = resources.get(identity) else {
            continue;
        };
        join_probe_rows = join_probe_rows
            .checked_add(matches.len())
            .ok_or_else(query_budget_exceeded)?;
        for resource in matches {
            query_deadline(started, deadline)?;
            count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
            if !query.aggregate_count && should_materialize_query_row(query, rows.len()) {
                rows.push((
                    format!("{}\0{}", claim.id, resource.id),
                    project_relationship_row(claim, resource, query)?,
                ));
            }
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        scanned_rows,
        join_build_rows,
        join_probe_rows,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: None,
        candidate_rows: None,
        degraded: false,
        degradation_reason: None,
    })
}

fn execute_evidence_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("evidence relationship plan is missing".into()))?;
    if query.entity != EntityKind::Claim
        || relationship.entity != EntityKind::Evidence
        || relationship.kind != RelationshipKind::EvidencedBy
    {
        return Err(Error::InvalidInput(
            "evidence relationship plan has incompatible endpoint types".into(),
        ));
    }
    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let mut scanned_rows = 0_usize;
    let mut join_build_rows = 0_usize;
    let mut evidence_by_id = BTreeMap::new();
    for evidence in state.evidence.values() {
        query_deadline(started, deadline)?;
        if evidence.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if evidence.commit_seq > query.snapshot
            || !right_predicates
                .iter()
                .all(|predicate| evidence_predicate_matches(evidence, predicate))
        {
            continue;
        }
        join_build_rows = join_build_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if join_build_rows > limits.max_join_build_rows {
            return Err(query_budget_exceeded());
        }
        evidence_by_id.insert(evidence.id.clone(), evidence);
    }

    let mut claims = Vec::new();
    for claim in &state.claim_versions {
        query_deadline(started, deadline)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if claim.visible_at(query.snapshot, query.valid_time)
            && left_predicates
                .iter()
                .all(|predicate| claim_predicate_matches(claim, predicate))
        {
            claims.push(claim);
        }
    }
    claims.sort_by(|left, right| left.id.cmp(&right.id));

    let mut rows = Vec::new();
    let mut count = 0_usize;
    let mut join_probe_rows = 0_usize;
    for claim in claims {
        let mut evidence_ids = claim.evidence_ids.clone();
        evidence_ids.sort();
        evidence_ids.dedup();
        for evidence_id in evidence_ids {
            query_deadline(started, deadline)?;
            join_probe_rows = join_probe_rows
                .checked_add(1)
                .ok_or_else(query_budget_exceeded)?;
            let Some(evidence) = evidence_by_id.get(&evidence_id) else {
                continue;
            };
            // The map is not itself an authorization proof: recheck both the
            // tenant and the claim-owned reference immediately before output.
            if evidence.tenant_id != tenant || !claim.evidence_ids.contains(&evidence.id) {
                continue;
            }
            count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
            if !query.aggregate_count && should_materialize_query_row(query, rows.len()) {
                rows.push((
                    format!("{}\0{}", claim.id, evidence.id),
                    project_evidence_row(claim, evidence, query)?,
                ));
            }
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        scanned_rows,
        join_build_rows,
        join_probe_rows,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: None,
        candidate_rows: None,
        degraded: false,
        degradation_reason: None,
    })
}

fn execute_resource_then_claim_relationship(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("reverse relationship plan is missing".into()))?;
    if !matches!(
        relationship.kind,
        RelationshipKind::Subject | RelationshipKind::Object
    ) {
        return Err(Error::InvalidInput(
            "reverse relationship strategy requires SUBJECT or OBJECT".into(),
        ));
    }
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let mut scanned_rows = 0_usize;
    let mut join_build_rows = 0_usize;
    let mut claims_by_identity: BTreeMap<String, Vec<&Claim>> = BTreeMap::new();
    for claim in &state.claim_versions {
        query_deadline(started, deadline)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if !claim.visible_at(query.snapshot, query.valid_time)
            || !left_predicates
                .iter()
                .all(|predicate| claim_predicate_matches(claim, predicate))
        {
            continue;
        }
        let identity = match relationship.kind {
            RelationshipKind::Subject => Some(claim.subject.as_str()),
            RelationshipKind::Object => claim.object.resource_id(),
            _ => None,
        };
        let Some(identity) = identity else {
            continue;
        };
        join_build_rows = join_build_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if join_build_rows > limits.max_join_build_rows {
            return Err(query_budget_exceeded());
        }
        claims_by_identity
            .entry(identity.to_owned())
            .or_default()
            .push(claim);
    }
    for claims in claims_by_identity.values_mut() {
        claims.sort_by(|left, right| left.id.cmp(&right.id));
    }

    let mut rows = Vec::new();
    let mut count = 0_usize;
    let mut join_probe_rows = 0_usize;
    let mut emitted = BTreeSet::new();
    for resource in &state.resource_versions {
        query_deadline(started, deadline)?;
        if resource.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if resource.system_from > query.snapshot
            || resource.system_to.is_some_and(|end| query.snapshot >= end)
            || resource.deleted
            || !resource_valid_at(resource, query.valid_time)
            || !right_predicates
                .iter()
                .all(|predicate| resource_predicate_matches(resource, predicate))
        {
            continue;
        }
        for identity in resource_relationship_identities(resource) {
            let Some(claims) = claims_by_identity.get(&identity) else {
                continue;
            };
            join_probe_rows = join_probe_rows
                .checked_add(claims.len())
                .ok_or_else(query_budget_exceeded)?;
            for claim in claims {
                if !emitted.insert((claim.id.clone(), resource.id.clone())) {
                    continue;
                }
                count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                if !query.aggregate_count && should_materialize_query_row(query, rows.len()) {
                    rows.push((
                        format!("{}\0{}", claim.id, resource.id),
                        project_relationship_row(claim, resource, query)?,
                    ));
                }
            }
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        scanned_rows,
        join_build_rows,
        join_probe_rows,
        path_frontier_rows: 0,
        expanded_edges: 0,
        sort_rows,
        actual_access_operator: None,
        candidate_rows: None,
        degraded: false,
        degradation_reason: None,
    })
}

fn resource_relationship_identities(resource: &ResourceObject) -> Vec<String> {
    let mut identities = vec![resource.id.clone()];
    if let ResourcePayload::Entity { canonical_id, .. } = &resource.payload
        && canonical_id != &resource.id
    {
        identities.push(canonical_id.clone());
    }
    identities.sort();
    identities.dedup();
    identities
}

fn execute_related_query(
    state: &State,
    tenant: &str,
    query: &BoundQuery,
    started: Instant,
    deadline: Duration,
    limits: QueryExecutionLimits,
) -> Result<QueryExecution> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("path relationship plan is missing".into()))?;
    if query.entity != EntityKind::Claim
        || relationship.entity != EntityKind::Claim
        || relationship.kind != RelationshipKind::Related
        || relationship.min_hops != 1
        || !(1..=8).contains(&relationship.max_hops)
    {
        return Err(Error::InvalidInput(
            "RELATED path plan has incompatible bounds or endpoint types".into(),
        ));
    }
    let left_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == query.primary_alias)
        .collect();
    let right_predicates: Vec<_> = query
        .predicates
        .iter()
        .filter(|predicate| predicate.alias == relationship.alias)
        .collect();
    let mut scanned_rows = 0_usize;
    let mut claims = Vec::new();
    for claim in &state.claim_versions {
        query_deadline(started, deadline)?;
        if claim.tenant_id != tenant {
            continue;
        }
        consume_query_scan(&mut scanned_rows, limits.max_scan_rows)?;
        if claim.visible_at(query.snapshot, query.valid_time) {
            claims.push(claim);
        }
    }
    claims.sort_by(|left, right| left.id.cmp(&right.id));
    if claims.len() > limits.max_join_build_rows {
        return Err(query_budget_exceeded());
    }
    let mut by_identity: BTreeMap<String, Vec<usize>> = BTreeMap::new();
    for (index, claim) in claims.iter().enumerate() {
        for identity in claim_relationship_identities(claim) {
            by_identity.entry(identity).or_default().push(index);
        }
    }

    let mut rows = Vec::new();
    let mut count = 0_usize;
    let mut expanded_edges = 0_usize;
    let mut path_frontier_rows = 0_usize;
    for (start_index, start_claim) in claims.iter().enumerate() {
        if !left_predicates
            .iter()
            .all(|predicate| claim_predicate_matches(start_claim, predicate))
        {
            continue;
        }
        let mut queue = VecDeque::from([(start_index, 0_u8)]);
        let mut visited = BTreeSet::from([(start_index, 0_u8)]);
        let mut emitted = BTreeSet::new();
        path_frontier_rows = path_frontier_rows
            .checked_add(1)
            .ok_or_else(query_budget_exceeded)?;
        if path_frontier_rows > limits.max_path_frontier {
            return Err(query_budget_exceeded());
        }
        while let Some((current_index, depth)) = queue.pop_front() {
            query_deadline(started, deadline)?;
            if depth >= relationship.max_hops {
                continue;
            }
            let next_depth = depth + 1;
            let mut neighbors = BTreeSet::new();
            for identity in claim_relationship_identities(claims[current_index]) {
                if let Some(indexes) = by_identity.get(&identity) {
                    for neighbor in indexes {
                        expanded_edges = expanded_edges
                            .checked_add(1)
                            .ok_or_else(query_budget_exceeded)?;
                        if expanded_edges > limits.max_expanded_edges {
                            return Err(query_budget_exceeded());
                        }
                        if *neighbor != current_index {
                            neighbors.insert(*neighbor);
                        }
                    }
                }
            }
            for neighbor in neighbors {
                if neighbor != start_index
                    && emitted.insert(neighbor)
                    && right_predicates
                        .iter()
                        .all(|predicate| claim_predicate_matches(claims[neighbor], predicate))
                {
                    count = count.checked_add(1).ok_or_else(query_budget_exceeded)?;
                    if !query.aggregate_count && should_materialize_query_row(query, rows.len()) {
                        rows.push((
                            format!(
                                "{}\0{:03}\0{}",
                                start_claim.id, next_depth, claims[neighbor].id
                            ),
                            project_claim_pair_row(start_claim, claims[neighbor], query)?,
                        ));
                    }
                }
                if next_depth < relationship.max_hops && visited.insert((neighbor, next_depth)) {
                    path_frontier_rows = path_frontier_rows
                        .checked_add(1)
                        .ok_or_else(query_budget_exceeded)?;
                    if path_frontier_rows > limits.max_path_frontier {
                        return Err(query_budget_exceeded());
                    }
                    queue.push_back((neighbor, next_depth));
                }
            }
        }
    }
    if query.aggregate_count {
        rows.push(("count".into(), serde_json::json!({ "count": count })));
    }
    let (rows, sort_rows) = finalize_query_rows(rows, query, limits.max_sort_rows)?;
    Ok(QueryExecution {
        rows,
        scanned_rows,
        join_build_rows: claims.len(),
        join_probe_rows: 0,
        path_frontier_rows,
        expanded_edges,
        sort_rows,
        actual_access_operator: None,
        candidate_rows: None,
        degraded: false,
        degradation_reason: None,
    })
}

fn claim_relationship_identities(claim: &Claim) -> Vec<String> {
    let mut identities = vec![claim.subject.clone()];
    if let Some(object) = claim.object.resource_id()
        && !object.is_empty()
    {
        identities.push(object.to_owned());
    }
    identities.sort();
    identities.dedup();
    identities
}

fn project_claim_pair_row(
    left: &Claim,
    right: &Claim,
    query: &BoundQuery,
) -> Result<serde_json::Value> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("path projection is missing".into()))?;
    let mut row = serde_json::Map::new();
    for projection in &query.output {
        let (alias, claim) = match projection {
            BoundProjection::Entity { alias } | BoundProjection::Field { alias, .. }
                if alias == &query.primary_alias =>
            {
                (alias, left)
            }
            BoundProjection::Entity { alias } | BoundProjection::Field { alias, .. }
                if alias == &relationship.alias =>
            {
                (alias, right)
            }
            BoundProjection::Count => {
                return Err(Error::InvalidInput(
                    "COUNT projection reached path row materialization".into(),
                ));
            }
            _ => {
                return Err(Error::InvalidInput(
                    "path projection contains an unknown alias".into(),
                ));
            }
        };
        match projection {
            BoundProjection::Entity { .. } => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(claim).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Field { field, .. } => {
                if let Some(value) = claim_field(claim, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Count => unreachable!(),
        }
    }
    Ok(serde_json::Value::Object(row))
}

fn project_relationship_row(
    claim: &Claim,
    resource: &ResourceObject,
    query: &BoundQuery,
) -> Result<serde_json::Value> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("relationship projection is missing".into()))?;
    let mut row = serde_json::Map::new();
    for projection in &query.output {
        match projection {
            BoundProjection::Entity { alias } if alias == &query.primary_alias => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(claim).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Entity { alias } if alias == &relationship.alias => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(resource).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Field { alias, field } if alias == &query.primary_alias => {
                if let Some(value) = claim_field(claim, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Field { alias, field } if alias == &relationship.alias => {
                if let Some(value) = resource_field(resource, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Count => {
                return Err(Error::InvalidInput(
                    "COUNT projection reached row materialization".into(),
                ));
            }
            _ => {
                return Err(Error::InvalidInput(
                    "relationship projection contains an unknown alias".into(),
                ));
            }
        }
    }
    Ok(serde_json::Value::Object(row))
}

fn project_evidence_row(
    claim: &Claim,
    evidence: &Evidence,
    query: &BoundQuery,
) -> Result<serde_json::Value> {
    let relationship = query
        .relationship
        .as_ref()
        .ok_or_else(|| Error::InvalidInput("evidence projection is missing".into()))?;
    let mut row = serde_json::Map::new();
    for projection in &query.output {
        match projection {
            BoundProjection::Entity { alias } if alias == &query.primary_alias => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(claim).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Entity { alias } if alias == &relationship.alias => {
                row.insert(
                    alias.clone(),
                    serde_json::to_value(evidence).map_err(Error::Serialization)?,
                );
            }
            BoundProjection::Field { alias, field } if alias == &query.primary_alias => {
                if let Some(value) = claim_field(claim, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Field { alias, field } if alias == &relationship.alias => {
                if let Some(value) = evidence_field(evidence, field) {
                    row.insert(format!("{alias}.{field}"), value);
                }
            }
            BoundProjection::Count => {
                return Err(Error::InvalidInput(
                    "COUNT projection reached evidence row materialization".into(),
                ));
            }
            _ => {
                return Err(Error::InvalidInput(
                    "evidence projection contains an unknown alias".into(),
                ));
            }
        }
    }
    Ok(serde_json::Value::Object(row))
}

fn consume_query_scan(scanned: &mut usize, limit: usize) -> Result<()> {
    *scanned = scanned.checked_add(1).ok_or_else(query_budget_exceeded)?;
    if *scanned > limit {
        Err(query_budget_exceeded())
    } else {
        Ok(())
    }
}

fn query_budget_exceeded() -> Error {
    Error::InvalidInput("query execution budget exceeded".into())
}

fn query_deadline(started: Instant, deadline: Duration) -> Result<()> {
    if started.elapsed() >= deadline {
        Err(Error::DeadlineExceeded)
    } else {
        Ok(())
    }
}

fn claim_predicate_matches(claim: &Claim, predicate: &BoundPredicate) -> bool {
    predicate_matches(claim_field(claim, &predicate.field).as_ref(), predicate)
}

fn resource_predicate_matches(resource: &ResourceObject, predicate: &BoundPredicate) -> bool {
    predicate_matches(
        resource_field(resource, &predicate.field).as_ref(),
        predicate,
    )
}

fn evidence_predicate_matches(evidence: &Evidence, predicate: &BoundPredicate) -> bool {
    predicate_matches(
        evidence_field(evidence, &predicate.field).as_ref(),
        predicate,
    )
}

fn predicate_matches(value: Option<&serde_json::Value>, predicate: &BoundPredicate) -> bool {
    let Some(value) = value else {
        return false;
    };
    match predicate.operator {
        PredicateOperator::Equal => value == &predicate.value,
        PredicateOperator::StartsWith => value
            .as_str()
            .zip(predicate.value.as_str())
            .is_some_and(|(value, prefix)| value.starts_with(prefix)),
        PredicateOperator::LessThan
        | PredicateOperator::LessThanOrEqual
        | PredicateOperator::GreaterThan
        | PredicateOperator::GreaterThanOrEqual => ordered_predicate_matches(
            compare_predicate_values(value, &predicate.value),
            predicate.operator,
        ),
    }
}

fn compare_predicate_values(
    left: &serde_json::Value,
    right: &serde_json::Value,
) -> Option<std::cmp::Ordering> {
    match (left, right) {
        (serde_json::Value::String(left), serde_json::Value::String(right)) => {
            Some(left.cmp(right))
        }
        (serde_json::Value::Number(left), serde_json::Value::Number(right)) => {
            match (left.as_i64(), right.as_i64()) {
                (Some(left), Some(right)) => Some(left.cmp(&right)),
                _ => left
                    .as_f64()
                    .zip(right.as_f64())
                    .map(|(left, right)| left.total_cmp(&right)),
            }
        }
        _ => None,
    }
}

fn ordered_predicate_matches(
    order: Option<std::cmp::Ordering>,
    operator: PredicateOperator,
) -> bool {
    order.is_some_and(|order| match operator {
        PredicateOperator::LessThan => order.is_lt(),
        PredicateOperator::LessThanOrEqual => order.is_le(),
        PredicateOperator::GreaterThan => order.is_gt(),
        PredicateOperator::GreaterThanOrEqual => order.is_ge(),
        PredicateOperator::Equal | PredicateOperator::StartsWith => false,
    })
}

fn project_claim(claim: &Claim, query: &BoundQuery) -> serde_json::Result<serde_json::Value> {
    if query.return_entity {
        return serde_json::to_value(claim);
    }
    Ok(serde_json::Value::Object(
        query
            .projections
            .iter()
            .filter_map(|field| claim_field(claim, field).map(|value| (field.clone(), value)))
            .collect(),
    ))
}

fn project_resource(
    resource: &ResourceObject,
    query: &BoundQuery,
) -> serde_json::Result<serde_json::Value> {
    if query.return_entity {
        return serde_json::to_value(resource);
    }
    Ok(serde_json::Value::Object(
        query
            .projections
            .iter()
            .filter_map(|field| resource_field(resource, field).map(|value| (field.clone(), value)))
            .collect(),
    ))
}

fn claim_field(claim: &Claim, field: &str) -> Option<serde_json::Value> {
    match field {
        "id" => Some(claim.id.clone().into()),
        "subject" => Some(claim.subject.clone().into()),
        "predicate" => Some(claim.predicate.clone().into()),
        "object" => serde_json::to_value(&claim.object).ok(),
        "status" => serde_json::to_value(claim.status).ok(),
        "valid_from" => Some(claim.valid_from.into()),
        "valid_to" => Some(claim.valid_to.map_or(serde_json::Value::Null, Into::into)),
        "system_from" => Some(claim.system_from.into()),
        "system_to" => Some(claim.system_to.map_or(serde_json::Value::Null, Into::into)),
        _ => None,
    }
}

fn resource_field(resource: &ResourceObject, field: &str) -> Option<serde_json::Value> {
    match field {
        "id" => Some(resource.id.clone().into()),
        "kind" => Some(resource.payload.type_name().into()),
        "version" => Some(resource.version.into()),
        "system_from" => Some(resource.system_from.into()),
        "system_to" => Some(
            resource
                .system_to
                .map_or(serde_json::Value::Null, Into::into),
        ),
        "deleted" => Some(resource.deleted.into()),
        _ => field
            .strip_prefix("attr.")
            .and_then(|name| resource.attributes.get(name).cloned()),
    }
}

fn evidence_field(evidence: &Evidence, field: &str) -> Option<serde_json::Value> {
    match field {
        "id" => Some(evidence.id.clone().into()),
        "artifact_uri" => Some(evidence.artifact_uri.clone().into()),
        "content_hash" => Some(evidence.content_hash.clone().into()),
        "locator" => Some(evidence.locator.clone().into()),
        "trust" => Some(evidence.trust.into()),
        "commit_seq" => Some(evidence.commit_seq.into()),
        _ => None,
    }
}

fn resource_valid_at(resource: &ResourceObject, valid_time: i64) -> bool {
    let valid_from = resource
        .attributes
        .get("valid_from")
        .and_then(serde_json::Value::as_i64);
    let valid_to = resource
        .attributes
        .get("valid_to")
        .and_then(serde_json::Value::as_i64);
    valid_from.is_none_or(|start| start <= valid_time)
        && valid_to.is_none_or(|end| valid_time < end)
}

fn query_error(error: cognivium_common::StableError) -> Error {
    Error::InvalidInput(format!("query {}: {}", error.code, error.message))
}

fn maintenance_error_code(error: &Error) -> &'static str {
    match error {
        Error::InvalidInput(_) => "INDEX_REBUILD_CONFIG_BLOCKED",
        Error::Conflict(_) => "INDEX_REBUILD_CONFLICT",
        Error::Corruption { .. } | Error::IncompatibleFormat(_) => "INDEX_REBUILD_CORRUPTION",
        Error::Io(_) | Error::Serialization(_) => "INDEX_REBUILD_IO",
        Error::AlreadyOpen(_) => "INDEX_REBUILD_LOCKED",
        Error::NotFound => "INDEX_REBUILD_NOT_FOUND",
        Error::Unauthorized | Error::Forbidden => "INDEX_REBUILD_AUTHORIZATION",
        Error::DeadlineExceeded => "INDEX_REBUILD_DEADLINE",
    }
}

fn validate_index_generation(generation: &GenerationRecord) -> Result<()> {
    let valid = match generation.descriptor.id.as_str() {
        "claim-current" => {
            generation.descriptor.provider.as_str() == "builtin.memory.hybrid"
                && generation.descriptor.domain == Domain::Claim
        }
        "claim-fulltext" => {
            generation.descriptor.provider.as_str() == "builtin.bm25"
                && generation.descriptor.domain == Domain::Claim
                && generation.artifact.is_some()
        }
        "claim-vector" => {
            generation.descriptor.provider.as_str() == "builtin.ann"
                && generation.descriptor.domain == Domain::Claim
                && generation.artifact.is_some()
        }
        "resource-current" => {
            generation.descriptor.provider.as_str() == "builtin.scalar"
                && generation.descriptor.domain == Domain::Resource
        }
        _ => false,
    };
    if !valid || generation.descriptor.generation.0 <= 1 {
        return Err(corrupt_message(
            "index generation descriptor or lifecycle is invalid",
        ));
    }
    Ok(())
}

fn initialize_directory(path: &Path) -> Result<()> {
    fs::create_dir_all(path)?;
    let format_path = path.join("FORMAT");
    if !format_path.exists() {
        let temporary = path.join("FORMAT.tmp");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(FORMAT_CONTENT.as_bytes())?;
        file.sync_all()?;
        fs::rename(temporary, &format_path)?;
        fs::write(path.join("CURRENT"), b"wal/MANIFEST.json\n")?;
        OpenOptions::new().read(true).open(path)?.sync_all()?;
    }
    Ok(())
}

fn validate_format(path: &Path) -> Result<()> {
    let actual = fs::read_to_string(path.join("FORMAT"))?;
    if actual != FORMAT_CONTENT {
        return Err(Error::IncompatibleFormat(actual));
    }
    Ok(())
}

fn apply_durable_record(state: &mut State, record: DurableRecord) -> Result<()> {
    let seq = record.commit_seq();
    match record {
        DurableRecord::Knowledge(record) => apply_record(state, *record),
        DurableRecord::Management(record) => apply_management_record(state, *record),
        DurableRecord::Integration(record) => apply_integration_record(state, *record),
    }?;
    state
        .index_catalog
        .advance_all(CommitSeq(seq))
        .map_err(integration_corruption)
}

fn validate_next_sequence(state: &State, format_version: u16, commit_seq: u64) -> Result<()> {
    if format_version != 1 {
        return Err(Error::IncompatibleFormat(format!(
            "transaction version {format_version}"
        )));
    }
    if commit_seq != state.commit_seq + 1 {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!(
                "non-contiguous commit sequence: expected {}, got {commit_seq}",
                state.commit_seq + 1
            ),
        });
    }
    Ok(())
}

fn apply_record(state: &mut State, record: TransactionRecord) -> Result<()> {
    validate_next_sequence(state, record.format_version, record.commit_seq)?;
    let claim_ids = record.claim.iter().map(|item| item.id.clone()).collect();
    let response = IngestResponse {
        status: record.observation.status,
        external_observation_id: record.observation.id.clone(),
        claim_ids,
        commit_seq: record.commit_seq,
        violations: record.observation.violations.clone(),
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    state.idempotency.insert(
        (
            record.observation.tenant_id.clone(),
            record.observation.idempotency_key.clone(),
        ),
        response,
    );
    state
        .observations
        .insert(record.observation.id.clone(), record.observation);
    if let Some(evidence) = &record.evidence {
        let document = evidence_statistics_document(evidence);
        state
            .statistics
            .replace(
                &evidence.tenant_id,
                StatisticsDomain::Evidence,
                None,
                Some(&document),
            )
            .map_err(integration_corruption)?;
    }
    if let Some(evidence) = record.evidence {
        state.evidence.insert(evidence.id.clone(), evidence);
    }
    if let Some(claim) = &record.claim
        && let Some(document) = claim_statistics_document(claim)
    {
        state
            .statistics
            .replace(
                &claim.tenant_id,
                StatisticsDomain::Claim,
                None,
                Some(&document),
            )
            .map_err(integration_corruption)?;
    }
    if let Some(claim) = record.claim {
        state.claim_versions.push(claim.clone());
        state.claims.insert(claim.id.clone(), claim);
    }
    state.audits.push(record.audit);
    if let Some(outbox) = record.outbox {
        state.outbox.push(outbox);
    }
    state
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    Ok(())
}

fn apply_management_record(state: &mut State, record: ManagementRecord) -> Result<()> {
    validate_next_sequence(state, record.format_version, record.commit_seq)?;
    match &record.operation {
        ManagementOperation::ClaimTransition {
            claim_id,
            expected_system_from,
            new_status,
            superseded_by,
            ..
        } => {
            let current = state
                .claims
                .get(claim_id)
                .filter(|claim| claim.tenant_id == record.tenant_id)
                .cloned()
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: format!("transition target {claim_id} does not exist"),
                })?;
            if current.system_from != *expected_system_from || current.system_to.is_some() {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("transition target {claim_id} version mismatch"),
                });
            }
            let before_statistics = claim_statistics_document(&current);
            let previous = state
                .claim_versions
                .iter_mut()
                .rev()
                .find(|claim| claim.id == *claim_id && claim.system_to.is_none())
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: format!("transition target {claim_id} has no open history version"),
                })?;
            previous.system_to = Some(record.commit_seq);
            let mut next = current;
            next.status = *new_status;
            next.system_from = record.commit_seq;
            next.system_to = None;
            next.superseded_by.clone_from(superseded_by);
            let after_statistics = claim_statistics_document(&next);
            state
                .statistics
                .replace(
                    &record.tenant_id,
                    StatisticsDomain::Claim,
                    before_statistics.as_ref(),
                    after_statistics.as_ref(),
                )
                .map_err(integration_corruption)?;
            state.claim_versions.push(next.clone());
            state.claims.insert(claim_id.clone(), next);
        }
        ManagementOperation::RegisterContext { context } => {
            if context.tenant_id != record.tenant_id {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: "context tenant does not match transaction tenant".into(),
                });
            }
            validate_context_record(context)?;
            state.active_contexts.insert(
                (record.tenant_id.clone(), context.context_id.clone()),
                context.content_hash.clone(),
            );
            state.contexts.insert(
                (record.tenant_id.clone(), context.content_hash.clone()),
                context.clone(),
            );
        }
        ManagementOperation::RegisterShapeSet { shape_set } => {
            if shape_set.tenant_id != record.tenant_id
                || shape_set.shape_set_id.trim().is_empty()
                || shape_set.generation == 0
                || shape_set.active
            {
                return Err(corrupt_message(
                    "ShapeSet registration metadata is inconsistent",
                ));
            }
            let compiled = compile_shapes(&shape_set.document, SemanticLimits::default())
                .map_err(integration_corruption)?;
            let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
            if actual_digest != shape_set.content_hash
                || actual_digest != shape_set.compiled_digest
                || compiled.profile != shape_set.processing_profile
            {
                return Err(corrupt_message(
                    "ShapeSet compiler proof does not match durable metadata",
                ));
            }
            let key = (
                record.tenant_id.clone(),
                shape_set.shape_set_id.clone(),
                shape_set.generation,
            );
            if state.shape_sets.contains_key(&key)
                || state
                    .shape_sets
                    .keys()
                    .filter(|(owner, id, _)| {
                        owner == &record.tenant_id && id == &shape_set.shape_set_id
                    })
                    .any(|(_, _, generation)| *generation >= shape_set.generation)
            {
                return Err(corrupt_message(
                    "ShapeSet generation is duplicate or non-monotonic",
                ));
            }
            state.compiled_shapes.insert(key.clone(), compiled);
            state.shape_sets.insert(key, shape_set.clone());
        }
        ManagementOperation::ActivateShapeSet {
            shape_set_id,
            generation,
            expected_active_generation,
        } => {
            let active_key = (record.tenant_id.clone(), shape_set_id.clone());
            let actual_active = state.active_shape_sets.get(&active_key).copied();
            if actual_active != *expected_active_generation {
                return Err(corrupt_message(
                    "ShapeSet activation expectation does not match durable state",
                ));
            }
            let target_key = (record.tenant_id.clone(), shape_set_id.clone(), *generation);
            if !state.compiled_shapes.contains_key(&target_key) {
                return Err(corrupt_message(
                    "ShapeSet activation target has no compiled program",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .shape_sets
                    .get_mut(&(record.tenant_id.clone(), shape_set_id.clone(), previous))
                    .ok_or_else(|| corrupt_message("active ShapeSet generation record is missing"))?
                    .active = false;
            }
            state
                .shape_sets
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("ShapeSet activation target is missing"))?
                .active = true;
            state.active_shape_sets.insert(active_key, *generation);
        }
        ManagementOperation::RegisterOntology { ontology } => {
            if ontology.tenant_id != record.tenant_id
                || ontology.ontology_id.trim().is_empty()
                || ontology.generation == 0
                || ontology.active
            {
                return Err(corrupt_message(
                    "Ontology registration metadata is inconsistent",
                ));
            }
            let compiled = compile_ontology(
                &ontology.document,
                SemanticLimits::default(),
                Deadline::after(Duration::from_secs(30)),
            )
            .map_err(integration_corruption)?;
            let actual_digest = digest_string(&compiled.digest);
            if actual_digest != ontology.content_hash
                || actual_digest != ontology.compiled_digest
                || compiled.profile != ontology.processing_profile
            {
                return Err(corrupt_message(
                    "Ontology compiler proof does not match durable metadata",
                ));
            }
            let key = (
                record.tenant_id.clone(),
                ontology.ontology_id.clone(),
                ontology.generation,
            );
            validate_new_schema_generation(
                state.ontologies.keys(),
                &key,
                "Ontology generation is duplicate or non-monotonic",
            )?;
            state.compiled_ontologies.insert(key.clone(), compiled);
            state.ontologies.insert(key, ontology.clone());
        }
        ManagementOperation::ActivateOntology {
            ontology_id,
            generation,
            expected_active_generation,
        } => {
            let active_key = (record.tenant_id.clone(), ontology_id.clone());
            let actual_active = state.active_ontologies.get(&active_key).copied();
            if actual_active != *expected_active_generation {
                return Err(corrupt_message(
                    "Ontology activation expectation does not match durable state",
                ));
            }
            let target_key = (record.tenant_id.clone(), ontology_id.clone(), *generation);
            if !state.compiled_ontologies.contains_key(&target_key) {
                return Err(corrupt_message(
                    "Ontology activation target has no compiled program",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .ontologies
                    .get_mut(&(record.tenant_id.clone(), ontology_id.clone(), previous))
                    .ok_or_else(|| corrupt_message("active Ontology generation is missing"))?
                    .active = false;
            }
            state
                .ontologies
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("Ontology activation target is missing"))?
                .active = true;
            state.active_ontologies.insert(active_key, *generation);
        }
        ManagementOperation::RegisterProjectionSet { projection_set } => {
            if projection_set.tenant_id != record.tenant_id
                || projection_set.projection_set_id.trim().is_empty()
                || projection_set.generation == 0
                || projection_set.status != ProjectionGenerationStatus::Registered
                || projection_set.build_snapshot.is_some()
                || projection_set.row_count != 0
                || projection_set.failure_count != 0
                || projection_set.result_digest.is_some()
            {
                return Err(corrupt_message(
                    "ProjectionSet registration metadata is inconsistent",
                ));
            }
            let compiled = compile_projection(&projection_set.document, SemanticLimits::default())
                .map_err(integration_corruption)?;
            let actual_digest = digest_string(&compiled.digest);
            if actual_digest != projection_set.content_hash
                || actual_digest != projection_set.compiled_digest
                || compiled.profile != projection_set.processing_profile
            {
                return Err(corrupt_message(
                    "ProjectionSet compiler proof does not match durable metadata",
                ));
            }
            let key = (
                record.tenant_id.clone(),
                projection_set.projection_set_id.clone(),
                projection_set.generation,
            );
            validate_new_schema_generation(
                state.projection_sets.keys(),
                &key,
                "ProjectionSet generation is duplicate or non-monotonic",
            )?;
            state.compiled_projection_sets.insert(key.clone(), compiled);
            state.projection_sets.insert(key, projection_set.clone());
        }
        ManagementOperation::BuildProjectionSet {
            projection_set_id,
            generation,
            snapshot_seq,
            rows,
            failure_count,
            result_digest,
        } => {
            if *snapshot_seq != state.commit_seq {
                return Err(corrupt_message(
                    "ProjectionSet build snapshot does not match durable head",
                ));
            }
            let key = (
                record.tenant_id.clone(),
                projection_set_id.clone(),
                *generation,
            );
            let compiled = state
                .compiled_projection_sets
                .get(&key)
                .ok_or_else(|| corrupt_message("ProjectionSet build target is missing"))?;
            if state
                .projection_sets
                .get(&key)
                .is_none_or(|value| value.status != ProjectionGenerationStatus::Registered)
            {
                return Err(corrupt_message(
                    "ProjectionSet build target is not registered",
                ));
            }
            let (expected_rows, expected_failures) = project_snapshot(
                state,
                &record.tenant_id,
                projection_set_id,
                *generation,
                compiled,
                record.commit_seq,
                Deadline::after(Duration::from_secs(30)),
            )?;
            if expected_failures != *failure_count
                || projection_result_digest(&expected_rows)? != *result_digest
                || projection_result_digest(rows)? != *result_digest
            {
                return Err(corrupt_message(
                    "ProjectionSet build proof does not match canonical snapshot",
                ));
            }
            let target = state
                .projection_sets
                .get_mut(&key)
                .ok_or_else(|| corrupt_message("ProjectionSet build target is missing"))?;
            target.build_snapshot = Some(*snapshot_seq);
            target.row_count = rows.len();
            target.failure_count = *failure_count;
            target.result_digest = Some(result_digest.clone());
            target.status = if *failure_count == 0 {
                ProjectionGenerationStatus::Ready
            } else {
                ProjectionGenerationStatus::Failed
            };
            if *failure_count == 0 {
                state.projection_rows.extend(rows.iter().cloned());
            } else if !rows.is_empty() {
                return Err(corrupt_message(
                    "failed ProjectionSet build contains partial rows",
                ));
            }
        }
        ManagementOperation::ActivateProjectionSet {
            projection_set_id,
            generation,
            expected_active_generation,
        } => {
            let active_key = (record.tenant_id.clone(), projection_set_id.clone());
            let actual_active = state.active_projection_sets.get(&active_key).copied();
            if actual_active != *expected_active_generation {
                return Err(corrupt_message(
                    "ProjectionSet activation expectation does not match durable state",
                ));
            }
            let target_key = (
                record.tenant_id.clone(),
                projection_set_id.clone(),
                *generation,
            );
            let target_status = state
                .projection_sets
                .get(&target_key)
                .map(|value| value.status)
                .ok_or_else(|| corrupt_message("ProjectionSet activation target is missing"))?;
            if !matches!(
                target_status,
                ProjectionGenerationStatus::Ready | ProjectionGenerationStatus::Retired
            ) {
                return Err(corrupt_message(
                    "ProjectionSet activation target is not ready",
                ));
            }
            if let Some(previous) = actual_active {
                state
                    .projection_sets
                    .get_mut(&(
                        record.tenant_id.clone(),
                        projection_set_id.clone(),
                        previous,
                    ))
                    .ok_or_else(|| corrupt_message("active ProjectionSet is missing"))?
                    .status = ProjectionGenerationStatus::Retired;
            }
            state
                .projection_sets
                .get_mut(&target_key)
                .ok_or_else(|| corrupt_message("ProjectionSet activation target is missing"))?
                .status = ProjectionGenerationStatus::Active;
            state.active_projection_sets.insert(active_key, *generation);
        }
    }
    let response = ManagementResponse {
        commit_seq: record.commit_seq,
        resource_id: record.outbox.aggregate_id.clone(),
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    state
        .management_idempotency
        .insert((record.tenant_id.clone(), record.idempotency_key), response);
    state.audits.push(record.audit);
    state.outbox.push(record.outbox);
    state
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    Ok(())
}

fn apply_integration_record(state: &mut State, record: IntegrationRecord) -> Result<()> {
    validate_next_sequence(state, record.format_version, record.commit_seq)?;
    let (id, version) = match &record.operation {
        IntegrationOperation::UpsertSemanticDocument {
            document,
            derived,
            rows,
        } => {
            apply_semantic_document(
                state,
                &record.tenant_id,
                document,
                derived,
                rows,
                record.commit_seq,
            )?;
            (document.id.clone(), document.version)
        }
        IntegrationOperation::UpsertResource { object }
        | IntegrationOperation::DeleteResource { object } => {
            validate_owned(&record.tenant_id, &object.tenant_id, &object.id)?;
            object.payload.validate().map_err(integration_corruption)?;
            if !object.deleted {
                validate_resource_references(state, &record.tenant_id, &object.payload)
                    .map_err(as_corruption)?;
            }
            validate_entity_identity(state, &record.tenant_id, &object.id, &object.payload)
                .map_err(as_corruption)?;
            let before_statistics = state
                .resources
                .get(&object.id)
                .and_then(resource_statistics_document);
            let after_statistics = resource_statistics_document(object);
            close_resource_version(state, object, record.commit_seq)?;
            state.resource_versions.push(object.clone());
            state.resources.insert(object.id.clone(), object.clone());
            state
                .statistics
                .replace(
                    &record.tenant_id,
                    StatisticsDomain::Resource,
                    before_statistics.as_ref(),
                    after_statistics.as_ref(),
                )
                .map_err(integration_corruption)?;
            (object.id.clone(), object.version)
        }
        IntegrationOperation::UpsertMemory { memory }
        | IntegrationOperation::DeleteMemory { memory } => {
            validate_owned(&record.tenant_id, &memory.tenant_id, &memory.id)?;
            for id in &memory.provenance_ids {
                if state
                    .provenance
                    .get(id)
                    .is_none_or(|item| item.tenant_id != record.tenant_id)
                {
                    return Err(corrupt_message(format!(
                        "memory {} has an invalid provenance reference",
                        memory.id
                    )));
                }
            }
            close_memory_version(state, memory, record.commit_seq)?;
            state.memory_versions.push(memory.clone());
            state.memories.insert(memory.id.clone(), memory.clone());
            (memory.id.clone(), memory.version)
        }
        IntegrationOperation::RegisterProvenance { reference } => {
            validate_owned(&record.tenant_id, &reference.tenant_id, &reference.id)?;
            if state.provenance.contains_key(&reference.id) {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("duplicate provenance reference {}", reference.id),
                });
            }
            if state.provenance.values().any(|item| {
                item.tenant_id == reference.tenant_id
                    && item.kind == reference.kind
                    && item.external_id == reference.external_id
                    && item.version == reference.version
            }) {
                return Err(corrupt_message("duplicate provenance identity"));
            }
            state
                .provenance
                .insert(reference.id.clone(), reference.clone());
            (reference.id.clone(), 1)
        }
        IntegrationOperation::RecordExecution { receipt } => {
            validate_owned(&record.tenant_id, &receipt.tenant_id, &receipt.id)?;
            if state.receipts.contains_key(&receipt.id) {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("duplicate execution receipt {}", receipt.id),
                });
            }
            if receipt.finished_at < receipt.started_at
                || receipt
                    .knowledge_snapshot
                    .is_some_and(|snapshot| snapshot >= record.commit_seq)
                || receipt.external_provenance_ids.iter().any(|id| {
                    state
                        .provenance
                        .get(id)
                        .is_none_or(|item| item.tenant_id != record.tenant_id)
                })
            {
                return Err(corrupt_message(format!(
                    "execution receipt {} has invalid time, snapshot or provenance",
                    receipt.id
                )));
            }
            state.receipts.insert(receipt.id.clone(), receipt.clone());
            (receipt.id.clone(), 1)
        }
        IntegrationOperation::AckOutbox {
            consumer,
            acknowledged_seq,
        } => {
            let previous = state
                .outbox_cursors
                .get(&(record.tenant_id.clone(), consumer.clone()))
                .map_or(0, |item| item.acknowledged_seq);
            if *acknowledged_seq < previous || *acknowledged_seq >= record.commit_seq {
                return Err(corrupt_message("outbox cursor is not monotonic"));
            }
            let cursor = OutboxCursor {
                consumer: consumer.clone(),
                acknowledged_seq: *acknowledged_seq,
                commit_seq: record.commit_seq,
            };
            state
                .outbox_cursors
                .insert((record.tenant_id.clone(), consumer.clone()), cursor);
            (format!("outbox-cursor:{consumer}"), *acknowledged_seq)
        }
        IntegrationOperation::PublishIndexGeneration { generation } => {
            validate_index_generation(generation)?;
            state
                .index_catalog
                .publish_ready(generation.clone())
                .map_err(integration_corruption)?;
            (
                generation.descriptor.id.as_str().to_owned(),
                generation.descriptor.generation.0,
            )
        }
        IntegrationOperation::ActivateIndexGeneration { activation } => {
            state
                .index_catalog
                .advance_all(CommitSeq(record.commit_seq))
                .map_err(integration_corruption)?;
            let actual = state
                .index_catalog
                .activate(
                    &activation.index_id,
                    activation.current,
                    activation.previous,
                    CommitSeq(record.commit_seq),
                )
                .map_err(integration_corruption)?;
            if actual != *activation {
                return Err(corrupt_message("index activation payload is inconsistent"));
            }
            (
                activation.index_id.as_str().to_owned(),
                activation.current.0,
            )
        }
        IntegrationOperation::RollbackIndexGeneration { activation } => {
            let previous = activation.previous.ok_or_else(|| {
                corrupt_message("index rollback must declare the previous active generation")
            })?;
            state
                .index_catalog
                .advance_all(CommitSeq(record.commit_seq))
                .map_err(integration_corruption)?;
            let actual = state
                .index_catalog
                .rollback(
                    &activation.index_id,
                    activation.current,
                    previous,
                    CommitSeq(record.commit_seq),
                )
                .map_err(integration_corruption)?;
            if actual != *activation {
                return Err(corrupt_message("index rollback payload is inconsistent"));
            }
            (
                activation.index_id.as_str().to_owned(),
                activation.current.0,
            )
        }
        IntegrationOperation::ReclaimIndexGenerations { reclamation } => {
            if reclamation.commit_seq != CommitSeq(record.commit_seq) {
                return Err(corrupt_message(
                    "index reclamation payload has an invalid commit sequence",
                ));
            }
            state
                .index_catalog
                .advance_all(CommitSeq(record.commit_seq))
                .map_err(integration_corruption)?;
            let actual = state
                .index_catalog
                .reclaim(
                    &reclamation.index_id,
                    &reclamation.generations,
                    CommitSeq(record.commit_seq),
                )
                .map_err(integration_corruption)?;
            if actual != *reclamation {
                return Err(corrupt_message("index reclamation payload is inconsistent"));
            }
            (
                reclamation.index_id.as_str().to_owned(),
                u64::try_from(reclamation.generations.len()).unwrap_or(u64::MAX),
            )
        }
    };
    let response = ManagedWriteResponse {
        id,
        version,
        commit_seq: record.commit_seq,
        trace_id: record.audit.id.clone(),
        idempotent_replay: false,
    };
    state
        .integration_idempotency
        .insert((record.tenant_id.clone(), record.idempotency_key), response);
    state.audits.push(record.audit);
    if let Some(outbox) = record.outbox {
        state.outbox.push(outbox);
    }
    state
        .statistics
        .advance(record.commit_seq)
        .map_err(integration_corruption)?;
    state.commit_seq = record.commit_seq;
    Ok(())
}

fn validate_owned(tenant: &str, object_tenant: &str, id: &str) -> Result<()> {
    if tenant != object_tenant {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!("object {id} tenant does not match transaction tenant"),
        });
    }
    Ok(())
}

fn close_resource_version(state: &mut State, next: &ResourceObject, seq: u64) -> Result<()> {
    let current = state.resources.get(&next.id);
    let expected_version = current.map_or(1, |item| item.version + 1);
    if next.version != expected_version || next.system_from != seq || next.system_to.is_some() {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!("resource {} version interval is invalid", next.id),
        });
    }
    if current.is_some() {
        let previous = state
            .resource_versions
            .iter_mut()
            .rev()
            .find(|item| item.id == next.id && item.system_to.is_none())
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: format!("resource {} has no open version", next.id),
            })?;
        previous.system_to = Some(seq);
    }
    Ok(())
}

fn close_memory_version(state: &mut State, next: &MemoryRecord, seq: u64) -> Result<()> {
    let current = state.memories.get(&next.id);
    let expected_version = current.map_or(1, |item| item.version + 1);
    if next.version != expected_version || next.system_from != seq || next.system_to.is_some() {
        return Err(Error::Corruption {
            offset: 0,
            reason: format!("memory {} version interval is invalid", next.id),
        });
    }
    if current.is_some() {
        let previous = state
            .memory_versions
            .iter_mut()
            .rev()
            .find(|item| item.id == next.id && item.system_to.is_none())
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: format!("memory {} has no open version", next.id),
            })?;
        previous.system_to = Some(seq);
    }
    Ok(())
}

fn apply_semantic_document(
    state: &mut State,
    tenant: &str,
    document: &SemanticDocumentRecord,
    derived: &[DerivedSemanticRecord],
    rows: &[TypedProjectionRecord],
    seq: u64,
) -> Result<()> {
    validate_owned(tenant, &document.tenant_id, &document.id)?;
    if document.system_from != seq || document.system_to.is_some() || document.deleted {
        return Err(corrupt_message(
            "semantic document version interval is inconsistent",
        ));
    }
    let current = state.semantic_documents.get(&document.id);
    let actual_next = current
        .map_or(0, |value| value.version)
        .checked_add(1)
        .ok_or_else(|| corrupt_message("semantic document version exhausted"))?;
    if document.version != actual_next
        || current.is_some_and(|value| value.tenant_id != tenant || value.deleted)
    {
        return Err(corrupt_message(
            "semantic document version is duplicate or non-monotonic",
        ));
    }
    let context_record = state
        .contexts
        .get(&(tenant.into(), document.context_hash.clone()))
        .filter(|record| record.generation == document.context_generation)
        .ok_or_else(|| corrupt_message("semantic document Context proof is missing"))?;
    let context = compile_context(&context_record.document, SemanticLimits::default())
        .map_err(integration_corruption)?;
    let processed = process_document(
        &document.source_document,
        &context,
        SemanticLimits::default(),
        Deadline::after(Duration::from_secs(30)),
    )
    .map_err(integration_corruption)?;
    if processed != document.processed {
        return Err(corrupt_message(
            "semantic document canonical proof does not reproduce",
        ));
    }
    let active_shapes: BTreeMap<_, _> = state
        .active_shape_sets
        .iter()
        .filter(|((owner, _), _)| owner == tenant)
        .map(|((_, id), generation)| (id.clone(), *generation))
        .collect();
    if active_shapes != document.shape_generations {
        return Err(corrupt_message(
            "semantic document ShapeSet proof does not match active generations",
        ));
    }
    validate_semantic_shapes(
        state,
        tenant,
        &processed,
        Deadline::after(Duration::from_secs(30)),
    )
    .map_err(as_corruption)?;
    let ontology = match (
        document.ontology_id.as_deref(),
        document.ontology_generation,
        document.ontology_digest.as_deref(),
    ) {
        (None, None, None) => None,
        (Some(id), Some(generation), Some(digest)) => {
            if state
                .active_ontologies
                .get(&(tenant.into(), id.into()))
                .copied()
                != Some(generation)
            {
                return Err(corrupt_message(
                    "semantic document Ontology generation was not active",
                ));
            }
            let compiled = state
                .compiled_ontologies
                .get(&(tenant.into(), id.into(), generation))
                .ok_or_else(|| corrupt_message("semantic document Ontology is missing"))?;
            if digest_string(&compiled.digest) != digest {
                return Err(corrupt_message(
                    "semantic document Ontology digest does not match",
                ));
            }
            Some((id, generation, compiled))
        }
        _ => {
            return Err(corrupt_message(
                "semantic document Ontology proof is incomplete",
            ));
        }
    };
    let expected_derived = ontology
        .map(|(id, generation, compiled)| {
            infer_document(
                &processed,
                compiled,
                SemanticLimits::default(),
                Deadline::after(Duration::from_secs(30)),
            )
            .map_err(integration_corruption)
            .map(|statements| {
                statements
                    .into_iter()
                    .map(|statement| DerivedSemanticRecord {
                        tenant_id: tenant.into(),
                        semantic_document_id: document.id.clone(),
                        semantic_document_version: document.version,
                        ontology_id: id.into(),
                        ontology_generation: generation,
                        statement,
                        system_from: seq,
                        system_to: None,
                    })
                    .collect::<Vec<_>>()
            })
        })
        .transpose()?
        .unwrap_or_default();
    if semantic_value_digest(&expected_derived)? != semantic_value_digest(derived)? {
        return Err(corrupt_message(
            "semantic document derived proof does not reproduce",
        ));
    }
    match (
        document.projection_set_id.as_deref(),
        document.projection_generation,
        document.projection_digest.as_deref(),
        document.projection_status,
    ) {
        (None, None, None, SemanticProjectionStatus::NotRequested) if rows.is_empty() => {}
        (Some(id), Some(generation), Some(digest), status) => {
            if state
                .active_projection_sets
                .get(&(tenant.into(), id.into()))
                .copied()
                != Some(generation)
            {
                return Err(corrupt_message(
                    "semantic document ProjectionSet generation was not active",
                ));
            }
            let compiled = state
                .compiled_projection_sets
                .get(&(tenant.into(), id.into(), generation))
                .ok_or_else(|| corrupt_message("semantic document ProjectionSet is missing"))?;
            if digest_string(&compiled.digest) != digest {
                return Err(corrupt_message(
                    "semantic document ProjectionSet digest does not match",
                ));
            }
            let result = execute_projection(
                &processed,
                ontology.map(|(_, _, compiled)| compiled),
                compiled,
                SemanticLimits::default(),
                Deadline::after(Duration::from_secs(30)),
            );
            match (status, result) {
                (SemanticProjectionStatus::Succeeded, Ok(projected)) => {
                    let expected_rows: Vec<_> = projected
                        .into_iter()
                        .map(|row| TypedProjectionRecord {
                            tenant_id: tenant.into(),
                            semantic_document_id: document.id.clone(),
                            semantic_document_version: document.version,
                            projection_set_id: id.into(),
                            projection_generation: generation,
                            row,
                            system_from: seq,
                            system_to: None,
                        })
                        .collect();
                    if projection_result_digest(&expected_rows)? != projection_result_digest(rows)?
                        || document.projection_error_code.is_some()
                    {
                        return Err(corrupt_message(
                            "semantic document projection proof does not reproduce",
                        ));
                    }
                }
                (SemanticProjectionStatus::Failed, Err(error))
                    if rows.is_empty()
                        && document.projection_error_code.as_deref() == Some(&error.code) => {}
                _ => {
                    return Err(corrupt_message(
                        "semantic document projection status is inconsistent",
                    ));
                }
            }
        }
        _ => {
            return Err(corrupt_message(
                "semantic document ProjectionSet proof is incomplete",
            ));
        }
    }
    if current.is_some() {
        state
            .semantic_document_versions
            .iter_mut()
            .rev()
            .find(|value| value.id == document.id && value.system_to.is_none())
            .ok_or_else(|| corrupt_message("semantic document open history is missing"))?
            .system_to = Some(seq);
        for value in state
            .derived_semantics
            .iter_mut()
            .filter(|value| value.semantic_document_id == document.id && value.system_to.is_none())
        {
            value.system_to = Some(seq);
        }
        for value in state
            .projection_rows
            .iter_mut()
            .filter(|value| value.semantic_document_id == document.id && value.system_to.is_none())
        {
            value.system_to = Some(seq);
        }
    }
    state.semantic_document_versions.push(document.clone());
    state
        .semantic_documents
        .insert(document.id.clone(), document.clone());
    state.derived_semantics.extend(derived.iter().cloned());
    state.projection_rows.extend(rows.iter().cloned());
    Ok(())
}

fn semantic_value_digest<T: Serialize + ?Sized>(value: &T) -> Result<String> {
    let value = serde_json::to_value(value)?;
    let canonical = canonical_json(&value, derived_result_limits()).map_err(semantic_error)?;
    Ok(digest_string(&Digest::blake3(canonical.as_bytes())))
}

fn derived_result_limits() -> SemanticLimits {
    SemanticLimits {
        max_bytes: 60 * 1024 * 1024,
        max_depth: 64,
        max_nodes: 2_000_000,
        max_terms: 4_096,
        max_values: 1_000_000,
    }
}

fn validate_schema_identity(
    tenant: &str,
    idempotency_key: &str,
    schema_id: &str,
    actor: &str,
) -> Result<()> {
    if tenant.trim().is_empty()
        || idempotency_key.trim().is_empty()
        || idempotency_key.len() > 512
        || schema_id.trim().is_empty()
        || schema_id.len() > 1_024
        || actor.trim().is_empty()
        || actor.len() > 1_024
    {
        return Err(Error::InvalidInput(
            "tenant, bounded idempotency key, schema ID and actor are required".into(),
        ));
    }
    Ok(())
}

fn validate_semantic_deadline(deadline_ms: u64) -> Result<()> {
    if deadline_ms == 0 || deadline_ms > 30_000 {
        Err(Error::InvalidInput(
            "deadline_ms must be within 1..30000".into(),
        ))
    } else {
        Ok(())
    }
}

fn digest_string(digest: &Digest) -> String {
    format!("{}:{}", digest.algorithm, digest.value)
}

fn next_schema_generation(
    generations: impl Iterator<Item = u64>,
    schema_kind: &str,
) -> Result<u64> {
    generations
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| Error::Conflict(format!("{schema_kind} generation exhausted")))
}

fn validate_new_schema_generation<'a>(
    mut keys: impl Iterator<Item = &'a (String, String, u64)>,
    candidate: &(String, String, u64),
    message: &str,
) -> Result<()> {
    if keys.any(|(tenant, schema_id, generation)| {
        tenant == &candidate.0 && schema_id == &candidate.1 && generation >= &candidate.2
    }) {
        Err(corrupt_message(message))
    } else {
        Ok(())
    }
}

fn management_replay(
    state: &RwLock<State>,
    tenant: &str,
    idempotency_key: &str,
) -> Result<Option<ManagementResponse>> {
    Ok(state
        .read()
        .map_err(lock_error)?
        .management_idempotency
        .get(&(tenant.into(), idempotency_key.into()))
        .cloned()
        .map(|mut response| {
            response.idempotent_replay = true;
            response
        }))
}

fn next_object_version(current: Option<u64>, expected: Option<u64>) -> Result<u64> {
    match (current, expected) {
        (None, None) => Ok(1),
        (Some(actual), Some(expected)) if actual == expected => actual
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("object version exhausted".into())),
        (None, Some(_)) => Err(Error::NotFound),
        _ => Err(Error::Conflict("expected_version mismatch".into())),
    }
}

fn active_ontology<'a>(
    state: &'a State,
    tenant: &str,
    ontology_id: Option<&str>,
) -> Result<Option<(&'a OntologyRecord, &'a Digest, &'a CompiledOntology)>> {
    let Some(ontology_id) = ontology_id else {
        return Ok(None);
    };
    let generation = state
        .active_ontologies
        .get(&(tenant.into(), ontology_id.into()))
        .copied()
        .ok_or(Error::NotFound)?;
    let key = (tenant.into(), ontology_id.into(), generation);
    let record = state
        .ontologies
        .get(&key)
        .ok_or_else(|| corrupt_message("active Ontology generation record is missing"))?;
    let compiled = state
        .compiled_ontologies
        .get(&key)
        .ok_or_else(|| corrupt_message("active Ontology compiled program is missing"))?;
    Ok(Some((record, &compiled.digest, compiled)))
}

fn active_projection<'a>(
    state: &'a State,
    tenant: &str,
    projection_set_id: Option<&str>,
) -> Result<
    Option<(
        &'a ProjectionSetRecord,
        &'a Digest,
        &'a CompiledProjectionSet,
    )>,
> {
    let Some(projection_set_id) = projection_set_id else {
        return Ok(None);
    };
    let generation = state
        .active_projection_sets
        .get(&(tenant.into(), projection_set_id.into()))
        .copied()
        .ok_or(Error::NotFound)?;
    let key = (tenant.into(), projection_set_id.into(), generation);
    let record = state
        .projection_sets
        .get(&key)
        .ok_or_else(|| corrupt_message("active ProjectionSet generation record is missing"))?;
    let compiled = state
        .compiled_projection_sets
        .get(&key)
        .ok_or_else(|| corrupt_message("active ProjectionSet compiled program is missing"))?;
    Ok(Some((record, &compiled.digest, compiled)))
}

fn validate_semantic_shapes(
    state: &State,
    tenant: &str,
    processed: &ProcessedDocument,
    deadline: Deadline,
) -> Result<BTreeMap<String, u64>> {
    let mut generations = BTreeMap::new();
    for ((owner, shape_set_id), generation) in &state.active_shape_sets {
        if owner != tenant {
            continue;
        }
        let compiled = state
            .compiled_shapes
            .get(&(owner.clone(), shape_set_id.clone(), *generation))
            .ok_or_else(|| corrupt_message("active ShapeSet compiled program is missing"))?;
        for node in &processed.flattened {
            let report = validate_node(
                compiled,
                ShapeTarget::Observation,
                node,
                SemanticLimits::default(),
                deadline,
            )
            .map_err(semantic_error)?;
            if let Some(violation) = report.violations.first() {
                return Err(Error::InvalidInput(format!(
                    "ShapeSet validation failed at {} ({})",
                    violation.path, violation.constraint
                )));
            }
        }
        generations.insert(shape_set_id.clone(), *generation);
    }
    Ok(generations)
}

#[allow(clippy::too_many_arguments)]
fn project_snapshot(
    state: &State,
    tenant: &str,
    projection_set_id: &str,
    projection_generation: u64,
    compiled: &CompiledProjectionSet,
    system_from: u64,
    deadline: Deadline,
) -> Result<(Vec<TypedProjectionRecord>, usize)> {
    let mut rows = Vec::new();
    let mut failure_count = 0_usize;
    for document in state
        .semantic_documents
        .values()
        .filter(|document| document.tenant_id == tenant && !document.deleted)
    {
        deadline.check().map_err(semantic_error)?;
        let ontology = match (&document.ontology_id, document.ontology_generation) {
            (Some(ontology_id), Some(generation)) => {
                state
                    .compiled_ontologies
                    .get(&(tenant.into(), ontology_id.clone(), generation))
            }
            _ => None,
        };
        match execute_projection(
            &document.processed,
            ontology,
            compiled,
            SemanticLimits::default(),
            deadline,
        ) {
            Ok(projected) => rows.extend(projected.into_iter().map(|row| TypedProjectionRecord {
                tenant_id: tenant.into(),
                semantic_document_id: document.id.clone(),
                semantic_document_version: document.version,
                projection_set_id: projection_set_id.into(),
                projection_generation,
                row,
                system_from,
                system_to: None,
            })),
            Err(_) => {
                failure_count = failure_count.checked_add(1).ok_or_else(|| {
                    Error::InvalidInput("projection failure count overflow".into())
                })?;
            }
        }
        if rows.len() > 10_000 {
            return Err(Error::InvalidInput(
                "ProjectionSet shadow row budget exceeded".into(),
            ));
        }
    }
    if failure_count > 0 {
        rows.clear();
    }
    rows.sort_by(|left, right| left.row.row_id.cmp(&right.row.row_id));
    Ok((rows, failure_count))
}

fn projection_result_digest(rows: &[TypedProjectionRecord]) -> Result<String> {
    let value = serde_json::to_value(rows)?;
    let canonical = canonical_json(&value, derived_result_limits()).map_err(semantic_error)?;
    Ok(digest_string(&Digest::blake3(canonical.as_bytes())))
}

fn validate_resource_shapes(
    state: &State,
    tenant: &str,
    resource_id: &str,
    request: &ResourceWriteRequest,
) -> Result<()> {
    if state
        .active_shape_sets
        .keys()
        .all(|(owner, _)| owner != tenant)
    {
        return Ok(());
    }
    let (node, specific_target) = resource_shape_node(resource_id, request);
    for ((owner, shape_set_id), generation) in &state.active_shape_sets {
        if owner != tenant {
            continue;
        }
        let compiled = state
            .compiled_shapes
            .get(&(owner.clone(), shape_set_id.clone(), *generation))
            .ok_or_else(|| Error::Corruption {
                offset: 0,
                reason: "active ShapeSet compiled program is missing".into(),
            })?;
        let targets = if specific_target == ShapeTarget::Resource {
            vec![ShapeTarget::Resource]
        } else {
            vec![ShapeTarget::Resource, specific_target]
        };
        for target in targets {
            let report = validate_node(
                compiled,
                target,
                &node,
                SemanticLimits::default(),
                Deadline::after(Duration::from_millis(100)),
            )
            .map_err(semantic_error)?;
            if let Some(violation) = report.violations.first() {
                return Err(Error::InvalidInput(format!(
                    "ShapeSet validation failed at {} ({})",
                    violation.path, violation.constraint
                )));
            }
        }
    }
    Ok(())
}

fn resource_shape_node(
    resource_id: &str,
    request: &ResourceWriteRequest,
) -> (serde_json::Value, ShapeTarget) {
    let mut node = serde_json::Map::from_iter([
        ("id".into(), serde_json::Value::String(resource_id.into())),
        (
            "kind".into(),
            serde_json::Value::String(request.payload.type_name().into()),
        ),
    ]);
    let target = match &request.payload {
        ResourcePayload::Resource { iri, types, scope } => {
            node.insert("iri".into(), iri.clone().into());
            node.insert(
                "types".into(),
                serde_json::Value::Array(types.iter().cloned().map(Into::into).collect()),
            );
            node.insert("scope".into(), scope.clone().into());
            ShapeTarget::Resource
        }
        ResourcePayload::Entity {
            canonical_id,
            entity_type,
            state,
            aliases,
        } => {
            node.insert("canonical_id".into(), canonical_id.clone().into());
            node.insert("entity_type".into(), entity_type.clone().into());
            node.insert("state".into(), state.clone().into());
            node.insert(
                "aliases".into(),
                serde_json::Value::Array(aliases.iter().cloned().map(Into::into).collect()),
            );
            ShapeTarget::Entity
        }
        ResourcePayload::Artifact {
            uri,
            content_digest,
            mime_type,
            license,
            retention_class,
            legal_hold,
        } => {
            node.insert("uri".into(), uri.clone().into());
            node.insert("content_digest".into(), content_digest.clone().into());
            node.insert("mime_type".into(), mime_type.clone().into());
            node.insert("legal_hold".into(), (*legal_hold).into());
            if let Some(value) = license {
                node.insert("license".into(), value.clone().into());
            }
            if let Some(value) = retention_class {
                node.insert("retention_class".into(), value.clone().into());
            }
            ShapeTarget::Artifact
        }
        ResourcePayload::Chunk {
            artifact_id,
            locator,
            text,
            content_digest,
        } => {
            node.insert("artifact_id".into(), artifact_id.clone().into());
            node.insert("locator".into(), locator.clone().into());
            node.insert("text".into(), text.clone().into());
            if let Some(value) = content_digest {
                node.insert("content_digest".into(), value.clone().into());
            }
            ShapeTarget::Chunk
        }
    };
    for (key, value) in &request.attributes {
        node.entry(key.clone()).or_insert_with(|| value.clone());
    }
    (serde_json::Value::Object(node), target)
}

fn validate_context_document(context_id: &str, document: &serde_json::Value) -> Result<()> {
    if context_id.trim().is_empty() || context_id.len() > 1024 {
        return Err(Error::InvalidInput(
            "context_id must contain 1..1024 bytes".into(),
        ));
    }
    let bytes = serde_json::to_vec(document)?;
    if bytes.len() > 1024 * 1024 {
        return Err(Error::InvalidInput("context document exceeds 1 MiB".into()));
    }
    let object = document
        .as_object()
        .ok_or_else(|| Error::InvalidInput("context document must be an object".into()))?;
    let context = object
        .get("@context")
        .ok_or_else(|| Error::InvalidInput("context document requires @context".into()))?;
    if context.as_str().is_some()
        || context
            .as_array()
            .is_some_and(|values| values.iter().any(serde_json::Value::is_string))
    {
        return Err(Error::InvalidInput(
            "remote context references are not allowed in a registered document".into(),
        ));
    }
    if let Some(definitions) = context.as_object() {
        for protected in ["tenant_id", "security_labels", "acl", "purpose"] {
            if definitions.contains_key(protected) {
                return Err(Error::InvalidInput(format!(
                    "security-critical term {protected} cannot be redefined"
                )));
            }
        }
    }
    let mut nodes = 0_usize;
    validate_json_limits(document, 0, &mut nodes)
}

fn validate_context_record(context: &ContextRecord) -> Result<()> {
    let compiled = compile_context(&context.document, SemanticLimits::default())
        .map_err(integration_corruption)?;
    let actual_digest = format!("{}:{}", compiled.digest.algorithm, compiled.digest.value);
    if actual_digest != context.content_hash
        || (!context.compiled_digest.is_empty() && actual_digest != context.compiled_digest)
        || (!context.processing_profile.is_empty()
            && context.processing_profile != cognivium_semantic::SEMANTIC_PROFILE)
    {
        return Err(corrupt_message(
            "Context compiler proof does not match durable metadata",
        ));
    }
    Ok(())
}

fn validate_json_limits(value: &serde_json::Value, depth: usize, nodes: &mut usize) -> Result<()> {
    *nodes = nodes
        .checked_add(1)
        .ok_or_else(|| Error::InvalidInput("context node count overflow".into()))?;
    if depth > 64 || *nodes > 100_000 {
        return Err(Error::InvalidInput(
            "context exceeds depth or node-count limit".into(),
        ));
    }
    match value {
        serde_json::Value::Object(map) => {
            if map.contains_key("@import") {
                return Err(Error::InvalidInput(
                    "@import is not allowed in registered contexts".into(),
                ));
            }
            for (key, child) in map {
                if key.len() > 4096 {
                    return Err(Error::InvalidInput("context key exceeds 4096 bytes".into()));
                }
                validate_json_limits(child, depth + 1, nodes)?;
            }
        }
        serde_json::Value::Array(values) => {
            for child in values {
                validate_json_limits(child, depth + 1, nodes)?;
            }
        }
        serde_json::Value::String(value) if value.len() > 64 * 1024 => {
            return Err(Error::InvalidInput("context string exceeds 64 KiB".into()));
        }
        _ => {}
    }
    Ok(())
}

fn validate_observation(config: &DatabaseConfig, input: &ObservationInput) -> Vec<GateViolation> {
    let mut violations = Vec::new();
    let mut add = |rule: &str, code: &str, message: &str| {
        violations.push(GateViolation {
            rule_id: rule.into(),
            rule_version: 1,
            reason_code: code.into(),
            message: message.into(),
        })
    };
    if input.subject.trim().is_empty() || input.subject.len() > 4096 {
        add(
            "schema.subject",
            "INVALID_SUBJECT",
            "subject must contain 1..4096 bytes",
        );
    }
    if input.predicate.trim().is_empty() || input.predicate.len() > 1024 {
        add(
            "schema.predicate",
            "INVALID_PREDICATE",
            "predicate must contain 1..1024 bytes",
        );
    }
    if input.text.len() > config.max_text_bytes {
        add(
            "limits.text",
            "LIMIT_TEXT_BYTES",
            "text exceeds configured byte limit",
        );
    }
    if input.evidence.artifact_uri.trim().is_empty()
        || input.evidence.content_hash.trim().is_empty()
        || input.evidence.locator.trim().is_empty()
    {
        add(
            "evidence.locator",
            "INVALID_EVIDENCE",
            "artifact URI, content hash and locator are required",
        );
    }
    if !input.confidence.is_finite() || !(0.0..=1.0).contains(&input.confidence) {
        add(
            "quality.confidence",
            "INVALID_CONFIDENCE",
            "confidence must be finite in [0,1]",
        );
    }
    if !input.evidence.trust.is_finite() || !(0.0..=1.0).contains(&input.evidence.trust) {
        add(
            "quality.trust",
            "INVALID_TRUST",
            "source trust must be finite in [0,1]",
        );
    }
    if input.valid_to.is_some_and(|end| end <= input.valid_from) {
        add(
            "temporal.interval",
            "INVALID_VALID_TIME",
            "valid_to must be greater than valid_from",
        );
    }
    if input.embedding.len() > config.max_embedding_dimensions {
        add(
            "limits.embedding",
            "LIMIT_VECTOR_DIMENSION",
            "embedding exceeds configured dimensions",
        );
    }
    if input.embedding.iter().any(|value| !value.is_finite()) {
        add(
            "vector.values",
            "INVALID_VECTOR",
            "embedding values must be finite",
        );
    }
    violations
}

fn verify_records(records: &[DurableRecord]) -> Result<VerificationReport> {
    let mut state = State::default();
    for record in records.iter().cloned() {
        if let DurableRecord::Knowledge(knowledge) = &record
            && let Some(claim) = &knowledge.claim
        {
            let item = knowledge
                .evidence
                .as_ref()
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: format!("claim {} has no evidence transaction", claim.id),
                })?;
            if !claim.evidence_ids.contains(&item.id) || claim.tenant_id != item.tenant_id {
                return Err(Error::Corruption {
                    offset: 0,
                    reason: format!("claim {} evidence linkage invalid", claim.id),
                });
            }
        }
        apply_durable_record(&mut state, record)?;
    }
    Ok(VerificationReport {
        valid: true,
        transaction_count: records.len(),
        commit_seq: records.last().map_or(0, DurableRecord::commit_seq),
        claims: state.claims.len(),
        evidence: state.evidence.len(),
    })
}

pub fn now_millis() -> TimestampMillis {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
        })
}

fn resource_id(tenant: &str, kind: &str) -> String {
    format!("cv:{tenant}:{kind}:{}", Uuid::now_v7())
}

fn lock_error<T>(_: std::sync::PoisonError<T>) -> Error {
    Error::Conflict("internal state lock poisoned".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input() -> ObservationInput {
        ObservationInput {
            subject: "entity:a".into(),
            predicate: "knows".into(),
            object: TypedValue::Resource("entity:b".into()),
            valid_from: 0,
            valid_to: None,
            confidence: 0.95,
            evidence: EvidenceInput {
                artifact_uri: "urn:test".into(),
                content_hash: "sha256:test".into(),
                locator: "line:1".into(),
                trust: 0.9,
            },
            text: "甲认识乙 knowledge graph".into(),
            embedding: vec![1.0, 0.0],
            context_hash: None,
            attributes: BTreeMap::new(),
        }
    }

    #[test]
    fn commit_is_idempotent_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let first = db.ingest("tenant-a", "key-1", input()).unwrap();
        let second = db.ingest("tenant-a", "key-1", input()).unwrap();
        assert_eq!(first.commit_seq, second.commit_seq);
        assert!(second.idempotent_replay);
        drop(db);
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        assert_eq!(db.metrics().unwrap().claims, 1);
        assert_eq!(db.verify().unwrap().commit_seq, 1);
    }

    #[test]
    fn tenant_and_bitemporal_visibility_are_enforced() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        db.ingest("tenant-a", "key-1", input()).unwrap();
        assert_eq!(db.current_claims("tenant-a", 1, None, 10).unwrap().len(), 1);
        assert!(
            db.current_claims("tenant-b", 1, None, 10)
                .unwrap()
                .is_empty()
        );
        assert!(
            db.current_claims("tenant-a", -1, None, 10)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn invalid_and_low_trust_inputs_do_not_enter_verified_view() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let mut invalid = input();
        invalid.valid_to = Some(0);
        assert_eq!(
            db.ingest("t", "bad", invalid).unwrap().status,
            ObservationStatus::Rejected
        );
        let mut review = input();
        review.evidence.trust = 0.2;
        assert_eq!(
            db.ingest("t", "review", review).unwrap().status,
            ObservationStatus::ReviewRequired
        );
        assert!(db.current_claims("t", 1, None, 10).unwrap().is_empty());
    }

    #[test]
    fn review_promotion_is_version_checked_and_durable() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let mut reviewed = input();
        reviewed.confidence = 0.7;
        let staged = db.ingest("t", "stage", reviewed).unwrap();
        let promoted = db
            .promote(
                "t",
                &staged.external_observation_id,
                "promote-1",
                &PromotionRequest {
                    expected_commit_seq: staged.commit_seq,
                    reviewer: "reviewer@example".into(),
                    reason: "manual evidence review".into(),
                },
            )
            .unwrap();
        assert_eq!(promoted.status, ObservationStatus::Committed);
        assert_eq!(promoted.commit_seq, 2);
        drop(db);
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        assert_eq!(db.current_claims("t", 1, None, 10).unwrap().len(), 1);
    }

    #[test]
    fn claim_transition_preserves_time_travel_and_recovers() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let committed = db.ingest("t", "claim", input()).unwrap();
        let claim_id = committed.claim_ids[0].clone();
        let transition = db
            .transition_claim(
                "t",
                &claim_id,
                "expire-1",
                &ClaimTransitionRequest {
                    expected_system_from: 1,
                    new_status: ClaimStatus::Expired,
                    superseded_by: None,
                    actor: "retention-worker".into(),
                    reason: "validity ended".into(),
                },
            )
            .unwrap();
        assert_eq!(transition.commit_seq, 2);
        assert_eq!(db.current_claims("t", 1, Some(1), 10).unwrap().len(), 1);
        assert!(db.current_claims("t", 1, Some(2), 10).unwrap().is_empty());
        drop(db);
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        assert_eq!(db.verify().unwrap().commit_seq, 2);
        assert_eq!(db.current_claims("t", 1, Some(1), 10).unwrap().len(), 1);
        assert!(db.current_claims("t", 1, Some(2), 10).unwrap().is_empty());
    }

    #[test]
    fn context_registry_is_tenant_scoped_durable_and_blocks_remote_contexts() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let registered = db
            .register_context(
                "t",
                "context-1",
                &ContextRegistrationRequest {
                    context_id: "urn:cognivium:context:test:v1".into(),
                    document: serde_json::json!({
                        "@context": {"name": "https://schema.example/name"}
                    }),
                    actor: "schema-admin".into(),
                },
            )
            .unwrap();
        let mut contextual = input();
        contextual.context_hash = Some(registered.resource_id.clone());
        let processed = db
            .process_semantic_document(
                "t",
                &SemanticProcessRequest {
                    context_hash: registered.resource_id.clone(),
                    document: serde_json::json!({"name": "Alice"}),
                    deadline_ms: 1_000,
                },
            )
            .unwrap();
        assert_eq!(
            processed.expanded["https://schema.example/name"][0]["@value"],
            "Alice"
        );
        assert!(
            db.process_semantic_document(
                "other",
                &SemanticProcessRequest {
                    context_hash: registered.resource_id.clone(),
                    document: serde_json::json!({"name": "Alice"}),
                    deadline_ms: 1_000,
                },
            )
            .is_err()
        );
        assert_eq!(
            db.ingest("t", "with-context", contextual.clone())
                .unwrap()
                .status,
            ObservationStatus::Committed
        );
        assert_eq!(
            db.ingest("other", "cross-tenant", contextual)
                .unwrap()
                .status,
            ObservationStatus::Rejected
        );
        assert!(
            db.register_context(
                "t",
                "remote",
                &ContextRegistrationRequest {
                    context_id: "urn:bad".into(),
                    document: serde_json::json!({"@context": "https://remote.example/context"}),
                    actor: "schema-admin".into(),
                },
            )
            .is_err()
        );
        drop(db);
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        assert_eq!(db.contexts("t").unwrap().len(), 1);
        assert_eq!(db.verify().unwrap().commit_seq, 3);
    }

    #[test]
    fn shape_set_activation_is_durable_versioned_and_gates_resource_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let shape_document = serde_json::json!({
            "shapes": [{
                "shape_id": "service-shape",
                "target": "entity",
                "properties": [{
                    "path": "state",
                    "min_count": 1,
                    "max_count": 1,
                    "datatype": "string",
                    "in": ["ready"]
                }]
            }]
        });
        let registered = db
            .register_shape_set(
                "tenant-a",
                "shape-register-1",
                &ShapeSetRegistrationRequest {
                    shape_set_id: "service-contract".into(),
                    document: shape_document.clone(),
                    actor: "schema-admin".into(),
                },
            )
            .unwrap();
        assert_eq!(registered.commit_seq, 1);
        assert!(
            db.register_shape_set(
                "tenant-a",
                "shape-register-1",
                &ShapeSetRegistrationRequest {
                    shape_set_id: "changed-request".into(),
                    document: shape_document.clone(),
                    actor: "schema-admin".into(),
                },
            )
            .unwrap()
            .idempotent_replay
        );
        db.activate_shape_set(
            "tenant-a",
            "service-contract",
            "shape-activate-1",
            &ShapeSetActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
            },
        )
        .unwrap();
        let entity = |state: &str| ResourceWriteRequest {
            id: None,
            payload: ResourcePayload::Entity {
                canonical_id: format!("entity-{state}"),
                entity_type: "service".into(),
                state: state.into(),
                aliases: Vec::new(),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        };
        assert!(
            db.upsert_resource("tenant-a", "shape-invalid", &entity("not-allowed"))
                .is_err()
        );
        assert_eq!(
            db.upsert_resource("tenant-a", "shape-valid", &entity("ready"))
                .unwrap()
                .commit_seq,
            3
        );
        assert_eq!(
            db.upsert_resource("tenant-b", "shape-other-tenant", &entity("not-allowed"))
                .unwrap()
                .commit_seq,
            4
        );
        db.register_shape_set(
            "tenant-a",
            "shape-register-2",
            &ShapeSetRegistrationRequest {
                shape_set_id: "service-contract".into(),
                document: shape_document,
                actor: "schema-admin".into(),
            },
        )
        .unwrap();
        assert!(
            db.activate_shape_set(
                "tenant-a",
                "service-contract",
                "shape-stale-activate",
                &ShapeSetActivationRequest {
                    generation: 2,
                    expected_active_generation: None,
                    actor: "schema-admin".into(),
                },
            )
            .is_err()
        );
        db.activate_shape_set(
            "tenant-a",
            "service-contract",
            "shape-activate-2",
            &ShapeSetActivationRequest {
                generation: 2,
                expected_active_generation: Some(1),
                actor: "schema-admin".into(),
            },
        )
        .unwrap();
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let shapes = reopened.shape_sets("tenant-a").unwrap();
        assert_eq!(shapes.len(), 2);
        assert_eq!(
            shapes
                .iter()
                .find(|shape| shape.active)
                .map(|shape| shape.generation),
            Some(2)
        );
        assert!(
            reopened
                .upsert_resource(
                    "tenant-a",
                    "shape-invalid-after-recovery",
                    &entity("not-allowed"),
                )
                .is_err()
        );
        assert_eq!(reopened.verify().unwrap().commit_seq, 6);
    }

    #[test]
    fn ontology_and_projection_catalogs_are_durable_tenant_scoped_and_cas_guarded() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let ontology_document = serde_json::json!({"axioms": [
            {"kind": "subclass", "subject": "urn:type:Employee", "object": "urn:type:Person"},
            {"kind": "domain", "subject": "urn:worksFor", "object": "urn:type:Employee"}
        ]});
        let registered = db
            .register_ontology(
                "tenant-a",
                "ontology-register-1",
                &OntologyRegistrationRequest {
                    ontology_id: "people".into(),
                    document: ontology_document.clone(),
                    actor: "schema-admin".into(),
                    deadline_ms: 1_000,
                },
            )
            .unwrap();
        assert_eq!(registered.commit_seq, 1);
        let replay = db
            .register_ontology(
                "tenant-a",
                "ontology-register-1",
                &OntologyRegistrationRequest {
                    ontology_id: "people".into(),
                    document: ontology_document,
                    actor: "schema-admin".into(),
                    deadline_ms: 1_000,
                },
            )
            .unwrap();
        assert!(replay.idempotent_replay);
        db.activate_ontology(
            "tenant-a",
            "people",
            "ontology-activate-1",
            &OntologyActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
            },
        )
        .unwrap();
        assert!(
            db.activate_ontology(
                "tenant-a",
                "people",
                "ontology-stale-cas",
                &OntologyActivationRequest {
                    generation: 1,
                    expected_active_generation: None,
                    actor: "schema-admin".into(),
                },
            )
            .is_err()
        );
        let projection = db
            .register_projection_set(
                "tenant-a",
                "projection-register-1",
                &ProjectionSetRegistrationRequest {
                    projection_set_id: "people-view".into(),
                    document: serde_json::json!({"rules": [{
                        "rule_id": "person-v1",
                        "target_type": "urn:type:Person",
                        "target_kind": "entity",
                        "fields": [
                            {"source": "@id", "target": "id", "datatype": "iri", "cardinality": "one", "required": true},
                            {"source": "urn:name", "target": "name", "datatype": "string", "cardinality": "one", "required": true}
                        ]
                    }]}),
                    actor: "schema-admin".into(),
                },
            )
            .unwrap();
        assert_eq!(projection.commit_seq, 3);
        assert!(db.ontologies("tenant-b").unwrap().is_empty());
        assert!(db.projection_sets("tenant-b").unwrap().is_empty());
        let before_invalid = db.metrics().unwrap().commit_seq;
        assert!(
            db.register_ontology(
                "tenant-a",
                "ontology-cycle",
                &OntologyRegistrationRequest {
                    ontology_id: "invalid".into(),
                    document: serde_json::json!({"axioms": [
                        {"kind": "subclass", "subject": "urn:A", "object": "urn:B"},
                        {"kind": "subclass", "subject": "urn:B", "object": "urn:A"}
                    ]}),
                    actor: "schema-admin".into(),
                    deadline_ms: 1_000,
                },
            )
            .is_err()
        );
        assert_eq!(db.metrics().unwrap().commit_seq, before_invalid);
        db.build_projection_set(
            "tenant-a",
            "people-view",
            "projection-build-1",
            &ProjectionSetBuildRequest {
                generation: 1,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
        db.activate_projection_set(
            "tenant-a",
            "people-view",
            "projection-activate-1",
            &ProjectionSetActivationRequest {
                generation: 1,
                expected_active_generation: None,
                actor: "schema-admin".into(),
            },
        )
        .unwrap();
        let context = db
            .register_context(
                "tenant-a",
                "semantic-context",
                &ContextRegistrationRequest {
                    context_id: "people-context".into(),
                    document: serde_json::json!({"@context": {
                        "@vocab": "urn:type:",
                        "name": "urn:name"
                    }}),
                    actor: "schema-admin".into(),
                },
            )
            .unwrap();
        let semantic = db
            .upsert_semantic_document(
                "tenant-a",
                "semantic-document-1",
                &SemanticDocumentWriteRequest {
                    id: Some("employee-1".into()),
                    context_hash: context.resource_id.clone(),
                    document: serde_json::json!({
                        "@id": "urn:employee:1",
                        "@type": "Employee",
                        "name": "Ada"
                    }),
                    ontology_id: Some("people".into()),
                    projection_set_id: Some("people-view".into()),
                    expected_version: None,
                    deadline_ms: 1_000,
                },
            )
            .unwrap();
        assert_eq!(semantic.version, 1);
        assert_eq!(semantic.commit_seq, 7);
        assert_eq!(
            db.semantic_document("tenant-a", "employee-1", None)
                .unwrap()
                .projection_status,
            SemanticProjectionStatus::Succeeded
        );
        assert!(
            db.semantic_derived("tenant-a", "employee-1", None)
                .unwrap()
                .iter()
                .any(|record| record.statement.object == "urn:type:Person")
        );
        assert_eq!(
            db.projection_rows("tenant-a", "people-view", None)
                .unwrap()
                .len(),
            1
        );
        let failed_projection = db
            .upsert_semantic_document(
                "tenant-a",
                "semantic-document-2",
                &SemanticDocumentWriteRequest {
                    id: Some("employee-1".into()),
                    context_hash: context.resource_id,
                    document: serde_json::json!({
                        "@id": "urn:employee:1",
                        "@type": "Employee"
                    }),
                    ontology_id: Some("people".into()),
                    projection_set_id: Some("people-view".into()),
                    expected_version: Some(1),
                    deadline_ms: 1_000,
                },
            )
            .unwrap();
        assert_eq!(failed_projection.commit_seq, 8);
        assert_eq!(
            db.semantic_document("tenant-a", "employee-1", None)
                .unwrap()
                .projection_status,
            SemanticProjectionStatus::Failed
        );
        assert_eq!(
            db.semantic_document("tenant-a", "employee-1", Some(7))
                .unwrap()
                .version,
            1
        );
        assert!(
            db.projection_rows("tenant-a", "people-view", None)
                .unwrap()
                .is_empty()
        );
        db.register_projection_set(
            "tenant-a",
            "projection-register-2",
            &ProjectionSetRegistrationRequest {
                projection_set_id: "people-view".into(),
                document: serde_json::json!({"rules": [{
                    "rule_id": "person-required-v2",
                    "target_type": "urn:type:Person",
                    "target_kind": "entity",
                    "fields": [{"source": "urn:never", "target": "required", "datatype": "string", "cardinality": "one", "required": true}]
                }]}),
                actor: "schema-admin".into(),
            },
        )
        .unwrap();
        db.build_projection_set(
            "tenant-a",
            "people-view",
            "projection-build-2",
            &ProjectionSetBuildRequest {
                generation: 2,
                actor: "schema-admin".into(),
                deadline_ms: 1_000,
            },
        )
        .unwrap();
        assert_eq!(
            db.projection_sets("tenant-a")
                .unwrap()
                .iter()
                .find(|record| record.generation == 2)
                .map(|record| record.status),
            Some(ProjectionGenerationStatus::Failed)
        );
        assert!(
            db.activate_projection_set(
                "tenant-a",
                "people-view",
                "projection-activate-failed",
                &ProjectionSetActivationRequest {
                    generation: 2,
                    expected_active_generation: Some(1),
                    actor: "schema-admin".into(),
                },
            )
            .is_err()
        );
        assert!(
            db.semantic_document("tenant-b", "employee-1", None)
                .is_err()
        );
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(dir.path())).unwrap();
        let ontologies = reopened.ontologies("tenant-a").unwrap();
        assert_eq!(ontologies.len(), 1);
        assert!(ontologies[0].active);
        assert_eq!(reopened.projection_sets("tenant-a").unwrap().len(), 2);
        assert_eq!(
            reopened
                .semantic_document("tenant-a", "employee-1", None)
                .unwrap()
                .processed
                .expanded["@id"],
            "urn:employee:1"
        );
        assert!(
            reopened
                .projection_rows("tenant-a", "people-view", None)
                .unwrap()
                .is_empty()
        );
        let state = reopened.state.read().unwrap();
        assert_eq!(
            state
                .active_ontologies
                .get(&("tenant-a".into(), "people".into())),
            Some(&1)
        );
        assert_eq!(state.compiled_ontologies.len(), 1);
        assert_eq!(state.compiled_projection_sets.len(), 2);
    }

    #[test]
    fn checkpoint_and_backup_restore_preserve_durable_state() {
        let source = tempfile::tempdir().unwrap();
        let backup_parent = tempfile::tempdir().unwrap();
        let backup = backup_parent.path().join("backup-1");
        let db = Database::open(DatabaseConfig::new(source.path())).unwrap();
        for index in 0..3 {
            db.ingest("t", &format!("key-{index}"), input()).unwrap();
        }
        let checkpoint = db.checkpoint().unwrap();
        assert_eq!(checkpoint.commit_seq, 3);
        db.ingest("t", "key-after-checkpoint", input()).unwrap();
        let manifest = db.backup(&backup).unwrap();
        assert_eq!(manifest.commit_seq, 4);
        assert!(manifest.files.contains_key("base/MANIFEST.json"));
        drop(db);

        let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
        assert_eq!(restored.verify().unwrap().commit_seq, 4);
        assert_eq!(restored.current_claims("t", 1, None, 10).unwrap().len(), 4);
    }

    #[test]
    fn resource_lifecycle_is_versioned_tenant_scoped_and_recovers() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let create = ResourceWriteRequest {
            id: None,
            payload: ResourcePayload::Artifact {
                uri: "urn:artifact:1".into(),
                content_digest: "sha256:12345678".into(),
                mime_type: "text/plain".into(),
                license: None,
                retention_class: Some("standard".into()),
                legal_hold: false,
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        };
        let artifact = db
            .upsert_resource("tenant-a", "artifact-1", &create)
            .unwrap();
        assert_eq!(artifact.version, 1);
        assert!(db.resource("tenant-b", &artifact.id, None).is_err());
        let mut cross_tenant_overwrite = create.clone();
        cross_tenant_overwrite.id = Some(artifact.id.clone());
        assert!(
            db.upsert_resource(
                "tenant-b",
                "cross-tenant-overwrite",
                &cross_tenant_overwrite,
            )
            .is_err()
        );
        assert!(
            db.upsert_resource("tenant-a", "artifact-1", &create)
                .unwrap()
                .idempotent_replay
        );

        let chunk = ResourceWriteRequest {
            id: None,
            payload: ResourcePayload::Chunk {
                artifact_id: artifact.id.clone(),
                locator: "line:1".into(),
                text: "durable source".into(),
                content_digest: Some("sha256:abcdefgh".into()),
            },
            attributes: BTreeMap::new(),
            expected_version: None,
        };
        assert!(
            db.upsert_resource("tenant-b", "bad-cross-tenant", &chunk)
                .is_err()
        );
        let chunk_response = db.upsert_resource("tenant-a", "chunk-1", &chunk).unwrap();

        let mut update = create;
        update.id = Some(artifact.id.clone());
        update.expected_version = Some(1);
        let updated = db
            .upsert_resource("tenant-a", "artifact-2", &update)
            .unwrap();
        assert_eq!(updated.version, 2);
        db.delete_resource(
            "tenant-a",
            &artifact.id,
            "artifact-delete",
            &DeleteRequest {
                expected_version: 2,
                reason: "retention request".into(),
            },
        )
        .unwrap();
        assert!(db.resource("tenant-a", &artifact.id, None).is_err());
        assert_eq!(
            db.resource("tenant-a", &artifact.id, Some(artifact.commit_seq))
                .unwrap()
                .version,
            1
        );
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert!(reopened.resource("tenant-a", &artifact.id, None).is_err());
        assert_eq!(
            reopened
                .resource("tenant-a", &chunk_response.id, None)
                .unwrap()
                .payload
                .type_name(),
            "chunk"
        );
    }

    #[test]
    fn memory_provenance_receipt_and_cdc_cursor_are_durable() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let provenance = db
            .register_provenance(
                "tenant-a",
                "prov-1",
                &ProvenanceWriteRequest {
                    kind: "tool".into(),
                    external_id: "extractor".into(),
                    version: "1".into(),
                    digest: "sha256:12345678".into(),
                    uri: Some("urn:tool:extractor".into()),
                    producer_system: "runtime-a".into(),
                },
            )
            .unwrap();
        let memory = db
            .upsert_memory(
                "tenant-a",
                "memory-1",
                &MemoryWriteRequest {
                    id: None,
                    kind: MemoryKind::Episodic,
                    agent_id: "agent-a".into(),
                    content: serde_json::json!({"result": "ok"}),
                    text: "completed inspection".into(),
                    source_digest: None,
                    provenance_ids: vec![provenance.id.clone()],
                    expires_at: None,
                    expected_version: None,
                },
            )
            .unwrap();
        let receipt = db
            .record_execution(
                "tenant-a",
                "receipt-1",
                &ExecutionReceiptWriteRequest {
                    invocation_id: "invocation-1".into(),
                    producer_system: "runtime-a".into(),
                    started_at: 10,
                    finished_at: 20,
                    input_digest: "sha256:12345678".into(),
                    output_digest: "sha256:abcdefgh".into(),
                    external_provenance_ids: vec![provenance.id],
                    knowledge_snapshot: Some(memory.commit_seq),
                    status: "succeeded".into(),
                    signature: None,
                },
            )
            .unwrap();
        assert_eq!(db.memories("tenant-a", Some("agent-a")).unwrap().len(), 1);
        assert!(db.execution_receipt("tenant-b", &receipt.id).is_err());
        assert_eq!(
            db.outbox_for_consumer("tenant-a", "consumer-a", None, 100)
                .unwrap()
                .len(),
            3
        );
        db.ack_outbox(
            "tenant-a",
            "ack-1",
            &OutboxAckRequest {
                consumer: "consumer-a".into(),
                acknowledged_seq: 1,
            },
        )
        .unwrap();
        assert!(
            db.ack_outbox(
                "tenant-a",
                "ack-backwards",
                &OutboxAckRequest {
                    consumer: "consumer-a".into(),
                    acknowledged_seq: 0,
                },
            )
            .is_err()
        );
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert_eq!(
            reopened
                .execution_receipt("tenant-a", &receipt.id)
                .unwrap()
                .invocation_id,
            "invocation-1"
        );
        assert_eq!(
            reopened
                .outbox_for_consumer("tenant-a", "consumer-a", None, 100)
                .unwrap()
                .len(),
            2
        );
    }

    #[test]
    fn working_memory_expires_on_authoritative_read_path() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.upsert_memory(
            "tenant-a",
            "working-1",
            &MemoryWriteRequest {
                id: None,
                kind: MemoryKind::Working,
                agent_id: "agent-a".into(),
                content: serde_json::json!({"temporary": true}),
                text: String::new(),
                source_digest: None,
                provenance_ids: Vec::new(),
                expires_at: Some(now_millis() + 20),
                expected_version: None,
            },
        )
        .unwrap();
        assert_eq!(db.memories("tenant-a", None).unwrap().len(), 1);
        std::thread::sleep(std::time::Duration::from_millis(30));
        assert!(db.memories("tenant-a", None).unwrap().is_empty());
    }

    #[test]
    fn scalar_resource_queries_use_candidates_and_authoritative_filtering() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let create = |iri: &str, valid_from: i64, valid_to: Option<i64>| ResourceWriteRequest {
            id: None,
            payload: ResourcePayload::Resource {
                iri: iri.into(),
                types: vec!["Device".into()],
                scope: "shared".into(),
            },
            attributes: BTreeMap::from([
                ("valid_from".into(), serde_json::json!(valid_from)),
                (
                    "valid_to".into(),
                    valid_to.map_or(serde_json::Value::Null, serde_json::Value::from),
                ),
            ]),
            expected_version: None,
        };
        let alpha = db
            .upsert_resource(
                "tenant-a",
                "scalar-alpha",
                &create("urn:alpha", 10, Some(20)),
            )
            .unwrap();
        db.upsert_resource("tenant-a", "scalar-beta", &create("urn:beta", 15, None))
            .unwrap();
        let exact = db
            .search_resources(
                "tenant-a",
                &ResourceSearchRequest {
                    filter: ResourceFilter::Exact {
                        field: "scope".into(),
                        value: "shared".into(),
                    },
                    snapshot_seq: None,
                    limit: 10,
                },
            )
            .unwrap();
        assert_eq!(exact.len(), 2);
        let prefix = db
            .search_resources(
                "tenant-a",
                &ResourceSearchRequest {
                    filter: ResourceFilter::Prefix {
                        field: "iri".into(),
                        prefix: "urn:a".into(),
                    },
                    snapshot_seq: None,
                    limit: 10,
                },
            )
            .unwrap();
        assert_eq!(prefix.len(), 1);
        let historical = db
            .search_resources(
                "tenant-a",
                &ResourceSearchRequest {
                    filter: ResourceFilter::Exact {
                        field: "scope".into(),
                        value: "shared".into(),
                    },
                    snapshot_seq: Some(alpha.commit_seq),
                    limit: 10,
                },
            )
            .unwrap();
        assert_eq!(historical.len(), 1);
        let temporal = db
            .search_resources(
                "tenant-a",
                &ResourceSearchRequest {
                    filter: ResourceFilter::Temporal { valid_at: 20 },
                    snapshot_seq: None,
                    limit: 10,
                },
            )
            .unwrap();
        assert_eq!(temporal.len(), 1);
        db.delete_resource(
            "tenant-a",
            &alpha.id,
            "scalar-delete",
            &DeleteRequest {
                expected_version: 1,
                reason: "test".into(),
            },
        )
        .unwrap();
        let after_delete = db
            .search_resources(
                "tenant-a",
                &ResourceSearchRequest {
                    filter: ResourceFilter::Prefix {
                        field: "iri".into(),
                        prefix: "urn:a".into(),
                    },
                    snapshot_seq: None,
                    limit: 10,
                },
            )
            .unwrap();
        assert!(after_delete.is_empty());
    }

    #[test]
    fn index_generation_build_activate_rollback_and_recovery_are_durable() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert!(
            db.build_index_generation(
                "tenant-a",
                "forbidden-build",
                &IndexBuildRequest {
                    index_id: "resource-current".into(),
                    provider: "builtin.scalar".into(),
                    config: serde_json::json!({}),
                },
            )
            .is_err()
        );
        db.ingest("tenant-a", "generation-claim", input()).unwrap();
        db.upsert_resource(
            "tenant-a",
            "generation-resource",
            &ResourceWriteRequest {
                id: None,
                payload: ResourcePayload::Resource {
                    iri: "urn:generation:test".into(),
                    types: vec!["Test".into()],
                    scope: "shared".into(),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();
        let generation_two = db
            .build_index_generation(
                "system",
                "build-generation-2",
                &IndexBuildRequest {
                    index_id: "resource-current".into(),
                    provider: "builtin.scalar".into(),
                    config: serde_json::json!({"mode": "scalar"}),
                },
            )
            .unwrap();
        assert_eq!(generation_two.version, 2);
        assert!(
            db.build_index_generation(
                "system",
                "build-generation-2",
                &IndexBuildRequest {
                    index_id: "resource-current".into(),
                    provider: "builtin.scalar".into(),
                    config: serde_json::json!({}),
                },
            )
            .unwrap()
            .idempotent_replay
        );
        db.activate_index_generation(
            "system",
            "resource-current",
            "activate-generation-2",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: Some(1),
            },
        )
        .unwrap();
        let generation_three = db
            .build_index_generation(
                "system",
                "build-generation-3",
                &IndexBuildRequest {
                    index_id: "resource-current".into(),
                    provider: "builtin.scalar".into(),
                    config: serde_json::json!({"mode": "scalar-v2"}),
                },
            )
            .unwrap();
        assert_eq!(generation_three.version, 3);
        assert!(
            db.activate_index_generation(
                "system",
                "resource-current",
                "stale-activation",
                &IndexActivationRequest {
                    generation: 3,
                    expected_active_generation: Some(1),
                },
            )
            .is_err()
        );
        db.activate_index_generation(
            "system",
            "resource-current",
            "activate-generation-3",
            &IndexActivationRequest {
                generation: 3,
                expected_active_generation: Some(2),
            },
        )
        .unwrap();
        db.rollback_index_generation(
            "system",
            "resource-current",
            "rollback-generation-2",
            &IndexRollbackRequest {
                target_generation: 2,
                expected_active_generation: 3,
            },
        )
        .unwrap();
        let generations = db.index_generations("system", "resource-current").unwrap();
        assert_eq!(generations.len(), 2);
        assert_eq!(
            generations
                .iter()
                .find(|record| record.state == LifecycleState::Active)
                .unwrap()
                .descriptor
                .generation,
            Generation(2)
        );
        let result = db
            .search_resources(
                "tenant-a",
                &ResourceSearchRequest {
                    filter: ResourceFilter::Exact {
                        field: "iri".into(),
                        value: "urn:generation:test".into(),
                    },
                    snapshot_seq: None,
                    limit: 10,
                },
            )
            .unwrap();
        assert_eq!(result.len(), 1);
        db.build_index_generation(
            "system",
            "build-claim-generation-2",
            &IndexBuildRequest {
                index_id: "claim-current".into(),
                provider: "builtin.memory.hybrid".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-current",
            "activate-claim-generation-2",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: Some(1),
            },
        )
        .unwrap();
        assert_eq!(
            db.retrieve(
                "tenant-a",
                &RetrievalRequest {
                    query: "knowledge graph".into(),
                    query_vector: vec![1.0, 0.0],
                    max_hops: 1,
                    max_candidates: 10,
                    max_evidence: 10,
                    valid_time: Some(1),
                    snapshot_seq: None,
                },
            )
            .unwrap()
            .facts
            .len(),
            1
        );
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let generations = reopened
            .index_generations("system", "resource-current")
            .unwrap();
        assert_eq!(
            generations
                .iter()
                .find(|record| record.state == LifecycleState::Active)
                .unwrap()
                .descriptor
                .generation,
            Generation(2)
        );
        assert_eq!(
            reopened
                .search_resources(
                    "tenant-a",
                    &ResourceSearchRequest {
                        filter: ResourceFilter::Prefix {
                            field: "iri".into(),
                            prefix: "urn:generation".into(),
                        },
                        snapshot_seq: None,
                        limit: 10,
                    },
                )
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            reopened
                .index_generations("system", "claim-current")
                .unwrap()
                .iter()
                .find(|record| record.state == LifecycleState::Active)
                .unwrap()
                .descriptor
                .generation,
            Generation(2)
        );
    }

    #[test]
    fn persistent_bm25_and_ann_activate_catch_up_restart_and_backup_restore() {
        let directory = tempfile::tempdir().unwrap();
        let backup_parent = tempfile::tempdir().unwrap();
        let backup = backup_parent.path().join("backup");
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.ingest("tenant-a", "persistent-base", input()).unwrap();

        db.build_index_generation(
            "system",
            "build-bm25-2",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-fulltext",
            "activate-bm25-2",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
        db.build_index_generation(
            "system",
            "build-ann-2",
            &IndexBuildRequest {
                index_id: "claim-vector".into(),
                provider: "builtin.ann".into(),
                config: serde_json::json!({"dimension": 2}),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-vector",
            "activate-ann-2",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();

        let mut delta = input();
        delta.subject = "entity:delta".into();
        delta.object = TypedValue::Resource("entity:target".into());
        delta.text = "增量索引 delta retrieval".into();
        delta.embedding = vec![0.0, 1.0];
        let delta_claim = db
            .ingest("tenant-a", "persistent-delta", delta)
            .unwrap()
            .claim_ids[0]
            .clone();
        let request = RetrievalRequest {
            query: "delta retrieval".into(),
            query_vector: vec![0.0, 1.0],
            max_hops: 1,
            max_candidates: 10,
            max_evidence: 10,
            valid_time: Some(1),
            snapshot_seq: None,
        };
        let result = db.retrieve("tenant-a", &request).unwrap();
        assert!(result.facts.iter().any(|fact| fact.claim.id == delta_claim));
        assert_eq!(result.trace.text_index_generation, 2);
        assert_eq!(result.trace.vector_index_generation, 2);
        assert!(
            db.index_generations("system", "claim-fulltext")
                .unwrap()
                .iter()
                .any(|record| record.state == LifecycleState::Active && record.artifact.is_some())
        );
        assert!(
            db.index_generations("system", "claim-vector")
                .unwrap()
                .iter()
                .any(|record| record.state == LifecycleState::Active && record.artifact.is_some())
        );

        let backup_manifest = db.backup(&backup).unwrap();
        assert!(
            backup_manifest
                .files
                .keys()
                .any(|path| path.starts_with("index-artifacts/generations/"))
        );
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let metrics = reopened.metrics().unwrap();
        assert_eq!(metrics.index_artifact_opens_total, 2);
        assert_eq!(metrics.index_artifact_fallbacks_total, 0);
        assert_eq!(metrics.claim_index_generation, 2);
        assert_eq!(metrics.claim_vector_index_generation, 2);
        assert!(
            reopened
                .retrieve("tenant-a", &request)
                .unwrap()
                .facts
                .iter()
                .any(|fact| fact.claim.id == delta_claim)
        );
        drop(reopened);

        let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
        let metrics = restored.metrics().unwrap();
        assert_eq!(metrics.index_artifact_opens_total, 2);
        assert_eq!(metrics.claim_index_generation, 2);
        assert_eq!(metrics.claim_vector_index_generation, 2);
        assert!(
            restored
                .retrieve("tenant-a", &request)
                .unwrap()
                .facts
                .iter()
                .any(|fact| fact.claim.id == delta_claim)
        );
    }

    #[test]
    fn corrupt_active_artifact_is_quarantined_and_exact_fallback_remains_correct() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.ingest("tenant-a", "corrupt-artifact-claim", input())
            .unwrap();
        db.build_index_generation(
            "system",
            "corrupt-build-bm25-2",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-fulltext",
            "corrupt-activate-bm25-2",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
        drop(db);

        let artifact_root = directory.path().join("index-artifacts");
        let document_file = regular_files_below(&artifact_root.join("generations"))
            .unwrap()
            .into_iter()
            .find(|path| {
                path.file_name()
                    .is_some_and(|name| name == "bm25.documents.bin")
            })
            .unwrap();
        fs::write(document_file, b"tampered").unwrap();

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let metrics = reopened.metrics().unwrap();
        assert_eq!(metrics.index_artifact_fallbacks_total, 1);
        assert_eq!(metrics.index_artifact_quarantines_total, 1);
        assert_eq!(metrics.claim_index_generation, 1);
        let result = reopened
            .retrieve(
                "tenant-a",
                &RetrievalRequest {
                    query: "knowledge graph".into(),
                    query_vector: Vec::new(),
                    max_hops: 1,
                    max_candidates: 10,
                    max_evidence: 10,
                    valid_time: Some(1),
                    snapshot_seq: None,
                },
            )
            .unwrap();
        assert_eq!(result.facts.len(), 1);
        assert!(
            regular_files_below(&artifact_root.join("quarantine"))
                .unwrap()
                .iter()
                .any(|path| path.file_name().is_some_and(|name| name == "MANIFEST.json"))
        );
    }

    #[test]
    fn persistent_index_reader_pins_survive_switch_and_rollback() {
        use std::sync::Barrier;

        let directory = tempfile::tempdir().unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
        db.ingest("tenant-a", "concurrent-index-claim", input())
            .unwrap();
        db.build_index_generation(
            "system",
            "concurrent-build-bm25-2",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )
        .unwrap();

        let barrier = Arc::new(Barrier::new(9));
        let seen_generations = Arc::new(Mutex::new(Vec::new()));
        let mut readers = Vec::new();
        for _ in 0..8 {
            let db = db.clone();
            let barrier = barrier.clone();
            let seen_generations = seen_generations.clone();
            readers.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..50 {
                    let result = db
                        .retrieve(
                            "tenant-a",
                            &RetrievalRequest {
                                query: "knowledge graph".into(),
                                query_vector: Vec::new(),
                                max_hops: 1,
                                max_candidates: 10,
                                max_evidence: 10,
                                valid_time: Some(1),
                                snapshot_seq: None,
                            },
                        )
                        .unwrap();
                    assert_eq!(result.facts.len(), 1);
                    seen_generations
                        .lock()
                        .unwrap()
                        .push(result.trace.text_index_generation);
                }
            }));
        }
        barrier.wait();
        db.activate_index_generation(
            "system",
            "claim-fulltext",
            "concurrent-activate-bm25-2",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
        for reader in readers {
            reader.join().unwrap();
        }
        assert!(
            seen_generations
                .lock()
                .unwrap()
                .iter()
                .all(|generation| matches!(generation, 1 | 2))
        );
        assert_eq!(db.metrics().unwrap().claim_index_generation, 2);

        db.build_index_generation(
            "system",
            "concurrent-build-bm25-3",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({"k1": 1.5}),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-fulltext",
            "concurrent-activate-bm25-3",
            &IndexActivationRequest {
                generation: 3,
                expected_active_generation: Some(2),
            },
        )
        .unwrap();
        db.rollback_index_generation(
            "system",
            "claim-fulltext",
            "concurrent-rollback-bm25-2",
            &IndexRollbackRequest {
                target_generation: 2,
                expected_active_generation: 3,
            },
        )
        .unwrap();
        assert_eq!(db.metrics().unwrap().claim_index_generation, 2);
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert_eq!(reopened.metrics().unwrap().claim_index_generation, 2);
        assert_eq!(
            reopened
                .index_generations("system", "claim-fulltext")
                .unwrap()
                .iter()
                .find(|record| record.state == LifecycleState::Active)
                .unwrap()
                .descriptor
                .generation,
            Generation(2)
        );
    }

    #[test]
    fn artifact_reclamation_respects_reader_lease_and_is_durable() {
        let directory = tempfile::tempdir().unwrap();
        let backup_parent = tempfile::tempdir().unwrap();
        let backup = backup_parent.path().join("backup");
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.ingest("tenant-a", "reclaim-index-claim", input())
            .unwrap();
        for generation in 2..=3 {
            db.build_index_generation(
                "system",
                &format!("reclaim-build-bm25-{generation}"),
                &IndexBuildRequest {
                    index_id: "claim-fulltext".into(),
                    provider: "builtin.bm25".into(),
                    config: serde_json::json!({"k1": 1.0 + generation as f32 / 10.0}),
                },
            )
            .unwrap();
            db.activate_index_generation(
                "system",
                "claim-fulltext",
                &format!("reclaim-activate-bm25-{generation}"),
                &IndexActivationRequest {
                    generation,
                    expected_active_generation: (generation > 2).then_some(generation - 1),
                },
            )
            .unwrap();
        }
        let id = IndexId::parse("claim-fulltext").unwrap();
        let lease = db
            .retained_indexes
            .lock()
            .unwrap()
            .get(&(id.clone(), Generation(2)))
            .unwrap()
            .clone();
        let policy = IndexReclaimRequest {
            retain_retired_generations: 0,
            minimum_retired_commits: 0,
            max_reclaims: 16,
            quarantine_grace_seconds: 3_600,
        };
        let leased = db
            .reclaim_index_generations(
                "system",
                "claim-fulltext",
                "reclaim-leased-generation",
                &policy,
            )
            .unwrap();
        assert!(leased.reclaimed_generations.is_empty());
        assert_eq!(leased.leased_generations, vec![2]);
        assert_eq!(
            db.index_generations("system", "claim-fulltext")
                .unwrap()
                .into_iter()
                .find(|record| record.descriptor.generation == Generation(2))
                .unwrap()
                .state,
            LifecycleState::Retired
        );

        drop(lease);
        let reclaimed = db
            .reclaim_index_generations(
                "system",
                "claim-fulltext",
                "reclaim-released-generation",
                &policy,
            )
            .unwrap();
        assert_eq!(reclaimed.reclaimed_generations, vec![2]);
        assert!(reclaimed.leased_generations.is_empty());
        assert_eq!(reclaimed.physical_pending, 0);
        assert!(reclaimed.quarantined_bytes > 0);
        assert!(
            db.reclaim_index_generations(
                "system",
                "claim-fulltext",
                "reclaim-released-generation",
                &policy,
            )
            .unwrap()
            .transaction
            .idempotent_replay
        );
        assert!(
            db.rollback_index_generation(
                "system",
                "claim-fulltext",
                "rollback-reclaimed-generation",
                &IndexRollbackRequest {
                    target_generation: 2,
                    expected_active_generation: 3,
                },
            )
            .is_err()
        );
        let metrics = db.metrics().unwrap();
        assert_eq!(metrics.index_generations_reclaimed_total, 1);
        assert_eq!(metrics.index_reclaim_lease_skips_total, 1);
        assert_eq!(metrics.index_artifact_physical_pending_total, 0);
        assert!(
            regular_files_below(&directory.path().join("index-artifacts/quarantine"))
                .unwrap()
                .iter()
                .any(|path| path.file_name().is_some_and(|name| name == "MANIFEST.json"))
        );
        db.backup(&backup).unwrap();
        let artifact_root = directory.path().join("index-artifacts");
        let quarantined_generation = fs::read_dir(artifact_root.join("quarantine"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let recovered_orphan = artifact_root.join("generations").join(format!(
            "i-{}-g-{:020}",
            Digest::blake3(b"claim-fulltext").value,
            2
        ));
        fs::rename(quarantined_generation, &recovered_orphan).unwrap();
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert!(!recovered_orphan.exists());
        assert_eq!(
            reopened.metrics().unwrap().index_artifact_quarantines_total,
            1
        );
        let records = reopened
            .index_generations("system", "claim-fulltext")
            .unwrap();
        assert_eq!(
            records
                .iter()
                .find(|record| record.descriptor.generation == Generation(2))
                .unwrap()
                .state,
            LifecycleState::Reclaimed
        );
        assert_eq!(reopened.metrics().unwrap().claim_index_generation, 3);
        drop(reopened);

        let restored = Database::open(DatabaseConfig::new(&backup)).unwrap();
        assert_eq!(restored.metrics().unwrap().claim_index_generation, 3);
        assert_eq!(
            restored
                .index_generations("system", "claim-fulltext")
                .unwrap()
                .iter()
                .find(|record| record.descriptor.generation == Generation(2))
                .unwrap()
                .state,
            LifecycleState::Reclaimed
        );
    }

    #[test]
    fn delta_limit_degrades_to_exact_and_maintenance_rebuilds() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.ingest("tenant-a", "self-heal-base", input()).unwrap();
        db.build_index_generation(
            "system",
            "self-heal-build-bm25-2",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({"max_overlay_documents": 1}),
            },
        )
        .unwrap();
        db.activate_index_generation(
            "system",
            "claim-fulltext",
            "self-heal-activate-bm25-2",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )
        .unwrap();
        for number in 1..=2 {
            let mut delta = input();
            delta.subject = format!("entity:self-heal-{number}");
            delta.object = TypedValue::Resource(format!("entity:target-{number}"));
            delta.text = format!("self healing delta {number}");
            db.ingest("tenant-a", &format!("self-heal-delta-{number}"), delta)
                .unwrap();
        }
        assert!(db.is_ready());
        let degraded = db
            .retrieve(
                "tenant-a",
                &RetrievalRequest {
                    query: "self healing delta 2".into(),
                    query_vector: Vec::new(),
                    max_hops: 1,
                    max_candidates: 10,
                    max_evidence: 10,
                    valid_time: Some(1),
                    snapshot_seq: None,
                },
            )
            .unwrap();
        assert!(
            degraded
                .facts
                .iter()
                .any(|fact| fact.claim.subject == "entity:self-heal-2")
        );
        assert_eq!(degraded.trace.text_index_generation, 1);
        assert_eq!(
            degraded.trace.index_degradation_reason.as_deref(),
            Some("INDEX_DELTA_LIMIT")
        );
        let health = db.index_health("system").unwrap();
        let text_health = health
            .iter()
            .find(|record| record.index_id == "claim-fulltext")
            .unwrap();
        assert_eq!(text_health.status, IndexHealthStatus::RebuildPending);
        assert_eq!(text_health.runtime_generation, 1);
        assert_eq!(text_health.catalog_generation, Some(2));
        let vector_health = health
            .iter()
            .find(|record| record.index_id == "claim-vector")
            .unwrap();
        assert_eq!(vector_health.status, IndexHealthStatus::Healthy);
        assert_eq!(
            vector_health.runtime_watermark,
            db.metrics().unwrap().commit_seq
        );

        let maintenance = db.run_index_maintenance("system").unwrap();
        assert!(maintenance.attempted);
        assert!(maintenance.success);
        assert_eq!(maintenance.previous_generation, Some(2));
        assert_eq!(maintenance.current_generation, Some(3));
        let healed = db
            .retrieve(
                "tenant-a",
                &RetrievalRequest {
                    query: "self healing delta 2".into(),
                    query_vector: Vec::new(),
                    max_hops: 1,
                    max_candidates: 10,
                    max_evidence: 10,
                    valid_time: Some(1),
                    snapshot_seq: None,
                },
            )
            .unwrap();
        assert_eq!(healed.trace.text_index_generation, 3);
        assert_eq!(healed.trace.index_degradation_reason, None);
        let metrics = db.metrics().unwrap();
        assert_eq!(metrics.index_sync_failures_total, 1);
        assert_eq!(metrics.index_exact_fallbacks_total, 1);
        assert_eq!(metrics.index_rebuild_attempts_total, 1);
        assert_eq!(metrics.index_rebuild_successes_total, 1);
        assert_eq!(metrics.index_rebuild_pending, 0);
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert_eq!(reopened.metrics().unwrap().claim_index_generation, 3);
        assert!(
            reopened
                .index_health("system")
                .unwrap()
                .iter()
                .all(|record| {
                    record.index_id != "claim-fulltext"
                        || record.status == IndexHealthStatus::Healthy
                })
        );
    }

    #[test]
    fn query_pipeline_enforces_tenant_time_policy_parameters_and_explain() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        db.ingest("tenant-a", "query-a", input()).unwrap();
        db.ingest("tenant-b", "query-b", input()).unwrap();
        let created = db
            .upsert_resource(
                "tenant-a",
                "query-resource-1",
                &ResourceWriteRequest {
                    id: Some("resource-query".into()),
                    payload: ResourcePayload::Entity {
                        canonical_id: "entity-query".into(),
                        entity_type: "service".into(),
                        state: "ready".into(),
                        aliases: Vec::new(),
                    },
                    attributes: BTreeMap::from([("environment".into(), serde_json::json!("dev"))]),
                    expected_version: None,
                },
            )
            .unwrap();
        db.upsert_resource(
            "tenant-a",
            "query-resource-2",
            &ResourceWriteRequest {
                id: Some("resource-query".into()),
                payload: ResourcePayload::Entity {
                    canonical_id: "entity-query".into(),
                    entity_type: "service".into(),
                    state: "ready".into(),
                    aliases: Vec::new(),
                },
                attributes: BTreeMap::from([("environment".into(), serde_json::json!("prod"))]),
                expected_version: Some(1),
            },
        )
        .unwrap();

        let claims = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim) FOR VALID TIME AS OF $valid AS OF SYSTEM TIME $snapshot WHERE c.status = $status RETURN c.id, c.subject LIMIT 10".into(),
                    parameters: BTreeMap::from([
                        ("valid".into(), serde_json::json!(1)),
                        ("snapshot".into(), serde_json::json!(2)),
                        ("status".into(), serde_json::json!("verified")),
                    ]),
                    valid_time: None,
                    max_rows: 100,
                    max_scan_rows: 1_000,
                    max_join_build_rows: 100,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(claims.rows.len(), 1);
        assert_eq!(claims.plan.actual_rows, Some(1));
        assert_eq!(claims.plan.operators[0], LogicalOperator::TenantFilter);

        let historical = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: format!(
                        "MATCH (r:Resource) AS OF SYSTEM TIME {} WHERE r.attr.environment = 'dev' RETURN r",
                        created.commit_seq
                    ),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 1_000,
                    max_join_build_rows: 100,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(historical.rows.len(), 1);
        assert_eq!(historical.rows[0]["attributes"]["environment"], "dev");

        let explain = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "EXPLAIN MATCH (r:Resource) RETURN r LIMIT 5".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 1_000,
                    max_join_build_rows: 100,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert!(explain.rows.is_empty());
        assert_eq!(explain.plan.actual_rows, None);

        let evidence_join = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "EXPLAIN ANALYZE MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME 1 WHERE e.locator = 'line:1' RETURN c.id, e.id, e.artifact_uri LIMIT 10".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 10,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(evidence_join.rows.len(), 1);
        assert_eq!(evidence_join.rows[0]["e.artifact_uri"], "urn:test");
        assert!(
            evidence_join
                .plan
                .operators
                .contains(&LogicalOperator::EvidenceJoin)
        );
        assert_eq!(evidence_join.plan.join_probe_rows, Some(1));
        let evidence_count = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim)-[:EVIDENCED_BY]->(e:Evidence) AS OF SYSTEM TIME 1 RETURN COUNT(*) LIMIT 1".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 10,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(evidence_count.rows, vec![serde_json::json!({ "count": 1 })]);

        let subject_resource = db
            .upsert_resource(
                "tenant-a",
                "query-subject-resource",
                &ResourceWriteRequest {
                    id: Some("resource-subject".into()),
                    payload: ResourcePayload::Entity {
                        canonical_id: "entity:a".into(),
                        entity_type: "person".into(),
                        state: "ready".into(),
                        aliases: Vec::new(),
                    },
                    attributes: BTreeMap::new(),
                    expected_version: None,
                },
            )
            .unwrap();
        db.upsert_resource(
            "tenant-a",
            "query-object-resource",
            &ResourceWriteRequest {
                id: Some("resource-object".into()),
                payload: ResourcePayload::Entity {
                    canonical_id: "entity:b".into(),
                    entity_type: "person".into(),
                    state: "ready".into(),
                    aliases: Vec::new(),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();
        db.upsert_resource(
            "tenant-b",
            "query-cross-tenant-resource",
            &ResourceWriteRequest {
                id: Some("resource-cross-tenant".into()),
                payload: ResourcePayload::Entity {
                    canonical_id: "entity:a".into(),
                    entity_type: "person".into(),
                    state: "ready".into(),
                    aliases: Vec::new(),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();

        let relationship = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "EXPLAIN ANALYZE MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.status = 'verified' AND r.kind = 'entity' RETURN c.id, r.id LIMIT 10".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 10,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(relationship.rows.len(), 1);
        assert_eq!(relationship.rows[0]["r.id"], "resource-subject");
        assert!(relationship.plan.scanned_rows.is_some_and(|rows| rows > 0));
        assert_eq!(relationship.plan.join_probe_rows, Some(1));

        let object_count = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim)-[:OBJECT]->(r:Resource) RETURN COUNT(*) LIMIT 1"
                        .into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 10,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(object_count.rows, vec![serde_json::json!({ "count": 1 })]);

        let historical_relationship = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: format!(
                        "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) AS OF SYSTEM TIME {} RETURN c.id, r.id LIMIT 10",
                        subject_resource.commit_seq - 1
                    ),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 10,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert!(historical_relationship.rows.is_empty());
        assert!(
            db.query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 10"
                        .into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 1,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .is_err()
        );
        assert!(
            db.query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim)-[:ABOUT]->(r:Resource) RETURN c".into(),
                    parameters: BTreeMap::new(),
                    valid_time: None,
                    max_rows: 10,
                    max_scan_rows: 1_000,
                    max_join_build_rows: 100,
                    max_path_frontier: 1_000,
                    max_expanded_edges: 10_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .is_err()
        );

        for (key, subject, object) in [
            ("path-1", "path:a", "path:b"),
            ("path-2", "path:b", "path:c"),
            ("path-3", "path:c", "path:d"),
        ] {
            let mut path_input = input();
            path_input.subject = subject.into();
            path_input.object = TypedValue::Resource(object.into());
            db.ingest("tenant-a", key, path_input).unwrap();
        }
        let path = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "EXPLAIN ANALYZE MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = 'path:a' RETURN c.id, n.subject LIMIT 10".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 100,
                    max_path_frontier: 100,
                    max_expanded_edges: 1_000,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(path.rows.len(), 2);
        assert_eq!(path.rows[0]["n.subject"], "path:b");
        assert_eq!(path.rows[1]["n.subject"], "path:c");
        assert!(path.plan.operators.contains(&LogicalOperator::PathExpand));
        assert!(path.plan.expanded_edges.is_some_and(|edges| edges > 0));
        let sorted_path = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = 'path:a' RETURN c.id, n.subject ORDER BY n.subject DESC SKIP 1 LIMIT 1".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 100,
                    max_path_frontier: 100,
                    max_expanded_edges: 1_000,
                    max_sort_rows: 10,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .unwrap();
        assert_eq!(sorted_path.rows.len(), 1);
        assert_eq!(sorted_path.rows[0]["n.subject"], "path:b");
        assert_eq!(sorted_path.plan.sort_rows, Some(2));
        assert!(sorted_path.plan.operators.contains(&LogicalOperator::Sort));
        assert!(sorted_path.plan.operators.contains(&LogicalOperator::Skip));

        db.upsert_resource(
            "tenant-a",
            "query-path-resource",
            &ResourceWriteRequest {
                id: Some("resource-path-a".into()),
                payload: ResourcePayload::Entity {
                    canonical_id: "path:a".into(),
                    entity_type: "path-node".into(),
                    state: "ready".into(),
                    aliases: Vec::new(),
                },
                attributes: BTreeMap::new(),
                expected_version: None,
            },
        )
        .unwrap();
        let planner_request = |cypher: &str| QueryRequest {
            cypher: cypher.into(),
            parameters: BTreeMap::new(),
            valid_time: Some(1),
            max_rows: 10,
            max_scan_rows: 100,
            max_join_build_rows: 100,
            max_path_frontier: 100,
            max_expanded_edges: 1_000,
            max_sort_rows: 10,
            deadline_ms: 1_000,
            consistency: "strict".into(),
        };
        let claim_first = db
            .query(
                "tenant-a",
                &planner_request("MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE c.subject = 'path:a' RETURN c.id, r.id LIMIT 10"),
            )
            .unwrap();
        assert_eq!(claim_first.rows.len(), 1);
        assert!(
            claim_first
                .plan
                .physical_operators
                .contains(&PhysicalOperator::ClaimThenIdentityLookup)
        );
        let resource_first = db
            .query(
                "tenant-a",
                &planner_request("MATCH (c:Claim)-[:SUBJECT]->(r:Resource) WHERE r.id = 'resource-path-a' RETURN c.id, r.id LIMIT 10"),
            )
            .unwrap();
        assert_eq!(resource_first.rows, claim_first.rows);
        assert!(
            resource_first
                .plan
                .physical_operators
                .contains(&PhysicalOperator::ResourceThenClaimAdjacency)
        );
        assert_eq!(resource_first.plan.planner_profile, "cognivium-cost-v1");
        assert_eq!(
            resource_first.plan.statistics_snapshot,
            resource_first.snapshot_seq
        );
        let state = db.state.read().unwrap();
        let (bound, _) = cognivium_query::compile(
            "MATCH (c:Claim)-[:SUBJECT]->(r:Resource) RETURN c.id, r.id LIMIT 10",
            &BTreeMap::new(),
            state.commit_seq,
            1,
            10,
        )
        .unwrap();
        let physical = |operator| PhysicalPlan {
            planner_profile: "test-oracle".into(),
            operators: vec![operator],
            estimated_rows: 0,
            estimated_cost: 0,
            statistics_snapshot: state.commit_seq,
            statistics_stale: false,
            statistics_source: StatisticsSource::IncrementalCatalog,
            access_path: None,
            digest: Digest::blake3(format!("{operator:?}").as_bytes()),
        };
        let limits = QueryExecutionLimits {
            max_scan_rows: 1_000,
            max_join_build_rows: 1_000,
            max_path_frontier: 1_000,
            max_expanded_edges: 10_000,
            max_sort_rows: 1_000,
        };
        let claim_oracle = execute_relationship_query(
            &state,
            "tenant-a",
            &bound,
            Instant::now(),
            Duration::from_secs(1),
            limits,
            &physical(PhysicalOperator::ClaimThenIdentityLookup),
        )
        .unwrap();
        let resource_oracle = execute_relationship_query(
            &state,
            "tenant-a",
            &bound,
            Instant::now(),
            Duration::from_secs(1),
            limits,
            &physical(PhysicalOperator::ResourceThenClaimAdjacency),
        )
        .unwrap();
        assert_eq!(claim_oracle.rows, resource_oracle.rows);
        drop(state);
        assert!(
            db.query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) WHERE c.subject = 'path:a' RETURN n.subject ORDER BY n.subject LIMIT 1".into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 100,
                    max_path_frontier: 100,
                    max_expanded_edges: 1_000,
                    max_sort_rows: 1,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .is_err()
        );
        assert!(
            db.query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (c:Claim)-[:RELATED*1..2]->(n:Claim) RETURN COUNT(*) LIMIT 1"
                        .into(),
                    parameters: BTreeMap::new(),
                    valid_time: Some(1),
                    max_rows: 10,
                    max_scan_rows: 100,
                    max_join_build_rows: 100,
                    max_path_frontier: 100,
                    max_expanded_edges: 1,
                    max_sort_rows: 1_000,
                    deadline_ms: 1_000,
                    consistency: "strict".into(),
                },
            )
            .is_err()
        );
    }

    #[test]
    fn exact_resource_access_path_matches_authority_and_degrades_safely() {
        let directory = tempfile::tempdir().unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        for number in 0..64 {
            db.upsert_resource(
                "tenant-a",
                &format!("access-resource-{number}"),
                &ResourceWriteRequest {
                    id: Some(format!("resource-access-{number:02}")),
                    payload: ResourcePayload::Resource {
                        iri: format!("urn:access:{number}"),
                        types: vec!["benchmark".into()],
                        scope: "test".into(),
                    },
                    attributes: BTreeMap::from([
                        (
                            "group".into(),
                            serde_json::json!(if number == 7 { "rare" } else { "common" }),
                        ),
                        ("rank".into(), serde_json::json!(number)),
                        ("enabled".into(), serde_json::json!(number == 7)),
                    ]),
                    expected_version: None,
                },
            )
            .unwrap();
        }
        db.upsert_resource(
            "tenant-b",
            "access-cross-tenant",
            &ResourceWriteRequest {
                id: Some("resource-access-cross-tenant".into()),
                payload: ResourcePayload::Resource {
                    iri: "urn:access:cross-tenant".into(),
                    types: vec!["benchmark".into()],
                    scope: "test".into(),
                },
                attributes: BTreeMap::from([
                    ("group".into(), serde_json::json!("rare")),
                    ("rank".into(), serde_json::json!(7)),
                    ("enabled".into(), serde_json::json!(true)),
                ]),
                expected_version: None,
            },
        )
        .unwrap();
        let request = QueryRequest {
            cypher: "EXPLAIN ANALYZE MATCH (r:Resource) WHERE r.attr.group = $group AND r.attr.rank = $rank AND r.attr.enabled = $enabled RETURN r.id, r.attr.rank ORDER BY r.id DESC LIMIT 10".into(),
            parameters: BTreeMap::from([
                ("group".into(), serde_json::json!("rare")),
                ("rank".into(), serde_json::json!(7)),
                ("enabled".into(), serde_json::json!(true)),
            ]),
            valid_time: Some(1),
            max_rows: 10,
            max_scan_rows: 1_000,
            max_join_build_rows: 100,
            max_path_frontier: 100,
            max_expanded_edges: 1_000,
            max_sort_rows: 100,
            deadline_ms: 1_000,
            consistency: "strict".into(),
        };
        let indexed = db.query("tenant-a", &request).unwrap();
        assert_eq!(
            indexed.rows,
            vec![serde_json::json!({"id": "resource-access-07", "attr.rank": 7})]
        );
        assert_eq!(
            indexed.plan.physical_operators[0],
            PhysicalOperator::ExactIndexLookup
        );
        assert_eq!(
            indexed.plan.actual_access_operator,
            Some(PhysicalOperator::ExactIndexLookup)
        );
        assert_eq!(indexed.plan.candidate_rows, Some(1));
        assert_eq!(indexed.plan.scanned_rows, Some(1));
        assert_eq!(
            indexed.plan.statistics_source,
            StatisticsSource::IncrementalCatalog
        );
        assert!(!indexed.plan.degraded);

        let count = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher:
                        "MATCH (r:Resource) WHERE r.attr.group = 'rare' RETURN COUNT(*) LIMIT 1"
                            .into(),
                    ..request.clone()
                },
            )
            .unwrap();
        assert_eq!(count.rows, vec![serde_json::json!({"count": 1})]);
        assert_eq!(count.plan.candidate_rows, Some(1));

        let ranged = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (r:Resource) WHERE r.attr.rank >= $lower AND r.attr.rank < $upper RETURN r.id ORDER BY r.id LIMIT 10".into(),
                    parameters: BTreeMap::from([
                        ("lower".into(), serde_json::json!(7)),
                        ("upper".into(), serde_json::json!(10)),
                    ]),
                    ..request.clone()
                },
            )
            .unwrap();
        assert_eq!(
            ranged.rows,
            vec![
                serde_json::json!({"id": "resource-access-07"}),
                serde_json::json!({"id": "resource-access-08"}),
                serde_json::json!({"id": "resource-access-09"}),
            ]
        );
        assert_eq!(
            ranged.plan.actual_access_operator,
            Some(PhysicalOperator::AuthorityResourceScan)
        );

        let prefixed = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: "MATCH (r:Resource) WHERE r.attr.group STARTS WITH $prefix RETURN r.id ORDER BY r.id LIMIT 3".into(),
                    parameters: BTreeMap::from([(
                        "prefix".into(),
                        serde_json::json!("com"),
                    )]),
                    ..request.clone()
                },
            )
            .unwrap();
        assert_eq!(prefixed.rows.len(), 3);
        assert!(
            prefixed
                .rows
                .iter()
                .all(|row| row["id"] != "resource-access-07")
        );

        let head = db.metrics().unwrap().commit_seq;
        let historical = db
            .query(
                "tenant-a",
                &QueryRequest {
                    cypher: format!(
                        "MATCH (r:Resource) AS OF SYSTEM TIME {} WHERE r.attr.group = 'rare' RETURN r.id LIMIT 10",
                        head - 1
                    ),
                    ..request.clone()
                },
            )
            .unwrap();
        assert_eq!(
            historical.plan.physical_operators[0],
            PhysicalOperator::AuthorityResourceScan
        );
        assert_eq!(
            historical.plan.actual_access_operator,
            Some(PhysicalOperator::AuthorityResourceScan)
        );
        assert_eq!(
            historical.plan.statistics_source,
            StatisticsSource::AuthorityScan
        );

        {
            let state = db.state.read().unwrap();
            let index = db.resource_index.read().unwrap();
            let (bound, logical) = cognivium_query::compile(
                &request.cypher,
                &request.parameters,
                state.commit_seq,
                1,
                request.max_rows,
            )
            .unwrap();
            let statistics = query_statistics(
                &state,
                "tenant-a",
                &bound,
                index.watermark().delta_seq.0,
                Some(index.watermark().delta_seq.0),
            );
            let scan_statistics = scan_query_statistics(
                &state,
                "tenant-a",
                &bound,
                index.watermark().delta_seq.0,
                Some(index.watermark().delta_seq.0),
            );
            assert_eq!(statistics.claim_rows, scan_statistics.claim_rows);
            assert_eq!(statistics.resource_rows, scan_statistics.resource_rows);
            assert_eq!(
                statistics.left_filtered_rows,
                scan_statistics.left_filtered_rows
            );
            assert_eq!(
                statistics.access_paths[0].estimated_rows,
                scan_statistics.access_paths[0].estimated_rows
            );
            let plan = BuiltinCostPlanner
                .plan(&bound, &logical, &statistics)
                .unwrap();
            let limits = QueryExecutionLimits {
                max_scan_rows: 1_000,
                max_join_build_rows: 100,
                max_path_frontier: 100,
                max_expanded_edges: 1_000,
                max_sort_rows: 100,
            };
            let exact = execute_bound_query(
                &state,
                "tenant-a",
                &bound,
                &plan,
                QueryExecutionContext {
                    started: Instant::now(),
                    deadline: Duration::from_secs(1),
                    limits,
                    resource_index: index.as_ref(),
                },
            )
            .unwrap();
            let mut scan_plan = plan.clone();
            scan_plan.access_path = None;
            scan_plan.operators[0] = PhysicalOperator::AuthorityResourceScan;
            let scan = execute_bound_query(
                &state,
                "tenant-a",
                &bound,
                &scan_plan,
                QueryExecutionContext {
                    started: Instant::now(),
                    deadline: Duration::from_secs(1),
                    limits,
                    resource_index: index.as_ref(),
                },
            )
            .unwrap();
            assert_eq!(exact.rows, scan.rows);

            let stale_index =
                cognivium_index_scalar::ScalarIndex::empty(index.descriptor().clone());
            let fallback = execute_bound_query(
                &state,
                "tenant-a",
                &bound,
                &plan,
                QueryExecutionContext {
                    started: Instant::now(),
                    deadline: Duration::from_secs(1),
                    limits,
                    resource_index: &stale_index,
                },
            )
            .unwrap();
            assert_eq!(fallback.rows, scan.rows);
            assert!(fallback.degraded);
            assert_eq!(
                fallback.degradation_reason.as_deref(),
                Some("INDEX_ACCESS_UNAVAILABLE")
            );
            assert_eq!(
                fallback.actual_access_operator,
                Some(PhysicalOperator::AuthorityResourceScan)
            );
        }
        let statistics_digest = db.state.read().unwrap().statistics.digest().unwrap();
        drop(db);

        let reopened = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        assert_eq!(
            reopened.state.read().unwrap().statistics.digest().unwrap(),
            statistics_digest
        );
        let restarted = reopened.query("tenant-a", &request).unwrap();
        assert_eq!(restarted.rows, indexed.rows);
        assert_eq!(
            restarted.plan.actual_access_operator,
            Some(PhysicalOperator::ExactIndexLookup)
        );
    }
}
