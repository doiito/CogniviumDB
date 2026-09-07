use std::collections::{BTreeMap, HashMap};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::Serialize;
use uuid::Uuid;

use cognivium_common::Digest;
use cognivium_index_api::{
    DeltaOperation, FormatVersion, IndexDelta, IndexDescriptor, IndexProvider, IndexRegistry,
    MutableIndex,
};
use cognivium_index_memory::MemoryIndexProvider;
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_local::LocalStorage;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};

use crate::error::{Error, Result};
use crate::model::*;
use crate::retrieval;
use crate::wal::{self, Wal};

const FORMAT_CONTENT: &str = "cogniviumdb\nformat=1\nwal=1\n";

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
    ready: AtomicBool,
}

#[derive(Debug, Serialize)]
pub struct MetricsSnapshot {
    pub commit_seq: u64,
    pub observations: usize,
    pub claims: usize,
    pub evidence: usize,
    pub outbox_pending: usize,
    pub ingested_total: u64,
    pub rejected_total: u64,
    pub reviewed_total: u64,
    pub queries_total: u64,
    pub recoveries_total: u64,
    pub ready: bool,
    pub index_delta_seq: u64,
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
    claim_index: Arc<dyn MutableIndex>,
    _index_registry: Arc<IndexRegistry>,
    storage: LocalStorage,
    _lock: DatabaseLock,
}

impl Database {
    pub fn open(config: DatabaseConfig) -> Result<Self> {
        initialize_directory(&config.data_dir)?;
        let lock = DatabaseLock::acquire(&config.data_dir)?;
        validate_format(&config.data_dir)?;
        let (wal, records) = Wal::open(&config.data_dir)?;
        let storage = LocalStorage::open(&config.data_dir).map_err(storage_error)?;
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
        let (index_registry, claim_index) = build_claim_index(&state)?;
        let metrics = Metrics::default();
        metrics.recoveries.store(1, Ordering::Relaxed);
        metrics.ready.store(true, Ordering::Release);
        Ok(Self {
            config,
            state: RwLock::new(state),
            wal: Mutex::new(wal),
            commit_lock: Mutex::new(()),
            metrics,
            claim_index,
            _index_registry: index_registry,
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
        if sync_claim_index(&self.claim_index, &state, seq).is_err() {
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
        if sync_claim_index(&self.claim_index, &state, seq).is_err() {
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
        retrieval::retrieve(&state, self.claim_index.as_ref(), tenant, request)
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
        if sync_claim_index(&self.claim_index, &state, seq).is_err() {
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
        let canonical = serde_json::to_vec(&request.document)?;
        let content_hash = format!("blake3:{}", blake3::hash(&canonical).to_hex());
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
        if sync_claim_index(&self.claim_index, &state, seq).is_err() {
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
        Ok(MetricsSnapshot {
            commit_seq: state.commit_seq,
            observations: state.observations.len(),
            claims: state.claims.len(),
            evidence: state.evidence.len(),
            outbox_pending: state.outbox.len(),
            ingested_total: self.metrics.ingested.load(Ordering::Relaxed),
            rejected_total: self.metrics.rejected.load(Ordering::Relaxed),
            reviewed_total: self.metrics.reviewed.load(Ordering::Relaxed),
            queries_total: self.metrics.queries.load(Ordering::Relaxed),
            recoveries_total: self.metrics.recoveries.load(Ordering::Relaxed),
            ready: self.metrics.ready.load(Ordering::Acquire),
            index_delta_seq: self.claim_index.watermark().delta_seq.0,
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

fn build_claim_index(state: &State) -> Result<(Arc<IndexRegistry>, Arc<dyn MutableIndex>)> {
    let provider_id = ProviderId::parse("builtin.memory.hybrid").map_err(index_error)?;
    let provider = Arc::new(MemoryIndexProvider::new(provider_id.clone()));
    let registry = Arc::new(IndexRegistry::default());
    registry.register(provider.clone()).map_err(index_error)?;
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-current").map_err(index_error)?,
        provider: provider_id,
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: Digest::blake3(b"{}"),
    };
    let mut builder = provider.create(descriptor).map_err(index_error)?;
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
    let index = builder.finish().map_err(index_error)?;
    Ok((registry, Arc::from(index)))
}

fn sync_claim_index(index: &Arc<dyn MutableIndex>, state: &State, seq: u64) -> Result<()> {
    let delta = state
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
    index.apply(&[delta]).map_err(index_error)?;
    Ok(())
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
    match record {
        DurableRecord::Knowledge(record) => apply_record(state, *record),
        DurableRecord::Management(record) => apply_management_record(state, *record),
    }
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
    if let Some(evidence) = record.evidence {
        state.evidence.insert(evidence.id.clone(), evidence);
    }
    if let Some(claim) = record.claim {
        state.claim_versions.push(claim.clone());
        state.claims.insert(claim.id.clone(), claim);
    }
    state.audits.push(record.audit);
    if let Some(outbox) = record.outbox {
        state.outbox.push(outbox);
    }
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
            state.active_contexts.insert(
                (record.tenant_id.clone(), context.context_id.clone()),
                context.content_hash.clone(),
            );
            state.contexts.insert(
                (record.tenant_id.clone(), context.content_hash.clone()),
                context.clone(),
            );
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
    state.commit_seq = record.commit_seq;
    Ok(())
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
}
