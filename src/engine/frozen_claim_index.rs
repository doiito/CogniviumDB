//! Read sessions over immutable native Claim index artifacts, without catch-up.
use super::indexed_candidates::{candidate_error, read_channel_filtered};
use super::*;
use serde::{Deserialize, Serialize};
use std::sync::Weak;

#[cfg(test)]
mod opening;
mod projected;
pub use projected::{ClaimMetadata, FrozenClaimProjection, FrozenProjectedResponse};

struct FrozenSearch {
    channel: IndexedCandidateChannel,
    budget: ResourceBudget,
    deadline: Deadline,
    memory: Vec<QueryResultLease>,
    started: Instant,
}

const MAX_OPEN_GENERATIONS: usize = 64;
const MAX_RESULTS: usize = 1000;
type FrozenHandles = BTreeMap<IndexGenerationKey, Weak<FrozenRuntime>>;

pub(super) struct FrozenRuntime {
    key: IndexGenerationKey,
    index: lease_init::LeaseInit<Arc<dyn MutableIndex>>,
    authority: authority::LocalAuthoritySnapshot,
    snapshot: u64,
    _memory: QueryResultLease,
}

impl std::fmt::Debug for FrozenRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrozenRuntime")
            .field("key", &self.key)
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

/// Owned session for startup/publication reuse; it keeps the database open.
#[derive(Debug)]
pub struct FrozenClaimIndex {
    db: Arc<Database>,
    tenant: TenantId,
    runtime: Option<Arc<FrozenRuntime>>,
    _memory: QueryResultLease,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenClaimQuery {
    pub terms: Vec<String>,
    pub vector: Vec<f32>,
    pub limit: usize,
    pub valid_time: TimestampMillis,
    pub max_index_work: usize,
    pub max_index_io_bytes: u64,
    pub deadline_ms: u64,
}

#[derive(Debug, Serialize)]
pub struct FrozenClaimResponse {
    pub snapshot_seq: u64,
    pub valid_time: TimestampMillis,
    pub channel: IndexedCandidateChannel,
    /// Same order as channel.scores. Missing slots/statuses are never hidden.
    pub claims: Vec<Option<Claim>>,
    pub tenant_identity_checked: bool,
    pub authority_payload_bytes: usize,
    pub remaining_index_work: usize,
    pub remaining_index_io_bytes: u64,
    pub elapsed_micros: u64,
    #[serde(skip)]
    _memory: Vec<QueryResultLease>,
}

impl Database {
    /// Open the immutable artifact at its durable source watermark. This is
    /// initialization/administration work; keep the session across queries.
    /// No rebuild, mutable-handle clone or catch-up fallback is permitted.
    pub fn frozen_claim_index(
        self: &Arc<Self>,
        tenant: &str,
        index_id: &str,
        generation: u64,
    ) -> Result<FrozenClaimIndex> {
        self.frozen_claim_index_with(tenant, index_id, generation, || Ok(()))
    }

    fn frozen_claim_index_with(
        self: &Arc<Self>,
        tenant: &str,
        index_id: &str,
        generation: u64,
        before_open: impl FnOnce() -> Result<()>,
    ) -> Result<FrozenClaimIndex> {
        let tenant = TenantId::parse(tenant).map_err(candidate_error)?;
        if !matches!(index_id, "claim-fulltext" | "claim-vector") || generation == 0 {
            return Err(Error::InvalidInput(
                "frozen Claim reads require a native fulltext/vector generation".into(),
            ));
        }
        // The same commit fence is used by reclaim. Registering a session can
        // never race after eligibility was checked but before retirement commit.
        let commit = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        let id = IndexId::parse(index_id).map_err(candidate_error)?;
        let key = (id.clone(), Generation(generation));
        let record = state
            .catalog
            .index_catalog
            .get(&id, Generation(generation))
            .map_err(candidate_error)?
            .filter(|record| {
                matches!(
                    record.state,
                    LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
                )
            })
            .ok_or_else(|| Error::CodedConflict {
                code: "FROZEN_INDEX_UNAVAILABLE".into(),
                message: "requested generation is not retained and ready".into(),
            })?;
        let binding = record
            .artifact
            .as_ref()
            .ok_or_else(|| Error::CodedConflict {
                code: "FROZEN_INDEX_UNAVAILABLE".into(),
                message: "requested generation has no immutable artifact".into(),
            })?;
        if record.descriptor.domain != Domain::Claim
            || record.descriptor.provider.as_str() == "builtin.memory.hybrid"
            || binding.watermark.base_seq != binding.watermark.delta_seq
        {
            return Err(Error::CodedConflict {
                code: "FROZEN_INDEX_UNAVAILABLE".into(),
                message: "artifact does not describe one native Claim source snapshot".into(),
            });
        }
        let memory = self.query_result_memory.retain_bytes(512)?;
        let mut handles = self.frozen_claim_indexes.lock().map_err(lock_error)?;
        let runtime = if let Some(runtime) = handles.get(&key).and_then(Weak::upgrade) {
            runtime
        } else {
            handles.retain(|_, weak| weak.strong_count() != 0);
            if handles.len() >= MAX_OPEN_GENERATIONS {
                return Err(Error::Backpressure {
                    code: "FROZEN_INDEX_HANDLES".into(),
                    message: "64 immutable generations are already leased".into(),
                });
            }
            let runtime_memory = self.query_result_memory.retain_bytes(4096)?;
            let snapshot = binding.watermark.delta_seq.0;
            let authority = authority::LocalAuthoritySnapshot::capture(
                &self.storage,
                state.commit_seq,
                snapshot,
            )?;
            let runtime = Arc::new(FrozenRuntime {
                key: key.clone(),
                index: lease_init::LeaseInit::new(),
                authority,
                snapshot,
                _memory: runtime_memory,
            });
            handles.insert(key, Arc::downgrade(&runtime));
            runtime
        };
        // This strong reference protects the generation even during I/O and
        // gives failure paths the same final-reference cleanup as a live lease.
        let lease = FrozenClaimIndex {
            db: Arc::clone(self),
            tenant,
            runtime: Some(runtime),
            _memory: memory,
        };
        let durable_head = state.commit_seq;
        drop(handles);
        drop(state);
        drop(commit);
        lease.runtime().index.ensure(|| {
            before_open()?;
            let index = indexes::artifact_open::open_verified_artifact_generation(
                durable_head,
                &self.index_registry,
                &self.artifact_store,
                &self.index_memory,
                &record,
            )?;
            if index.watermark() != binding.watermark {
                return Err(Error::CodedConflict {
                    code: "FROZEN_INDEX_WATERMARK".into(),
                    message: "opened artifact source watermark differs from catalog binding".into(),
                });
            }
            Ok(index)
        })?;
        Ok(lease)
    }
}

impl FrozenClaimIndex {
    fn runtime(&self) -> &FrozenRuntime {
        self.runtime
            .as_deref()
            .expect("live read session retains its runtime")
    }

    pub fn snapshot_seq(&self) -> u64 {
        self.runtime().snapshot
    }

    pub fn belongs_to(&self, database: &Arc<Database>) -> bool {
        Arc::ptr_eq(&self.db, database)
    }

    pub fn tenant_id(&self) -> &str {
        self.tenant.as_str()
    }

    /// Point-read Claim bodies using this exact retained authority/file view.
    /// The additional cap governs initial row payloads before typed decoding.
    pub fn claim_points(
        &self,
        request: &ClaimPointReadRequest,
        max_payload_bytes: usize,
    ) -> Result<ClaimPointReadResponse> {
        self.db.read_claim_points(
            self.tenant.as_str(),
            request,
            Some((self.snapshot_seq(), &self.runtime().authority)),
            Some(max_payload_bytes),
        )
    }

    /// Point-read metadata using this exact retained authority/file view.
    pub fn resource_points(
        &self,
        request: &ResourcePointReadRequest,
    ) -> Result<ResourcePointReadResponse> {
        self.db.read_resource_points(
            self.tenant.as_str(),
            request,
            Some((self.snapshot_seq(), &self.runtime().authority)),
        )
    }

    pub fn generation(&self) -> u64 {
        self.runtime().index.get().descriptor().generation.0
    }

    pub fn search(&self, request: &FrozenClaimQuery) -> Result<FrozenClaimResponse> {
        self.search_eligible(request, None)
    }

    /// Filter inside the native provider, before it truncates scored candidates.
    pub fn search_filtered(
        &self,
        request: &FrozenClaimQuery,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
    ) -> Result<FrozenClaimResponse> {
        self.search_eligible(request, Some(eligibility))
    }

    fn search_eligible(
        &self,
        request: &FrozenClaimQuery,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
    ) -> Result<FrozenClaimResponse> {
        let FrozenSearch {
            channel,
            budget,
            deadline,
            mut memory,
            started,
        } = self.begin_search(request, eligibility)?;
        let ids = channel
            .scores
            .iter()
            .map(|row| row.id.as_str().to_owned())
            .collect::<Vec<_>>();
        let mut claims = Vec::with_capacity(ids.len());
        let mut payload_bytes = 0usize;
        for batch in ids.chunks(256) {
            let rows =
                self.runtime()
                    .authority
                    .claim_point_rows(self.tenant.as_str(), batch, deadline)?;
            if rows.len() != batch.len() {
                return Err(corrupt_message("frozen point batch lost ID alignment"));
            }
            let size = rows
                .iter()
                .flatten()
                .try_fold(0usize, |sum, row| sum.checked_add(row.payload.len()))
                .ok_or_else(|| Error::InvalidInput("frozen payload size overflow".into()))?;
            payload_bytes = payload_bytes
                .checked_add(size)
                .ok_or_else(|| Error::InvalidInput("frozen payload size overflow".into()))?;
            memory.push(self.db.query_result_memory.retain_encoded_payload(size)?);
            for (id, row) in batch.iter().zip(rows) {
                deadline.check().map_err(candidate_error)?;
                claims.push(
                    row.map(|row| {
                        self.runtime().authority.decode_claim_point(
                            &row,
                            self.tenant.as_str(),
                            id,
                            deadline,
                        )
                    })
                    .transpose()?,
                );
            }
        }
        budget.check_deadline().map_err(candidate_error)?;
        self.db.metrics.queries.fetch_add(1, Ordering::Relaxed);
        Ok(FrozenClaimResponse {
            snapshot_seq: self.runtime().snapshot,
            valid_time: request.valid_time,
            channel,
            claims,
            tenant_identity_checked: true,
            authority_payload_bytes: payload_bytes,
            remaining_index_work: budget.remaining_candidates(),
            remaining_index_io_bytes: budget.remaining_io_bytes(),
            elapsed_micros: started.elapsed().as_micros().try_into().unwrap_or(u64::MAX),
            _memory: memory,
        })
    }
    fn begin_search(
        &self,
        request: &FrozenClaimQuery,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
    ) -> Result<FrozenSearch> {
        let started = Instant::now();
        let id = self.runtime().index.get().descriptor().id.as_str();
        let fulltext = id == "claim-fulltext";
        if request.limit == 0
            || request.limit > MAX_RESULTS
            || request.deadline_ms == 0
            || request.deadline_ms > 1000
            || request.max_index_work == 0
            || request.max_index_work > RetrievalRequest::MAX_INDEX_WORK
            || request.max_index_io_bytes == 0
            || request.max_index_io_bytes > 64 * 1024 * 1024
            || (fulltext && (request.terms.is_empty() || !request.vector.is_empty()))
            || (!fulltext && (!request.terms.is_empty() || request.vector.is_empty()))
            || request.vector.len() > self.db.config.max_embedding_dimensions
            || request.vector.iter().any(|value| !value.is_finite())
            || request
                .terms
                .iter()
                .any(|term| term.trim().is_empty() || term.len() > 4096)
            || request
                .terms
                .iter()
                .try_fold(0usize, |sum, term| sum.checked_add(term.len()))
                .is_none_or(|bytes| bytes > self.db.config.max_text_bytes)
        {
            return Err(Error::InvalidInput(
                "frozen Claim query exceeds its channel or resource bounds".into(),
            ));
        }
        let deadline = Deadline::after(Duration::from_millis(request.deadline_ms));
        let mut budget =
            ResourceBudget::new(request.max_index_work, request.max_index_io_bytes, deadline);
        budget
            .consume_candidates(request.terms.len())
            .map_err(candidate_error)?;
        let bytes = request
            .limit
            .checked_mul(2 * 4096 + std::mem::size_of::<Option<Claim>>() + 256)
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or_else(|| Error::InvalidInput("frozen response size overflow".into()))?;
        let memory = vec![self.db.query_result_memory.retain_bytes(bytes)?];
        let query = if fulltext {
            IndexQuery::FullText {
                tenant: self.tenant.clone(),
                terms: request.terms.clone(),
                mode: FullTextMode::Any,
                limit: request.limit,
                snapshot: CommitSeq(self.runtime().snapshot),
            }
        } else {
            IndexQuery::VectorKnn {
                tenant: self.tenant.clone(),
                vector: request.vector.clone(),
                limit: request.limit,
                snapshot: CommitSeq(self.runtime().snapshot),
            }
        };
        let channel = read_channel_filtered(
            self.runtime().index.get().as_ref(),
            id,
            query,
            self.runtime().snapshot,
            request.limit,
            &mut budget,
            eligibility,
        )?;
        Ok(FrozenSearch {
            channel,
            budget,
            deadline,
            memory,
            started,
        })
    }
}

impl Drop for FrozenClaimIndex {
    fn drop(&mut self) {
        // Serialize BOTH the check and nonfinal decrement. Two concurrent
        // destructors must not each observe count=2 and strand a dead Weak.
        let Some(runtime) = self.runtime.take() else {
            return;
        };
        let mut handles = self
            .db
            .frozen_claim_indexes
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if Arc::strong_count(&runtime) == 1 {
            handles.remove(&runtime.key);
            // Release artifact/storage resources outside the registry lock.
            drop(handles);
            drop(runtime);
        } else {
            drop(runtime);
            drop(handles);
        }
    }
}

pub(super) type FrozenClaimHandles = FrozenHandles;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_last_reader_drops_remove_registry_entries() {
        let base = std::env::var_os("TMPDIR").expect("persistent TMPDIR required");
        let directory = tempfile::tempdir_in(base).unwrap();
        let db = Arc::new(Database::open(DatabaseConfig::new(directory.path())).unwrap());
        let built = db
            .build_index_generation(
                "system",
                "freeze-drop-fixture",
                &IndexBuildRequest {
                    index_id: "claim-fulltext".into(),
                    provider: "builtin.bm25".into(),
                    config: serde_json::json!({}),
                },
            )
            .unwrap();
        for _ in 0..32 {
            let first = db
                .frozen_claim_index("tenant-a", "claim-fulltext", built.version)
                .unwrap();
            let second = db
                .frozen_claim_index("tenant-a", "claim-fulltext", built.version)
                .unwrap();
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                let barrier_ref = &barrier;
                scope.spawn(move || {
                    barrier_ref.wait();
                    drop(first);
                });
                barrier.wait();
                drop(second);
            });
            assert!(db.frozen_claim_indexes.lock().unwrap().is_empty());
            assert_eq!(db.metrics().unwrap().query_result_memory.used, 0);
        }
    }

    #[test]
    fn duplicate_reclamation_replay_remains_rejected() {
        let directory = tempfile::tempdir_in(std::env::var_os("TMPDIR").unwrap()).unwrap();
        let db = Database::open(DatabaseConfig::new(directory.path())).unwrap();
        let mut active = None;
        let mut oldest = 0;
        for number in 0..2 {
            let built = db
                .build_index_generation(
                    "system",
                    &format!("duplicate-build-{number}"),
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
                &format!("duplicate-activate-{number}"),
                &IndexActivationRequest {
                    generation: built.version,
                    expected_active_generation: active,
                },
            )
            .unwrap();
            if number == 0 {
                oldest = built.version;
            }
            active = Some(built.version);
        }
        let head = db.metrics().unwrap().commit_seq;
        let next = head + 1;
        let record = IntegrationRecord {
            decoded_memory: None,
            hook_stamp: None,
            format_version: 1,
            commit_seq: next,
            committed_at: 0,
            tenant_id: "system".into(),
            idempotency_key: "duplicate-replay".into(),
            request_digest: None,
            operation: IntegrationOperation::ReclaimIndexGenerations {
                reclamation: IndexReclamation {
                    index_id: IndexId::parse("claim-fulltext").unwrap(),
                    generations: vec![Generation(oldest), Generation(oldest)],
                    commit_seq: CommitSeq(next),
                },
            },
            audit: AuditEvent {
                hook: None,
                id: "duplicate-audit".into(),
                tenant_id: "system".into(),
                action: "index.generation.reclaim".into(),
                subject: "system".into(),
                object_ids: vec!["claim-fulltext".into()],
                outcome: "committed".into(),
                timestamp: 0,
                commit_seq: next,
            },
            outbox: None,
        };
        let mut state = db.state.write().unwrap();
        let error = persistence::apply_integration_record(&mut state, record).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("reclamation generations must be unique"),
            "{error}"
        );
        assert_eq!(state.commit_seq, head);
    }
}
