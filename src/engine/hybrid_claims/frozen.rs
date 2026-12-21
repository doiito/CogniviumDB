//! Bind independent, governed index handles to a single durable head. Different
//! artifacts normally start at different watermarks. Run catch-up only on open.
use super::*;
use std::sync::Weak;
#[cfg(test)]
mod opening;
mod prepared;
mod sparse;
pub use prepared::PreparedHybridFilter;
pub use sparse::{PreparedHybridSparse, SparsePreparationStats};

enum Output<'a, 'p> {
    Standard,
    Explained(Option<HybridRerank<'a>>, Option<Pricing<'p>>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HybridGenerations {
    pub fulltext: u64,
    pub vector: u64,
    pub sparse: u64,
}

impl HybridGenerations {
    fn matches(self, id: &str, generation: u64) -> bool {
        match id {
            TEXT => self.fulltext == generation,
            VECTOR => self.vector == generation,
            SPARSE => self.sparse == generation,
            _ => false,
        }
    }
}

struct PinnedRecord {
    record: cognivium_index_catalog::GenerationRecord,
    _owner: QueryResultLease,
}

struct Runtime {
    sources: lease_init::LeaseInit<Sources, [PinnedRecord; 3]>,
    authority: authority::LocalAuthoritySnapshot,
    snapshot: u64,
    generations: HybridGenerations,
    _memory: QueryResultLease,
}

#[derive(Debug, Default)]
pub(in crate::engine) struct HybridHandles(BTreeMap<(u64, HybridGenerations), Weak<Runtime>>);
impl HybridHandles {
    pub(in crate::engine) fn pinned(&self, id: &str, generation: u64) -> bool {
        self.0.iter().any(|((_, versions), handle)| {
            versions.matches(id, generation) && handle.strong_count() > 0
        })
    }
}

/// A read lease pinned to the three requested active generations at acquisition.
/// Keep across queries. Later writes, switches and catch-up cannot modify it.
pub struct FrozenHybridClaims {
    runtime: Arc<Runtime>,
    tenant: TenantId,
    db: Arc<Database>,
    _memory: QueryResultLease,
}

impl Database {
    pub fn frozen_hybrid_claims(
        self: &Arc<Self>,
        tenant: &str,
        generations: HybridGenerations,
    ) -> Result<FrozenHybridClaims> {
        self.frozen_hybrid_with(tenant, generations, || Ok(()))
    }

    fn frozen_hybrid_with(
        self: &Arc<Self>,
        tenant: &str,
        generations: HybridGenerations,
        before_open: impl FnOnce() -> Result<()>,
    ) -> Result<FrozenHybridClaims> {
        let tenant = TenantId::parse(tenant).map_err(candidate_error)?;
        let commit = self.lock_commit()?;
        let state = self.state.read().map_err(lock_error)?;
        let snapshot = state.commit_seq;
        let mut handles = self.frozen_hybrid_claims.lock().map_err(lock_error)?;
        let runtime = if let Some(runtime) = handles
            .0
            .get(&(snapshot, generations))
            .and_then(Weak::upgrade)
        {
            runtime
        } else {
            handles.0.retain(|_, p| p.strong_count() > 0);
            if handles.0.len() >= 21 {
                return Err(Error::Backpressure {
                    code: "FROZEN_INDEX_HANDLES".into(),
                    message: "hybrid generation lease capacity reached".into(),
                });
            }
            let memory = self.query_result_memory.retain_bytes(3 * 4096)?;
            let capture = |name: &str| -> Result<PinnedRecord> {
                let id = IndexId::parse(name).map_err(candidate_error)?;
                state
                    .catalog
                    .index_catalog
                    .visit_active_generation(&id, |record| {
                        if !generations.matches(name, record.descriptor.generation.0)
                            || record.descriptor.domain != Domain::Claim
                            || record.artifact.is_none()
                        {
                            return Err(unavailable());
                        }
                        let bytes = indexes::generation_metadata::record_clone_bytes(record)?;
                        let owner = self.query_result_memory.retain_bytes(bytes)?;
                        Ok(PinnedRecord {
                            record: record.clone(),
                            _owner: owner,
                        })
                    })
                    .map_err(candidate_error)?
                    .ok_or_else(unavailable)?
            };
            let sources = lease_init::LeaseInit::pending([
                capture(TEXT)?,
                capture(VECTOR)?,
                capture(SPARSE)?,
            ]);
            let authority =
                authority::LocalAuthoritySnapshot::capture(&self.storage, snapshot, snapshot)?;
            let runtime = Arc::new(Runtime {
                sources,
                authority,
                snapshot,
                generations,
                _memory: memory,
            });
            handles
                .0
                .insert((snapshot, generations), Arc::downgrade(&runtime));
            runtime
        };
        let memory = self.query_result_memory.retain_bytes(512)?;
        drop(handles);
        drop(state);
        drop(commit);
        runtime.sources.ensure_with(|[text, vector, sparse]| {
            before_open()?;
            let open = |input: &PinnedRecord, name: &str| {
                let handle =
                    indexes::artifact_open::open_frozen_channel(self, snapshot, &input.record)?;
                validate_channel_index(handle.as_ref(), name, snapshot)?;
                Ok::<_, Error>(handle)
            };
            Ok(Sources {
                text: open(text, TEXT)?,
                vector: open(vector, VECTOR)?,
                sparse: Some(open(sparse, SPARSE)?),
            })
        })?;
        Ok(FrozenHybridClaims {
            runtime,
            tenant,
            db: Arc::clone(self),
            _memory: memory,
        })
    }
}

impl FrozenHybridClaims {
    pub fn snapshot_seq(&self) -> u64 {
        self.runtime.snapshot
    }
    pub fn tenant_id(&self) -> &str {
        self.tenant.as_str()
    }
    pub fn generations(&self) -> HybridGenerations {
        self.runtime.generations
    }
    pub fn belongs_to(&self, db: &Arc<Database>) -> bool {
        Arc::ptr_eq(&self.db, db)
    }

    pub fn search(&self, query: &HybridClaimQuery) -> Result<HybridClaimResponse> {
        self.read(query, Filters::default())
    }
    pub fn search_filtered(
        &self,
        query: &HybridClaimQuery,
        filter: &mut dyn CandidateEligibility,
    ) -> Result<HybridClaimResponse> {
        self.read(
            query,
            Filters {
                gate: Gate::None,
                business: Some(filter),
            },
        )
    }
    /// Check temporal visibility and attributes against this lease before Top K.
    pub fn search_where(
        &self,
        query: &HybridClaimQuery,
        conditions: &HybridClaimFilter,
        business: Option<&mut dyn CandidateEligibility>,
    ) -> Result<HybridClaimResponse> {
        self.read(
            query,
            Filters {
                gate: Gate::Visible(conditions, self.snapshot_seq(), query.valid_time),
                business,
            },
        )
    }
    fn read(
        &self,
        query: &HybridClaimQuery,
        filters: Filters<'_, '_>,
    ) -> Result<HybridClaimResponse> {
        self.read_plan(query, filters, None)
    }

    fn read_plan(
        &self,
        query: &HybridClaimQuery,
        filters: Filters<'_, '_>,
        plan: SparsePlan<'_>,
    ) -> Result<HybridClaimResponse> {
        self.execute(query, filters, plan, Output::Standard)
    }

    /// Same authorization boundary as search. Scores can optionally be
    /// replaced by a bounded, trusted local reranker after fusion.
    pub fn search_explained(
        &self,
        query: &HybridClaimQuery,
        options: HybridSearchOptions<'_>,
    ) -> Result<HybridClaimResponse> {
        self.explained(query, options, None, None)
    }

    pub(super) fn explained(
        &self,
        query: &HybridClaimQuery,
        options: HybridSearchOptions<'_>,
        plan: SparsePlan<'_>,
        pricing: Option<Pricing<'_>>,
    ) -> Result<HybridClaimResponse> {
        let gate = match (options.conditions, options.bitmap) {
            (None, None) => Gate::None,
            (Some(f), None) => Gate::Visible(f, self.snapshot_seq(), query.valid_time),
            (None, Some(bitmap)) => {
                bitmap.check_lease(self, query.valid_time)?;
                Gate::Prepared(bitmap)
            }
            _ => return Err(invalid()),
        };
        self.execute(
            query,
            Filters {
                gate,
                business: options.business,
            },
            plan,
            Output::Explained(options.rerank, pricing),
        )
    }

    fn execute(
        &self,
        query: &HybridClaimQuery,
        filters: Filters<'_, '_>,
        plan: SparsePlan<'_>,
        output: Output<'_, '_>,
    ) -> Result<HybridClaimResponse> {
        self.db.measure_hybrid(
            query,
            query_observation::Operation::FrozenHybrid,
            |started| {
                if plan.is_some() && query.sparse.is_none() {
                    return Err(invalid());
                }
                let (budget, memory) = query.admit(&self.db)?;
                query.check_snapshot(self.snapshot_seq())?;
                let trace = match output {
                    Output::Standard => None,
                    Output::Explained(r, pricing) => {
                        Some(Trace::new(&self.db, query, started, r, pricing)?)
                    }
                };
                self.runtime.sources.get().run(
                    &self.db,
                    &self.tenant,
                    query,
                    self.snapshot_seq(),
                    Some(&self.runtime.authority),
                    filters,
                    plan,
                    trace,
                    budget,
                    memory,
                    started,
                )
            },
        )
    }

    pub fn claim_points(
        &self,
        request: &ClaimPointReadRequest,
        max_payload_bytes: usize,
    ) -> Result<ClaimPointReadResponse> {
        self.db.read_claim_points(
            self.tenant_id(),
            request,
            Some((self.snapshot_seq(), &self.runtime.authority)),
            Some(max_payload_bytes),
        )
    }
    pub fn resource_points(
        &self,
        request: &ResourcePointReadRequest,
    ) -> Result<ResourcePointReadResponse> {
        self.db.read_resource_points(
            self.tenant_id(),
            request,
            Some((self.snapshot_seq(), &self.runtime.authority)),
        )
    }
}

impl std::fmt::Debug for FrozenHybridClaims {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrozenHybridClaims").finish_non_exhaustive()
    }
}
