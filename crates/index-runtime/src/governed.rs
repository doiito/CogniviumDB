use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::{MemoryReservation, ResourceBudget, Result, StableError};
use cognivium_graph_analytics_api::{GraphAnalyticsQuery, GraphAnalyticsResponse};
use cognivium_index_api::memory::{
    INDEX_OWNER_OVERHEAD_V1, IndexMemoryEstimate, artifact_file_map_memory_bytes, checked_add,
    to_usize,
};
use cognivium_index_api::sparse::{
    PreparedSparse, SparseIndexQuery, SparseMutation, SparseRankMode, SparseRankStats,
};
use cognivium_index_api::{
    ArtifactManifest, ArtifactManifestSeed, ArtifactStore, Index, IndexBuildOutput, IndexDelta,
    IndexDescriptor, IndexQuery, IndexScrubReport, IndexStatistics, IndexVerificationReport,
    IndexWatermark, MutableIndex,
};
use cognivium_types::{CandidateSet, CommitSeq};

use crate::IndexMemoryRuntime;

#[derive(Debug)]
pub struct GovernedBuildOutput {
    output: IndexBuildOutput,
    plan: IndexMemoryEstimate,
    reservation: MemoryReservation,
    runtime: IndexMemoryRuntime,
}

#[derive(Debug)]
pub struct PublishedBuild {
    pub manifest: ArtifactManifest,
    pub verification: IndexVerificationReport,
    pub watermark: IndexWatermark,
}

impl GovernedBuildOutput {
    pub(crate) fn new(
        output: IndexBuildOutput,
        plan: IndexMemoryEstimate,
        reservation: MemoryReservation,
        runtime: IndexMemoryRuntime,
    ) -> Self {
        Self {
            output,
            plan,
            reservation,
            runtime,
        }
    }

    pub fn has_artifacts(&self) -> bool {
        !self.output.artifact_files.is_empty() || self.output.artifact_producer.is_some()
    }

    pub fn watermark(&self) -> IndexWatermark {
        self.output.index.watermark()
    }

    pub fn into_non_persistent(
        mut self,
    ) -> Result<(Arc<dyn MutableIndex>, IndexVerificationReport)> {
        if !self.output.artifact_files.is_empty() || self.output.artifact_producer.is_some() {
            return Err(contract(
                "persistent build cannot become an in-memory handle",
            ));
        }
        let actual = self.output.index.resident_memory_bytes()?;
        validate_actual(self.plan, actual).inspect_err(|_| {
            self.runtime.contract_violation();
        })?;
        shrink_to_actual(&mut self.reservation, actual)?;
        Ok((
            wrap(self.output.index, self.reservation, self.runtime),
            self.output.verification,
        ))
    }

    /// Retains the decoded build result while deliberately discarding any
    /// persistence artifact. This is reserved for an exact runtime fallback;
    /// cataloged generations must use [`Self::publish`] and reopen the bytes.
    pub fn into_ephemeral(mut self) -> Result<(Arc<dyn MutableIndex>, IndexVerificationReport)> {
        self.output.artifact_files.clear();
        self.output.artifact_producer.take();
        let actual = self.output.index.resident_memory_bytes()?;
        validate_actual(self.plan, actual).inspect_err(|_| {
            self.runtime.contract_violation();
        })?;
        shrink_to_actual(&mut self.reservation, actual)?;
        Ok((
            wrap(self.output.index, self.reservation, self.runtime),
            self.output.verification,
        ))
    }

    pub fn publish(
        mut self,
        store: &dyn ArtifactStore,
        seed: ArtifactManifestSeed,
    ) -> Result<PublishedBuild> {
        if self.output.artifact_files.is_empty() && self.output.artifact_producer.is_none() {
            return Err(contract("in-memory build has no artifact to publish"));
        }
        let watermark = self.output.index.watermark();
        let verification = self.output.verification;
        if let Some(producer) = self.output.artifact_producer.take() {
            if !self.output.artifact_files.is_empty() {
                return Err(contract(
                    "build output cannot mix buffered and streaming artifacts",
                ));
            }
            drop(self.output.index);
            let manifest = store.publish_streaming(seed, producer)?;
            return Ok(PublishedBuild {
                manifest,
                verification,
                watermark,
            });
        }
        let files = std::mem::take(&mut self.output.artifact_files);
        drop(self.output.index);
        let artifact_charge = artifact_file_map_memory_bytes(
            files
                .iter()
                .map(|(name, bytes)| (name.len(), bytes.capacity())),
        )?;
        let owned = checked_add(artifact_charge, INDEX_OWNER_OVERHEAD_V1)?;
        if owned > u64::try_from(self.reservation.bytes()).unwrap_or(u64::MAX) {
            self.runtime.contract_violation();
            return Err(contract("build artifact ownership exceeds declared peak"));
        }
        let target = to_usize(owned)?;
        self.reservation.shrink(self.reservation.bytes() - target)?;
        let manifest = store.publish(seed, files)?;
        Ok(PublishedBuild {
            manifest,
            verification,
            watermark,
        })
    }
}

pub(crate) fn validate_build_output(
    plan: IndexMemoryEstimate,
    output: &IndexBuildOutput,
) -> Result<()> {
    let actual = output.index.resident_memory_bytes()?;
    validate_actual(plan, actual)?;
    if let Some(producer) = &output.artifact_producer {
        if !output.artifact_files.is_empty()
            || producer.file_count() == 0
            || producer.maximum_total_bytes() == 0
        {
            return Err(contract("streaming artifact producer shape is invalid"));
        }
        if checked_add(actual, producer.additional_owned_memory_bytes())? > plan.peak_bytes {
            return Err(contract(
                "streaming artifact ownership exceeds declared build peak",
            ));
        }
        return Ok(());
    }
    let artifacts = artifact_file_map_memory_bytes(
        output
            .artifact_files
            .iter()
            .map(|(name, bytes)| (name.len(), bytes.capacity())),
    )?;
    if checked_add(actual, artifacts)? > plan.peak_bytes {
        return Err(contract(
            "build handle and artifact ownership exceed declared peak",
        ));
    }
    Ok(())
}

pub(crate) fn validate_actual(plan: IndexMemoryEstimate, actual: u64) -> Result<()> {
    plan.validate()?;
    if actual > plan.retained_bytes {
        return Err(contract(
            "index resident ownership exceeds declared retained bytes",
        ));
    }
    Ok(())
}

pub(crate) fn shrink_to_actual(reservation: &mut MemoryReservation, actual: u64) -> Result<()> {
    let target = to_usize(checked_add(actual, INDEX_OWNER_OVERHEAD_V1)?)?;
    if target > reservation.bytes() {
        return Err(contract("actual index ownership exceeds reserved peak"));
    }
    reservation.shrink(reservation.bytes() - target)
}

pub(crate) fn wrap(
    index: Box<dyn MutableIndex>,
    reservation: MemoryReservation,
    runtime: IndexMemoryRuntime,
) -> Arc<dyn MutableIndex> {
    Arc::new(GovernedMutableIndex {
        inner: index,
        reservation: Mutex::new(reservation),
        runtime,
        healthy: AtomicBool::new(true),
    })
}

#[derive(Debug)]
struct GovernedMutableIndex {
    inner: Box<dyn MutableIndex>,
    reservation: Mutex<MemoryReservation>,
    runtime: IndexMemoryRuntime,
    healthy: AtomicBool,
}

impl GovernedMutableIndex {
    fn ensure_healthy(&self) -> Result<()> {
        if self.healthy.load(Ordering::Acquire) {
            Ok(())
        } else {
            Err(contract(
                "index generation is blocked by a memory contract violation",
            ))
        }
    }

    fn violation(&self, message: &'static str) -> StableError {
        self.healthy.store(false, Ordering::Release);
        self.runtime.contract_violation();
        contract(message)
    }

    fn apply_governed<T>(
        &self,
        plan: impl FnOnce(&dyn MutableIndex) -> Result<IndexMemoryEstimate>,
        operation: impl FnOnce(&dyn MutableIndex) -> Result<T>,
    ) -> Result<T> {
        self.ensure_healthy()?;
        let mut reservation = self
            .reservation
            .lock()
            .map_err(|_| StableError::new("LOCK_POISONED", "index memory lock poisoned"))?;
        let before = self.inner.resident_memory_bytes()?;
        let before_owned = to_usize(checked_add(before, INDEX_OWNER_OVERHEAD_V1)?)?;
        if before_owned > reservation.bytes() {
            return Err(self.violation("resident ownership grew outside governed apply"));
        }
        if before_owned < reservation.bytes() {
            let released = reservation.bytes() - before_owned;
            reservation.shrink(released)?;
        }
        let plan = plan(self.inner.as_ref())?.validate()?;
        if plan.peak_bytes < before {
            return Err(self.violation("apply peak is below current resident ownership"));
        }
        let peak_owned = to_usize(checked_add(plan.peak_bytes, INDEX_OWNER_OVERHEAD_V1)?)?;
        self.runtime.grow(&mut reservation, peak_owned)?;

        match operation(self.inner.as_ref()) {
            Ok(output) => {
                let actual = self.inner.resident_memory_bytes()?;
                if actual > plan.retained_bytes || actual > plan.peak_bytes {
                    return Err(self.violation("apply result exceeds declared memory ownership"));
                }
                shrink_to_actual(&mut reservation, actual)?;
                self.runtime.apply_admission();
                Ok(output)
            }
            Err(error) => {
                let after = self.inner.resident_memory_bytes()?;
                if after > before {
                    if after <= plan.peak_bytes {
                        shrink_to_actual(&mut reservation, after)?;
                    }
                    return Err(self.violation("failed apply changed resident ownership"));
                }
                let target = to_usize(checked_add(before, INDEX_OWNER_OVERHEAD_V1)?)?;
                if target < reservation.bytes() {
                    let released = reservation.bytes() - target;
                    reservation.shrink(released)?;
                }
                Err(error)
            }
        }
    }
}

#[derive(Debug)]
struct GovernedSparse<'a> {
    owner: &'a GovernedMutableIndex,
    inner: Box<dyn PreparedSparse + 'a>,
}

impl PreparedSparse for GovernedSparse<'_> {
    fn retained_bytes(&self) -> usize {
        self.inner.retained_bytes()
    }

    fn search(
        &self,
        query: &SparseIndexQuery,
        mode: SparseRankMode,
        eligibility: Option<&mut dyn cognivium_index_api::CandidateEligibility>,
        budget: &mut ResourceBudget,
    ) -> Result<(CandidateSet, SparseRankStats)> {
        self.owner.ensure_healthy()?;
        let result = self.inner.search(query, mode, eligibility, budget)?;
        self.owner.ensure_healthy()?;
        Ok(result)
    }
}

impl Index for GovernedMutableIndex {
    fn prepare_sparse<'a>(
        &'a self,
        query: &SparseIndexQuery,
        budget: &mut ResourceBudget,
    ) -> Result<Box<dyn PreparedSparse + 'a>> {
        self.ensure_healthy()?;
        let inner = self.inner.prepare_sparse(query, budget)?;
        self.ensure_healthy()?;
        Ok(Box::new(GovernedSparse { owner: self, inner }))
    }

    fn descriptor(&self) -> &IndexDescriptor {
        self.inner.descriptor()
    }

    fn watermark(&self) -> IndexWatermark {
        self.inner.watermark()
    }

    fn search(&self, query: &IndexQuery, budget: &mut ResourceBudget) -> Result<CandidateSet> {
        self.ensure_healthy()?;
        self.inner.search(query, budget)
    }

    fn search_filtered(
        &self,
        query: &IndexQuery,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        self.ensure_healthy()?;
        self.inner.search_filtered(query, eligibility, budget)
    }

    fn statistics(&self) -> Result<IndexStatistics> {
        self.ensure_healthy()?;
        self.inner.statistics()
    }

    fn verify(&self) -> Result<()> {
        self.ensure_healthy()?;
        self.inner.verify()
    }

    fn stale_since(&self) -> Option<cognivium_types::CommitSeq> {
        self.inner.stale_since()
    }

    fn graph_analytics(
        &self,
        query: &GraphAnalyticsQuery,
        budget: &mut ResourceBudget,
    ) -> Result<GraphAnalyticsResponse> {
        self.ensure_healthy()?;
        self.inner.graph_analytics(query, budget)
    }

    fn search_sparse(
        &self,
        query: &SparseIndexQuery,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        self.ensure_healthy()?;
        self.inner.search_sparse(query, budget)
    }

    fn search_sparse_filtered(
        &self,
        query: &SparseIndexQuery,
        eligibility: &mut dyn cognivium_index_api::CandidateEligibility,
        budget: &mut ResourceBudget,
    ) -> Result<CandidateSet> {
        self.ensure_healthy()?;
        self.inner
            .search_sparse_filtered(query, eligibility, budget)
    }

    fn scrub(&self, budget: &mut ResourceBudget) -> Result<IndexScrubReport> {
        self.ensure_healthy()?;
        self.inner.scrub(budget)
    }

    fn resident_memory_bytes(&self) -> Result<u64> {
        let reservation = self
            .reservation
            .lock()
            .map_err(|_| StableError::new("LOCK_POISONED", "index memory lock poisoned"))?;
        u64::try_from(reservation.bytes()).map_err(|_| contract("governed reservation exceeds u64"))
    }
}

impl MutableIndex for GovernedMutableIndex {
    fn apply_memory(&self, deltas: &[IndexDelta]) -> Result<IndexMemoryEstimate> {
        self.ensure_healthy()?;
        self.inner.apply_memory(deltas)?.with_owner_overhead()
    }

    fn apply(&self, deltas: &[IndexDelta]) -> Result<IndexWatermark> {
        self.apply_governed(
            |inner| inner.apply_memory(deltas),
            |inner| inner.apply(deltas),
        )
    }

    fn apply_sparse_memory(
        &self,
        commit_seq: CommitSeq,
        mutations: &[SparseMutation],
    ) -> Result<IndexMemoryEstimate> {
        self.ensure_healthy()?;
        self.inner
            .apply_sparse_memory(commit_seq, mutations)?
            .with_owner_overhead()
    }

    fn apply_sparse(
        &self,
        commit_seq: CommitSeq,
        mutations: &[SparseMutation],
        budget: &mut ResourceBudget,
    ) -> Result<IndexWatermark> {
        self.apply_governed(
            |inner| inner.apply_sparse_memory(commit_seq, mutations),
            |inner| inner.apply_sparse(commit_seq, mutations, budget),
        )
    }

    fn flush(&self) -> Result<IndexWatermark> {
        self.ensure_healthy()?;
        self.inner.flush()
    }
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("INDEX_MEMORY_CONTRACT", message)
}
