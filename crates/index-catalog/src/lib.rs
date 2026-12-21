#![forbid(unsafe_code)]

mod artifact_rebinding;
mod artifact_snapshot;
mod frontier;
mod maintenance_scan;
mod reclamation;
mod reclamation_page;
pub use artifact_rebinding::IndexGenerationArtifactRebinding;
pub use artifact_snapshot::{
    CapturedIndexArtifact, IndexArtifactSnapshot, IndexArtifactSnapshotDependencyCapture,
};
pub use maintenance_scan::{
    IndexMaintenanceEpoch, IndexMaintenancePage, IndexMaintenancePhase, IndexMaintenancePosition,
    MAX_INDEX_MAINTENANCE_SCAN_CANDIDATES,
};
pub use reclamation::MAX_INDEX_RECLAMATION_GENERATIONS;
pub use reclamation_page::{
    IndexReclamationCursor, IndexReclamationFilter, IndexReclamationPageRequest,
};
#[cfg(test)]
mod artifact_snapshot_tests;
#[cfg(test)]
mod frontier_bench;
#[cfg(test)]
mod frontier_tests;

use frontier::{LiveGenerations, Selection};

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use cognivium_common::{Deadline, Digest, Result, StableError};
use cognivium_index_api::{
    ConsistencyCapability, IndexDescriptor, IndexVerificationReport, IndexWatermark,
};
use cognivium_types::{CommitSeq, Generation, IndexId};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LifecycleState {
    Building,
    Ready,
    Active,
    Retired,
    Reclaimed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GenerationRecord {
    pub descriptor: IndexDescriptor,
    #[serde(default = "default_provider_config")]
    pub provider_config: Vec<u8>,
    pub state: LifecycleState,
    pub target_seq: CommitSeq,
    pub watermark: IndexWatermark,
    #[serde(default)]
    pub artifact: Option<GenerationArtifact>,
    pub activated_at: Option<CommitSeq>,
    #[serde(default)]
    pub retired_at: Option<CommitSeq>,
    #[serde(default)]
    pub reclaimed_at: Option<CommitSeq>,
    pub failure_code: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct GenerationArtifact {
    pub manifest_digest: Digest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encryption: Option<Box<GenerationArtifactEncryption>>,
    pub watermark: IndexWatermark,
    pub total_bytes: u64,
    pub verification: IndexVerificationReport,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GenerationArtifactEncryption {
    pub format_version: u16,
    pub encrypted_manifest_digest: Digest,
}

impl GenerationArtifact {
    pub fn encrypted_manifest_digest(&self) -> Option<&Digest> {
        self.encryption
            .as_deref()
            .map(|binding| &binding.encrypted_manifest_digest)
    }
}

fn default_provider_config() -> Vec<u8> {
    b"{}".to_vec()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Activation {
    pub index_id: IndexId,
    pub previous: Option<Generation>,
    pub current: Generation,
    pub commit_seq: CommitSeq,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Reclamation {
    pub index_id: IndexId,
    pub generations: Vec<Generation>,
    pub commit_seq: CommitSeq,
}

#[derive(Debug, Default)]
struct State {
    entries: BTreeMap<(IndexId, Generation), GenerationRecord>,
    active: BTreeMap<IndexId, Generation>,
    ready: BTreeSet<(IndexId, Generation)>,
    retired: BTreeSet<(IndexId, Generation)>,
    live: LiveGenerations,
    maintenance_epoch: u64,
    artifact_snapshots: Option<Arc<artifact_snapshot::Registry>>,
}

#[derive(Debug, Default)]
pub struct IndexCatalog {
    state: RwLock<State>,
    identity: Arc<()>,
}

impl IndexCatalog {
    pub fn register(&self, record: GenerationRecord) -> Result<()> {
        validate_record(&record)?;
        if record.state != LifecycleState::Building {
            return Err(invalid_transition("new generation must start as building"));
        }
        let key = (record.descriptor.id.clone(), record.descriptor.generation);
        let mut state = self.write()?;
        if state.entries.contains_key(&key) {
            return Err(StableError::new(
                "GENERATION_EXISTS",
                "index generation is already registered",
            ));
        }
        if state
            .entries
            .range(generation_range(&key.0))
            .next_back()
            .is_some_and(|((_, generation), _)| *generation >= key.1)
        {
            return Err(StableError::new(
                "GENERATION_REGRESSION",
                "index generation must increase monotonically",
            ));
        }
        state.live.require_membership(&key, None)?;
        state.entries.insert(key, record);
        Ok(())
    }

    pub fn publish_ready(&self, record: GenerationRecord) -> Result<()> {
        validate_ready_record(&record)?;
        let key = (record.descriptor.id.clone(), record.descriptor.generation);
        let mut state = self.write()?;
        validate_new_generation(&state, &key)?;
        let maintenance_epoch = maintenance_scan::next_epoch(&state)?;
        state
            .live
            .insert(key.clone(), record.descriptor.capabilities.consistency)?;
        state.entries.insert(key.clone(), record);
        if !state.ready.insert(key) {
            return Err(maintenance_set_corrupt(
                "ready maintenance authority already contains a new generation",
            ));
        }
        state.maintenance_epoch = maintenance_epoch;
        Ok(())
    }

    /// Performs every deterministic ready-publication check without mutating
    /// the catalog. A caller must still use `publish_ready` at its durable
    /// apply boundary because another writer could win after this admission.
    pub fn validate_publish_ready(&self, record: &GenerationRecord) -> Result<()> {
        validate_ready_record(record)?;
        let key = (record.descriptor.id.clone(), record.descriptor.generation);
        let state = self.read()?;
        validate_new_generation(&state, &key)
    }

    pub fn advance_all(&self, delta_seq: CommitSeq) -> Result<()> {
        self.advance_matching(delta_seq, Selection::All)
    }

    /// Atomically advances synchronous and delta-aware coverage, excluding eventual results.
    pub fn advance_replayable(&self, delta_seq: CommitSeq) -> Result<()> {
        self.advance_matching(delta_seq, Selection::Replayable)
    }

    pub fn advance_consistency(
        &self,
        delta_seq: CommitSeq,
        consistency: ConsistencyCapability,
    ) -> Result<()> {
        self.advance_matching(delta_seq, Selection::Single(consistency))
    }

    fn advance_matching(&self, delta_seq: CommitSeq, selected: Selection) -> Result<()> {
        let mut state = self.write()?;
        let State { entries, live, .. } = &mut *state;
        live.advance(entries, delta_seq, selected)
    }

    pub fn advance_generation(
        &self,
        index_id: &IndexId,
        generation: Generation,
        delta_seq: CommitSeq,
    ) -> Result<()> {
        let mut state = self.write()?;
        let record = checked_member(&state, index_id, generation)?;
        if !matches!(
            record.state,
            LifecycleState::Ready | LifecycleState::Active | LifecycleState::Retired
        ) {
            return Err(invalid_transition(
                "only a ready, active or retired generation can advance",
            ));
        }
        if delta_seq < record.watermark.delta_seq {
            return Err(StableError::new(
                "WATERMARK_REGRESSION",
                "catalog watermark moved backwards",
            ));
        }
        entry_mut(&mut state, index_id, generation)?
            .watermark
            .delta_seq = delta_seq;
        Ok(())
    }

    pub fn mark_ready(
        &self,
        index_id: &IndexId,
        generation: Generation,
        watermark: IndexWatermark,
    ) -> Result<()> {
        let mut state = self.write()?;
        let record = checked_member(&state, index_id, generation)?;
        if record.state != LifecycleState::Building {
            return Err(invalid_transition(
                "only a building generation can become ready",
            ));
        }
        if watermark.delta_seq < record.target_seq {
            return Err(StableError::new(
                "INDEX_STALE",
                "generation watermark is behind its build target",
            ));
        }
        let maintenance_epoch = maintenance_scan::next_epoch(&state)?;
        let consistency = record.descriptor.capabilities.consistency;
        state
            .live
            .insert((index_id.clone(), generation), consistency)?;
        let key = (index_id.clone(), generation);
        if !state.ready.insert(key) {
            return Err(maintenance_set_corrupt(
                "ready maintenance authority already contains a building generation",
            ));
        }
        let record = entry_mut(&mut state, index_id, generation)?;
        record.watermark = watermark;
        record.state = LifecycleState::Ready;
        state.maintenance_epoch = maintenance_epoch;
        Ok(())
    }

    pub fn mark_failed(
        &self,
        index_id: &IndexId,
        generation: Generation,
        failure_code: impl Into<String>,
    ) -> Result<()> {
        let mut state = self.write()?;
        let record = checked_member(&state, index_id, generation)?;
        if matches!(
            record.state,
            LifecycleState::Active | LifecycleState::Retired
        ) {
            return Err(invalid_transition(
                "active or retained generations cannot be marked failed",
            ));
        }
        let was_ready = record.state == LifecycleState::Ready;
        let maintenance_epoch = was_ready
            .then(|| maintenance_scan::next_epoch(&state))
            .transpose()?;
        let consistency = record.descriptor.capabilities.consistency;
        let key = (index_id.clone(), generation);
        state
            .live
            .require_membership(&key, was_ready.then_some(consistency))?;
        if was_ready {
            state.live.remove(&key, consistency);
            let removed = state.ready.remove(&key);
            debug_assert!(removed, "validated ready authority member");
        }
        let record = entry_mut(&mut state, index_id, generation)?;
        record.state = LifecycleState::Failed;
        record.failure_code = Some(failure_code.into());
        if let Some(maintenance_epoch) = maintenance_epoch {
            state.maintenance_epoch = maintenance_epoch;
        }
        Ok(())
    }

    pub fn activate(
        &self,
        index_id: &IndexId,
        generation: Generation,
        expected_active: Option<Generation>,
        commit_seq: CommitSeq,
    ) -> Result<Activation> {
        let mut state = self.write()?;
        let active = state.active.get(index_id).copied();
        if active != expected_active {
            return Err(StableError::new(
                "ACTIVE_GENERATION_CONFLICT",
                "active generation changed while activation was prepared",
            ));
        }
        let target = checked_member(&state, index_id, generation)?;
        if target.state != LifecycleState::Ready || target.watermark.delta_seq < commit_seq {
            return Err(StableError::new(
                "INDEX_NOT_READY",
                "generation is not ready at the activation commit",
            ));
        }
        if let Some(previous) = active {
            require_active_member(&state, index_id, previous)?;
        }
        let maintenance_epoch = maintenance_scan::next_epoch(&state)?;
        let target_key = (index_id.clone(), generation);
        let removed = state.ready.remove(&target_key);
        debug_assert!(removed, "validated activation target");
        let target = entry_mut(&mut state, index_id, generation)?;
        target.state = LifecycleState::Active;
        target.activated_at = Some(commit_seq);
        target.retired_at = None;
        target.reclaimed_at = None;
        if let Some(previous) = active {
            let inserted = state.retired.insert((index_id.clone(), previous));
            debug_assert!(inserted, "validated activation predecessor");
            let previous = entry_mut(&mut state, index_id, previous)?;
            previous.state = LifecycleState::Retired;
            previous.retired_at = Some(commit_seq);
        }
        state.active.insert(index_id.clone(), generation);
        state.maintenance_epoch = maintenance_epoch;
        Ok(Activation {
            index_id: index_id.clone(),
            previous: active,
            current: generation,
            commit_seq,
        })
    }

    pub fn rollback(
        &self,
        index_id: &IndexId,
        target_generation: Generation,
        expected_active: Generation,
        commit_seq: CommitSeq,
    ) -> Result<Activation> {
        let mut state = self.write()?;
        if state.active.get(index_id) != Some(&expected_active) {
            return Err(StableError::new(
                "ACTIVE_GENERATION_CONFLICT",
                "active generation changed before rollback",
            ));
        }
        let target = checked_member(&state, index_id, target_generation)?;
        if target.state != LifecycleState::Retired || target.watermark.delta_seq < commit_seq {
            return Err(StableError::new(
                "ROLLBACK_UNSAFE",
                "retained generation is missing or stale",
            ));
        }
        require_active_member(&state, index_id, expected_active)?;
        let maintenance_epoch = maintenance_scan::next_epoch(&state)?;
        let target_key = (index_id.clone(), target_generation);
        let removed = state.retired.remove(&target_key);
        debug_assert!(removed, "validated rollback target");
        let inserted = state.retired.insert((index_id.clone(), expected_active));
        debug_assert!(inserted, "validated rollback predecessor");
        let target = entry_mut(&mut state, index_id, target_generation)?;
        target.state = LifecycleState::Active;
        target.activated_at = Some(commit_seq);
        target.retired_at = None;
        target.reclaimed_at = None;
        let previous = entry_mut(&mut state, index_id, expected_active)?;
        previous.state = LifecycleState::Retired;
        previous.retired_at = Some(commit_seq);
        state.active.insert(index_id.clone(), target_generation);
        state.maintenance_epoch = maintenance_epoch;
        Ok(Activation {
            index_id: index_id.clone(),
            previous: Some(expected_active),
            current: target_generation,
            commit_seq,
        })
    }

    pub fn reclaim(
        &self,
        index_id: &IndexId,
        generations: &[Generation],
        commit_seq: CommitSeq,
    ) -> Result<Reclamation> {
        let mut ordered = generations.to_vec();
        ordered.sort();
        ordered.dedup();
        if ordered.len() != generations.len() {
            return Err(StableError::new(
                "INVALID_RECLAMATION",
                "reclamation generations must be unique",
            ));
        }
        let mut state = self.write()?;
        reclamation::require_retired(&state, index_id, &ordered, commit_seq)?;
        let maintenance_epoch = (!ordered.is_empty())
            .then(|| maintenance_scan::next_epoch(&state))
            .transpose()?;
        for generation in &ordered {
            let removed = state.retired.remove(&(index_id.clone(), *generation));
            debug_assert!(removed, "validated reclaimed generation");
            let record = entry_mut(&mut state, index_id, *generation)?;
            let consistency = record.descriptor.capabilities.consistency;
            record.state = LifecycleState::Reclaimed;
            record.reclaimed_at = Some(commit_seq);
            state
                .live
                .remove(&(index_id.clone(), *generation), consistency);
        }
        if let Some(maintenance_epoch) = maintenance_epoch {
            state.maintenance_epoch = maintenance_epoch;
        }
        Ok(Reclamation {
            index_id: index_id.clone(),
            generations: ordered,
            commit_seq,
        })
    }

    pub fn active(&self, index_id: &IndexId) -> Result<Option<GenerationRecord>> {
        let state = self.read()?;
        Ok(state
            .active
            .get(index_id)
            .and_then(|generation| state.entries.get(&(index_id.clone(), *generation)).cloned()))
    }

    pub fn get(
        &self,
        index_id: &IndexId,
        generation: Generation,
    ) -> Result<Option<GenerationRecord>> {
        Ok(self
            .read()?
            .entries
            .get(&(index_id.clone(), generation))
            .cloned())
    }

    /// Borrows one exact generation without cloning provider configuration.
    /// The callback runs under the Catalog read lock and must not perform
    /// physical I/O or re-enter a Catalog mutation path.
    pub fn visit_generation<T, E>(
        &self,
        index_id: &IndexId,
        generation: Generation,
        visitor: impl FnOnce(&GenerationRecord) -> std::result::Result<T, E>,
    ) -> Result<Option<std::result::Result<T, E>>> {
        let state = self.read()?;
        let Some(record) = state.entries.get(&(index_id.clone(), generation)) else {
            return Ok(None);
        };
        if record.descriptor.id != *index_id || record.descriptor.generation != generation {
            return Err(StableError::new(
                "CATALOG_FRONTIER_CORRUPT",
                "generation authority descriptor differs from its point key",
            ));
        }
        Ok(Some(visitor(record)))
    }

    /// Borrows the exact active generation for one logical index without
    /// cloning the generation record.
    pub fn visit_active_generation<T, E>(
        &self,
        index_id: &IndexId,
        visitor: impl FnOnce(&GenerationRecord) -> std::result::Result<T, E>,
    ) -> Result<Option<std::result::Result<T, E>>> {
        let state = self.read()?;
        let Some(generation) = state.active.get(index_id).copied() else {
            return Ok(None);
        };
        require_active_member(&state, index_id, generation)?;
        Ok(Some(visitor(checked_member(&state, index_id, generation)?)))
    }

    pub fn records(&self, index_id: &IndexId) -> Result<Vec<GenerationRecord>> {
        Ok(self
            .read()?
            .entries
            .range(generation_range(index_id))
            .map(|(_, record)| record.clone())
            .collect())
    }

    /// Visits one logical index newest-first without cloning its complete
    /// generation history. The callback runs under the Catalog read lock and
    /// must not perform physical I/O or re-enter a Catalog mutation path.
    pub fn visit_index_generations_reverse<E>(
        &self,
        index_id: &IndexId,
        mut visitor: impl FnMut(&GenerationRecord) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        let state = self.read()?;
        for ((key_id, generation), record) in state.entries.range(generation_range(index_id)).rev()
        {
            if key_id != index_id
                || record.descriptor.id != *key_id
                || record.descriptor.generation != *generation
            {
                return Err(StableError::new(
                    "CATALOG_FRONTIER_CORRUPT",
                    "generation authority descriptor differs from its key",
                ));
            }
            if let Err(error) = visitor(record) {
                return Ok(Err(error));
            }
        }
        Ok(Ok(()))
    }

    /// Returns the next generation without cloning the index's complete
    /// history. Generation one is reserved for the bootstrap generation, so
    /// a previously unseen logical index begins online publication at two.
    pub fn next_generation(&self, index_id: &IndexId) -> Result<Generation> {
        let state = self.read()?;
        let Some(((key_id, generation), record)) =
            state.entries.range(generation_range(index_id)).next_back()
        else {
            return Ok(Generation(2));
        };
        if key_id != index_id
            || record.descriptor.id != *key_id
            || record.descriptor.generation != *generation
        {
            return Err(StableError::new(
                "CATALOG_FRONTIER_CORRUPT",
                "generation authority descriptor differs from its key",
            ));
        }
        generation.0.checked_add(1).map(Generation).ok_or_else(|| {
            StableError::new("GENERATION_EXHAUSTED", "index generation is exhausted")
        })
    }

    pub fn all_records(&self) -> Result<Vec<GenerationRecord>> {
        Ok(self.read()?.entries.values().cloned().collect())
    }

    /// Visits every authoritative active generation without cloning history.
    /// The callback runs under a read lock and must not re-enter the catalog.
    /// Derived active mappings are revalidated against their record before
    /// any borrowed generation is exposed.
    pub fn visit_active_generations<E>(
        &self,
        mut visit: impl FnMut(&GenerationRecord) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        let state = self.read()?;
        for (id, generation) in &state.active {
            require_active_member(&state, id, *generation)?;
            let record = checked_member(&state, id, *generation)?;
            if let Err(error) = visit(record) {
                return Ok(Err(error));
            }
        }
        Ok(Ok(()))
    }

    /// Audits all historical authority and derived indexes without cloning records.
    /// Ordinary commit advancement deliberately does not invoke this O(history) audit.
    pub fn verify(&self, deadline: Option<Deadline>) -> Result<()> {
        frontier::check_deadline(deadline)?;
        let state = self.read()?;
        state.live.verify(&state.entries, deadline)?;
        for ((id, generation), record) in &state.entries {
            frontier::check_deadline(deadline)?;
            require_maintenance_membership(&state, &(id.clone(), *generation), record.state)?;
            if record.state == LifecycleState::Active && state.active.get(id) != Some(generation) {
                return Err(invalid_transition(
                    "active authority has no matching active mapping",
                ));
            }
        }
        for (id, generation) in &state.active {
            frontier::check_deadline(deadline)?;
            require_active_member(&state, id, *generation)?;
        }
        for key in state.ready.iter().chain(&state.retired) {
            frontier::check_deadline(deadline)?;
            let record = state.entries.get(key).ok_or_else(|| {
                maintenance_set_corrupt("maintenance authority has no generation record")
            })?;
            require_maintenance_membership(&state, key, record.state)?;
        }
        frontier::check_deadline(deadline)
    }

    /// Visits each catalog-bound physical artifact without cloning full
    /// generation records. The callback runs under a read lock and must not
    /// re-enter a catalog mutation path.
    pub fn visit_bound_artifacts<E>(
        &self,
        mut visit: impl FnMut(&IndexId, Generation, &Digest) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        self.visit_bound_generation_artifacts(|record, artifact| {
            visit(
                &record.descriptor.id,
                record.descriptor.generation,
                &artifact.manifest_digest,
            )
        })
    }

    /// Visits each non-reclaimed generation with a physical artifact binding.
    /// The callback borrows the full binding without cloning history. It runs
    /// under a read lock and must not re-enter a catalog mutation path.
    pub fn visit_bound_generation_artifacts<E>(
        &self,
        mut visit: impl FnMut(&GenerationRecord, &GenerationArtifact) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        let state = self.read()?;
        for record in state.entries.values() {
            if record.state == LifecycleState::Reclaimed {
                continue;
            }
            if let Some(binding) = &record.artifact
                && let Err(error) = visit(record, binding)
            {
                return Ok(Err(error));
            }
        }
        Ok(Ok(()))
    }

    fn read(&self) -> Result<std::sync::RwLockReadGuard<'_, State>> {
        self.state
            .read()
            .map_err(|_| StableError::new("LOCK_POISONED", "index catalog lock poisoned"))
    }

    fn write(&self) -> Result<std::sync::RwLockWriteGuard<'_, State>> {
        self.state
            .write()
            .map_err(|_| StableError::new("LOCK_POISONED", "index catalog lock poisoned"))
    }
}

fn generation_range(index_id: &IndexId) -> std::ops::RangeInclusive<(IndexId, Generation)> {
    (index_id.clone(), Generation(0))..=(index_id.clone(), Generation(u64::MAX))
}

fn checked_member<'a>(
    state: &'a State,
    index_id: &IndexId,
    generation: Generation,
) -> Result<&'a GenerationRecord> {
    let key = (index_id.clone(), generation);
    let record = state
        .entries
        .get(&key)
        .ok_or_else(|| StableError::new("GENERATION_NOT_FOUND", "index generation is missing"))?;
    if record.descriptor.id != *index_id || record.descriptor.generation != generation {
        return Err(StableError::new(
            "CATALOG_FRONTIER_CORRUPT",
            "authority descriptor differs from its key",
        ));
    }
    state.live.require_membership(
        &key,
        frontier::eligible(record.state).then_some(record.descriptor.capabilities.consistency),
    )?;
    require_maintenance_membership(state, &key, record.state)?;
    Ok(record)
}

fn require_active_member(state: &State, id: &IndexId, generation: Generation) -> Result<()> {
    if checked_member(state, id, generation)?.state != LifecycleState::Active {
        return Err(invalid_transition(
            "active mapping does not reference an active generation",
        ));
    }
    Ok(())
}

fn maintenance_set_corrupt(message: &'static str) -> StableError {
    StableError::new("CATALOG_FRONTIER_CORRUPT", message)
}

fn require_maintenance_membership(
    state: &State,
    key: &(IndexId, Generation),
    lifecycle: LifecycleState,
) -> Result<()> {
    let ready = state.ready.contains(key);
    let retired = state.retired.contains(key);
    let expected = match lifecycle {
        LifecycleState::Ready => ready && !retired,
        LifecycleState::Retired => !ready && retired,
        LifecycleState::Building
        | LifecycleState::Active
        | LifecycleState::Failed
        | LifecycleState::Reclaimed => !ready && !retired,
    };
    if expected {
        Ok(())
    } else {
        Err(maintenance_set_corrupt(
            "generation lifecycle differs from maintenance authority",
        ))
    }
}

fn validate_record(record: &GenerationRecord) -> Result<()> {
    if record.descriptor.generation.0 == 0
        || record.watermark.delta_seq > record.target_seq
        || record.activated_at.is_some()
        || record.retired_at.is_some()
        || record.reclaimed_at.is_some()
        || record.failure_code.is_some()
    {
        return Err(StableError::new(
            "INVALID_GENERATION",
            "new generation metadata is inconsistent",
        ));
    }
    validate_generation_artifact(record)
}

fn validate_ready_record(record: &GenerationRecord) -> Result<()> {
    if record.state != LifecycleState::Ready
        || record.descriptor.generation.0 == 0
        || record.watermark.delta_seq < record.target_seq
        || record.activated_at.is_some()
        || record.retired_at.is_some()
        || record.reclaimed_at.is_some()
        || record.failure_code.is_some()
    {
        return Err(StableError::new(
            "INVALID_GENERATION",
            "published generation is not a valid ready artifact",
        ));
    }
    validate_generation_artifact(record)
}

fn validate_new_generation(state: &State, key: &(IndexId, Generation)) -> Result<()> {
    if state.entries.contains_key(key) || state.ready.contains(key) || state.retired.contains(key) {
        return Err(StableError::new(
            "GENERATION_EXISTS",
            "index generation is already registered",
        ));
    }
    if state
        .entries
        .range(generation_range(&key.0))
        .next_back()
        .is_some_and(|((_, generation), _)| *generation >= key.1)
    {
        return Err(StableError::new(
            "GENERATION_REGRESSION",
            "index generation must increase monotonically",
        ));
    }
    state.live.require_membership(key, None)?;
    Ok(())
}

fn validate_generation_artifact(record: &GenerationRecord) -> Result<()> {
    if let Some(artifact) = &record.artifact {
        let digest = &artifact.manifest_digest;
        if digest.algorithm != "blake3"
            || digest.value.len() != 64
            || !digest.value.bytes().all(|value| value.is_ascii_hexdigit())
            || artifact.total_bytes == 0
            || artifact.watermark.base_seq != artifact.watermark.delta_seq
            || artifact.watermark.delta_seq > record.watermark.delta_seq
            || artifact.verification.checked_files == 0
            || artifact
                .verification
                .recall_at_k
                .is_some_and(|value| !value.is_finite() || !(0.0..=1.0).contains(&value))
        {
            return Err(StableError::new(
                "INVALID_GENERATION",
                "generation artifact metadata is inconsistent",
            ));
        }
        if let Some(encryption) = &artifact.encryption
            && !artifact_rebinding::valid_encryption_binding(encryption)
        {
            return Err(StableError::new(
                "INVALID_GENERATION",
                "generation artifact encryption binding is inconsistent",
            ));
        }
    }
    Ok(())
}

fn entry_mut<'a>(
    state: &'a mut State,
    index_id: &IndexId,
    generation: Generation,
) -> Result<&'a mut GenerationRecord> {
    state
        .entries
        .get_mut(&(index_id.clone(), generation))
        .ok_or_else(|| StableError::new("GENERATION_NOT_FOUND", "index generation is missing"))
}

fn invalid_transition(message: &str) -> StableError {
    StableError::new("INVALID_INDEX_TRANSITION", message)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use cognivium_common::Digest;
    use cognivium_index_api::{
        CapabilitySet, ConsistencyCapability, FormatVersion, QueryCapability,
    };
    use cognivium_types::{Domain, ProviderId};

    use super::*;

    pub(super) fn record(generation: u64, target: u64) -> GenerationRecord {
        GenerationRecord {
            descriptor: IndexDescriptor {
                id: IndexId::parse("claim-current").unwrap(),
                provider: ProviderId::parse("builtin.test").unwrap(),
                domain: Domain::Claim,
                capabilities: CapabilitySet {
                    queries: BTreeSet::from([QueryCapability::Exact]),
                    consistency: ConsistencyCapability::Synchronous,
                    supports_pre_filter: true,
                    supports_delete: true,
                },
                format: FormatVersion { major: 1, minor: 0 },
                generation: Generation(generation),
                config_digest: Digest::blake3(b"{}"),
            },
            provider_config: b"{}".to_vec(),
            state: LifecycleState::Building,
            target_seq: CommitSeq(target),
            watermark: IndexWatermark {
                base_seq: CommitSeq(0),
                delta_seq: CommitSeq(0),
                schema_generation: Generation(0),
                policy_generation: Generation(0),
            },
            artifact: None,
            activated_at: None,
            retired_at: None,
            reclaimed_at: None,
            failure_code: None,
        }
    }

    fn ready_artifact_record(generation: u64) -> GenerationRecord {
        let mut record = record(generation, 10);
        let watermark = IndexWatermark {
            base_seq: CommitSeq(10),
            delta_seq: CommitSeq(10),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        };
        record.state = LifecycleState::Ready;
        record.watermark = watermark;
        record.artifact = Some(GenerationArtifact {
            manifest_digest: Digest::blake3(b"logical manifest"),
            encryption: None,
            watermark,
            total_bytes: 17,
            verification: IndexVerificationReport {
                checked_files: 1,
                ..IndexVerificationReport::default()
            },
        });
        record
    }

    #[test]
    fn ready_publication_admission_is_non_mutating_and_matches_commit_checks() {
        let catalog = IndexCatalog::default();
        let ready = ready_artifact_record(2);
        catalog.validate_publish_ready(&ready).unwrap();
        assert!(
            catalog
                .get(&ready.descriptor.id, ready.descriptor.generation)
                .unwrap()
                .is_none()
        );
        catalog.publish_ready(ready.clone()).unwrap();
        assert_eq!(
            catalog.validate_publish_ready(&ready).unwrap_err().code,
            "GENERATION_EXISTS"
        );

        let regression = ready_artifact_record(1);
        assert_eq!(
            catalog
                .validate_publish_ready(&regression)
                .unwrap_err()
                .code,
            "GENERATION_REGRESSION"
        );
    }

    #[test]
    fn next_generation_uses_only_the_last_authority_entry() {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("claim-current").unwrap();
        assert_eq!(catalog.next_generation(&id).unwrap(), Generation(2));
        catalog.publish_ready(ready_artifact_record(8)).unwrap();
        assert_eq!(catalog.next_generation(&id).unwrap(), Generation(9));

        let mut state = catalog.state.write().unwrap();
        state
            .entries
            .get_mut(&(id.clone(), Generation(8)))
            .unwrap()
            .descriptor
            .generation = Generation(7);
        drop(state);
        assert_eq!(
            catalog.next_generation(&id).unwrap_err().code,
            "CATALOG_FRONTIER_CORRUPT"
        );
    }

    #[test]
    fn point_generation_visitors_borrow_exact_and_active_authority() {
        let catalog = IndexCatalog::default();
        let ready = ready_artifact_record(1);
        let id = ready.descriptor.id.clone();

        assert_eq!(
            catalog
                .visit_generation(&id, Generation(1), |_| Ok::<_, ()>(()))
                .unwrap(),
            None
        );
        assert_eq!(
            catalog
                .visit_active_generation(&id, |_| Ok::<_, ()>(()))
                .unwrap(),
            None
        );

        catalog.publish_ready(ready).unwrap();
        let exact = catalog
            .visit_generation(&id, Generation(1), |record| {
                Ok::<_, ()>((
                    record.descriptor.generation,
                    record.provider_config.len(),
                    record.state,
                ))
            })
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(exact, (Generation(1), 2, LifecycleState::Ready));
        assert_eq!(
            catalog
                .visit_active_generation(&id, |_| Ok::<_, ()>(()))
                .unwrap(),
            None
        );

        catalog
            .activate(&id, Generation(1), None, CommitSeq(1))
            .unwrap();
        let active = catalog
            .visit_active_generation(&id, |record| {
                Ok::<_, ()>((record.descriptor.generation, record.state))
            })
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(active, (Generation(1), LifecycleState::Active));
        assert_eq!(
            catalog
                .visit_generation(&id, Generation(1), |_| Err::<(), _>("stop"))
                .unwrap(),
            Some(Err("stop"))
        );
    }

    #[test]
    fn active_generation_visitor_borrows_authority_and_rejects_mapping_drift() {
        let catalog = IndexCatalog::default();
        let ready = ready_artifact_record(1);
        let id = ready.descriptor.id.clone();
        catalog.publish_ready(ready).unwrap();
        catalog
            .activate(&id, Generation(1), None, CommitSeq(1))
            .unwrap();

        let mut visited = Vec::new();
        catalog
            .visit_active_generations(|record| {
                visited.push((
                    record.descriptor.id.as_str().to_owned(),
                    record.descriptor.generation.0,
                    record.state,
                ));
                Ok::<(), ()>(())
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            visited,
            [("claim-current".to_owned(), 1, LifecycleState::Active)]
        );
        assert_eq!(
            catalog.visit_active_generations(|_| Err("stop")).unwrap(),
            Err("stop")
        );

        catalog
            .state
            .write()
            .unwrap()
            .active
            .insert(id, Generation(2));
        assert_eq!(
            catalog
                .visit_active_generations(|_| Ok::<(), ()>(()))
                .unwrap_err()
                .code,
            "GENERATION_NOT_FOUND"
        );
    }

    #[test]
    fn artifact_encryption_binding_preserves_plaintext_wire_and_validates_before_publish() {
        let plaintext = ready_artifact_record(1);
        let old_wire = serde_json::to_vec(&plaintext).unwrap();
        assert!(
            !old_wire
                .windows(b"encryption".len())
                .any(|part| part == b"encryption")
        );
        let decoded: GenerationRecord = serde_json::from_slice(&old_wire).unwrap();
        assert_eq!(decoded.artifact.as_ref().unwrap().encryption, None);
        assert_eq!(serde_json::to_vec(&decoded).unwrap(), old_wire);

        let mut encrypted = ready_artifact_record(2);
        let outer = Digest::blake3(b"encrypted parent manifest");
        encrypted.artifact.as_mut().unwrap().encryption =
            Some(Box::new(GenerationArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: outer.clone(),
            }));
        let encrypted_wire = serde_json::to_vec(&encrypted).unwrap();
        let decoded: GenerationRecord = serde_json::from_slice(&encrypted_wire).unwrap();
        assert_eq!(
            decoded
                .artifact
                .as_ref()
                .unwrap()
                .encrypted_manifest_digest(),
            Some(&outer)
        );
        let catalog = IndexCatalog::default();
        catalog.publish_ready(decoded).unwrap();
        assert_eq!(
            catalog
                .get(&IndexId::parse("claim-current").unwrap(), Generation(2))
                .unwrap()
                .unwrap()
                .artifact
                .unwrap()
                .encrypted_manifest_digest(),
            Some(&outer)
        );

        let mut invalid_version = ready_artifact_record(3);
        invalid_version.artifact.as_mut().unwrap().encryption =
            Some(Box::new(GenerationArtifactEncryption {
                format_version: 3,
                encrypted_manifest_digest: outer.clone(),
            }));
        assert_eq!(
            catalog.publish_ready(invalid_version).unwrap_err().code,
            "INVALID_GENERATION"
        );
        assert!(
            catalog
                .get(&IndexId::parse("claim-current").unwrap(), Generation(3))
                .unwrap()
                .is_none()
        );

        let mut invalid_digest = ready_artifact_record(4);
        invalid_digest.artifact.as_mut().unwrap().encryption =
            Some(Box::new(GenerationArtifactEncryption {
                format_version: 1,
                encrypted_manifest_digest: Digest {
                    algorithm: "sha256".into(),
                    value: "0".repeat(64),
                },
            }));
        assert_eq!(
            catalog.publish_ready(invalid_digest).unwrap_err().code,
            "INVALID_GENERATION"
        );
        assert!(
            catalog
                .get(&IndexId::parse("claim-current").unwrap(), Generation(4))
                .unwrap()
                .is_none()
        );

        let mut unknown: serde_json::Value = serde_json::from_slice(&encrypted_wire).unwrap();
        unknown["artifact"]["encryption"]["unknown"] = serde_json::json!(true);
        assert!(serde_json::from_value::<GenerationRecord>(unknown).is_err());
    }

    #[test]
    fn bound_artifact_visitor_is_ordered_skips_reclaimed_and_stops_on_error() {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("claim-current").unwrap();
        {
            let mut state = catalog.write().unwrap();
            for generation in 1..=5 {
                let mut entry = record(generation, 1);
                entry.state = if generation == 3 {
                    LifecycleState::Reclaimed
                } else {
                    LifecycleState::Ready
                };
                if generation != 5 {
                    entry.artifact = Some(GenerationArtifact {
                        manifest_digest: Digest::blake3(&generation.to_be_bytes()),
                        encryption: None,
                        watermark: entry.watermark,
                        total_bytes: 1,
                        verification: IndexVerificationReport {
                            checked_files: 1,
                            ..IndexVerificationReport::default()
                        },
                    });
                }
                state
                    .entries
                    .insert((id.clone(), Generation(generation)), entry);
            }
        }

        let mut visited = Vec::new();
        catalog
            .visit_bound_artifacts(|_, generation, _| {
                visited.push(generation.0);
                Ok::<(), ()>(())
            })
            .unwrap()
            .unwrap();
        assert_eq!(visited, [1, 2, 4]);

        visited.clear();
        let stopped = catalog
            .visit_bound_artifacts(|_, generation, _| {
                visited.push(generation.0);
                if generation.0 == 2 {
                    Err("stop")
                } else {
                    Ok(())
                }
            })
            .unwrap();
        assert_eq!(stopped, Err("stop"));
        assert_eq!(visited, [1, 2]);

        let mut borrowed = Vec::new();
        catalog
            .visit_bound_generation_artifacts(|record, artifact| {
                borrowed.push((record.descriptor.generation.0, artifact.total_bytes));
                Ok::<(), ()>(())
            })
            .unwrap()
            .unwrap();
        assert_eq!(borrowed, [(1, 1), (2, 1), (4, 1)]);
    }

    #[test]
    fn lifecycle_requires_ready_watermark_and_optimistic_activation() {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("claim-current").unwrap();
        catalog.register(record(1, 10)).unwrap();
        assert!(
            catalog
                .mark_ready(
                    &id,
                    Generation(1),
                    IndexWatermark {
                        base_seq: CommitSeq(0),
                        delta_seq: CommitSeq(9),
                        schema_generation: Generation(0),
                        policy_generation: Generation(0),
                    },
                )
                .is_err()
        );
        catalog
            .mark_ready(
                &id,
                Generation(1),
                IndexWatermark {
                    base_seq: CommitSeq(0),
                    delta_seq: CommitSeq(11),
                    schema_generation: Generation(0),
                    policy_generation: Generation(0),
                },
            )
            .unwrap();
        catalog
            .activate(&id, Generation(1), None, CommitSeq(11))
            .unwrap();
        catalog.register(record(2, 11)).unwrap();
        catalog
            .mark_ready(
                &id,
                Generation(2),
                IndexWatermark {
                    base_seq: CommitSeq(0),
                    delta_seq: CommitSeq(12),
                    schema_generation: Generation(0),
                    policy_generation: Generation(0),
                },
            )
            .unwrap();
        assert!(
            catalog
                .activate(&id, Generation(2), None, CommitSeq(12))
                .is_err()
        );
        catalog
            .activate(&id, Generation(2), Some(Generation(1)), CommitSeq(12))
            .unwrap();
        assert_eq!(
            catalog.active(&id).unwrap().unwrap().descriptor.generation,
            Generation(2)
        );
        let retired = catalog.get(&id, Generation(1)).unwrap().unwrap();
        assert_eq!(retired.retired_at, Some(CommitSeq(12)));
    }

    #[test]
    fn consistency_advance_preserves_eventually_consistent_generation() {
        let catalog = IndexCatalog::default();
        let synchronous = IndexId::parse("claim-current").unwrap();
        let derived = IndexId::parse("claim-graph-analytics").unwrap();
        let mut derived_record = record(1, 0);
        derived_record.descriptor.id = derived.clone();
        derived_record.descriptor.capabilities.consistency =
            ConsistencyCapability::EventuallyConsistent;
        derived_record.state = LifecycleState::Ready;
        catalog.publish_ready(derived_record).unwrap();
        let mut synchronous_record = record(1, 0);
        synchronous_record.state = LifecycleState::Ready;
        catalog.publish_ready(synchronous_record).unwrap();

        catalog
            .advance_consistency(CommitSeq(8), ConsistencyCapability::Synchronous)
            .unwrap();
        assert_eq!(
            catalog
                .get(&synchronous, Generation(1))
                .unwrap()
                .unwrap()
                .watermark
                .delta_seq,
            CommitSeq(8)
        );
        assert_eq!(
            catalog
                .get(&derived, Generation(1))
                .unwrap()
                .unwrap()
                .watermark
                .delta_seq,
            CommitSeq(0)
        );

        catalog
            .advance_generation(&derived, Generation(1), CommitSeq(7))
            .unwrap();
        assert_eq!(
            catalog
                .get(&derived, Generation(1))
                .unwrap()
                .unwrap()
                .watermark
                .delta_seq,
            CommitSeq(7)
        );
    }

    #[test]
    fn rollback_rejects_a_stale_retained_generation() {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("claim-current").unwrap();
        catalog.register(record(1, 1)).unwrap();
        let watermark = IndexWatermark {
            base_seq: CommitSeq(0),
            delta_seq: CommitSeq(2),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        catalog.mark_ready(&id, Generation(1), watermark).unwrap();
        catalog
            .activate(&id, Generation(1), None, CommitSeq(2))
            .unwrap();
        catalog.register(record(2, 2)).unwrap();
        catalog.mark_ready(&id, Generation(2), watermark).unwrap();
        catalog
            .activate(&id, Generation(2), Some(Generation(1)), CommitSeq(2))
            .unwrap();
        assert!(
            catalog
                .rollback(&id, Generation(1), Generation(2), CommitSeq(3))
                .is_err()
        );
    }

    #[test]
    fn reclaimed_is_a_terminal_generation_state() {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("claim-current").unwrap();
        catalog.register(record(1, 1)).unwrap();
        let watermark = IndexWatermark {
            base_seq: CommitSeq(0),
            delta_seq: CommitSeq(4),
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        catalog.mark_ready(&id, Generation(1), watermark).unwrap();
        catalog
            .activate(&id, Generation(1), None, CommitSeq(2))
            .unwrap();
        catalog.register(record(2, 2)).unwrap();
        catalog.mark_ready(&id, Generation(2), watermark).unwrap();
        catalog
            .activate(&id, Generation(2), Some(Generation(1)), CommitSeq(3))
            .unwrap();
        assert_eq!(
            catalog
                .reclaim(&id, &[Generation(1), Generation(1)], CommitSeq(4))
                .unwrap_err()
                .code,
            "INVALID_RECLAMATION"
        );
        let reclaimed = catalog
            .reclaim(&id, &[Generation(1)], CommitSeq(4))
            .unwrap();
        assert_eq!(reclaimed.generations, vec![Generation(1)]);
        let first = catalog.get(&id, Generation(1)).unwrap().unwrap();
        assert_eq!(first.state, LifecycleState::Reclaimed);
        assert_eq!(first.reclaimed_at, Some(CommitSeq(4)));
        assert!(
            catalog
                .rollback(&id, Generation(1), Generation(2), CommitSeq(5))
                .is_err()
        );
        assert!(
            catalog
                .reclaim(&id, &[Generation(1)], CommitSeq(5))
                .is_err()
        );
    }

    #[test]
    fn reverse_generation_visitor_is_ordered_borrowed_and_stops_on_error() {
        let catalog = IndexCatalog::default();
        let id = IndexId::parse("claim-current").unwrap();
        for generation in 1..=3 {
            catalog.register(record(generation, generation)).unwrap();
        }
        let mut seen = Vec::new();
        catalog
            .visit_index_generations_reverse(&id, |record| {
                seen.push(record.descriptor.generation.0);
                Ok::<_, ()>(())
            })
            .unwrap()
            .unwrap();
        assert_eq!(seen, [3, 2, 1]);

        let mut stopped = Vec::new();
        let error = catalog
            .visit_index_generations_reverse(&id, |record| {
                stopped.push(record.descriptor.generation.0);
                if record.descriptor.generation == Generation(2) {
                    Err("stop")
                } else {
                    Ok(())
                }
            })
            .unwrap()
            .unwrap_err();
        assert_eq!(error, "stop");
        assert_eq!(stopped, [3, 2]);
    }

    #[test]
    fn legacy_generation_json_defaults_lifecycle_timestamps() {
        let value = serde_json::to_value(record(1, 1)).unwrap();
        let mut object = value.as_object().unwrap().clone();
        object.remove("retired_at");
        object.remove("reclaimed_at");
        let decoded: GenerationRecord =
            serde_json::from_value(serde_json::Value::Object(object)).unwrap();
        assert_eq!(decoded.retired_at, None);
        assert_eq!(decoded.reclaimed_at, None);
    }
}
