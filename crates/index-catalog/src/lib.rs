#![forbid(unsafe_code)]

mod frontier;
#[cfg(test)]
mod frontier_bench;
#[cfg(test)]
mod frontier_tests;

use frontier::{LiveGenerations, Selection};

use std::collections::BTreeMap;
use std::sync::RwLock;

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
pub struct GenerationArtifact {
    pub manifest_digest: Digest,
    pub watermark: IndexWatermark,
    pub total_bytes: u64,
    pub verification: IndexVerificationReport,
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
    live: LiveGenerations,
}

#[derive(Debug, Default)]
pub struct IndexCatalog {
    state: RwLock<State>,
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
        if record.state != LifecycleState::Ready
            || record.watermark.delta_seq < record.target_seq
            || record.activated_at.is_some()
            || record.failure_code.is_some()
        {
            return Err(StableError::new(
                "INVALID_GENERATION",
                "published generation is not a valid ready artifact",
            ));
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
        state
            .live
            .insert(key.clone(), record.descriptor.capabilities.consistency)?;
        state.entries.insert(key, record);
        Ok(())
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
        let record = entry_mut(&mut state, index_id, generation)?;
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
        let consistency = record.descriptor.capabilities.consistency;
        state
            .live
            .insert((index_id.clone(), generation), consistency)?;
        let record = entry_mut(&mut state, index_id, generation)?;
        record.watermark = watermark;
        record.state = LifecycleState::Ready;
        Ok(())
    }

    pub fn mark_failed(
        &self,
        index_id: &IndexId,
        generation: Generation,
        failure_code: impl Into<String>,
    ) -> Result<()> {
        let mut state = self.write()?;
        let record = entry_mut(&mut state, index_id, generation)?;
        if matches!(
            record.state,
            LifecycleState::Active | LifecycleState::Retired
        ) {
            return Err(invalid_transition(
                "active or retained generations cannot be marked failed",
            ));
        }
        let was_ready = record.state == LifecycleState::Ready;
        let consistency = record.descriptor.capabilities.consistency;
        let key = (index_id.clone(), generation);
        state
            .live
            .require_membership(&key, was_ready.then_some(consistency))?;
        if was_ready {
            state.live.remove(&key, consistency);
        }
        let record = entry_mut(&mut state, index_id, generation)?;
        record.state = LifecycleState::Failed;
        record.failure_code = Some(failure_code.into());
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
        let target = entry_mut(&mut state, index_id, generation)?;
        target.state = LifecycleState::Active;
        target.activated_at = Some(commit_seq);
        target.retired_at = None;
        target.reclaimed_at = None;
        if let Some(previous) = active {
            let previous = entry_mut(&mut state, index_id, previous)?;
            previous.state = LifecycleState::Retired;
            previous.retired_at = Some(commit_seq);
        }
        state.active.insert(index_id.clone(), generation);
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
        let target = entry_mut(&mut state, index_id, target_generation)?;
        target.state = LifecycleState::Active;
        target.activated_at = Some(commit_seq);
        target.retired_at = None;
        target.reclaimed_at = None;
        let previous = entry_mut(&mut state, index_id, expected_active)?;
        previous.state = LifecycleState::Retired;
        previous.retired_at = Some(commit_seq);
        state.active.insert(index_id.clone(), target_generation);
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
        for generation in &ordered {
            let record = state
                .entries
                .get(&(index_id.clone(), *generation))
                .ok_or_else(|| {
                    StableError::new("GENERATION_NOT_FOUND", "index generation is missing")
                })?;
            if record.state != LifecycleState::Retired
                || record.retired_at.is_none_or(|value| value >= commit_seq)
                || record.reclaimed_at.is_some()
            {
                return Err(invalid_transition(
                    "only a previously retired generation can be reclaimed",
                ));
            }
            state.live.require_membership(
                &(index_id.clone(), *generation),
                Some(record.descriptor.capabilities.consistency),
            )?;
        }
        for generation in &ordered {
            let record = entry_mut(&mut state, index_id, *generation)?;
            let consistency = record.descriptor.capabilities.consistency;
            record.state = LifecycleState::Reclaimed;
            record.reclaimed_at = Some(commit_seq);
            state
                .live
                .remove(&(index_id.clone(), *generation), consistency);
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

    pub fn records(&self, index_id: &IndexId) -> Result<Vec<GenerationRecord>> {
        Ok(self
            .read()?
            .entries
            .range(generation_range(index_id))
            .map(|(_, record)| record.clone())
            .collect())
    }

    pub fn all_records(&self) -> Result<Vec<GenerationRecord>> {
        Ok(self.read()?.entries.values().cloned().collect())
    }

    /// Audits all historical authority and both derived maps without cloning records.
    /// Ordinary commit advancement deliberately does not invoke this O(history) audit.
    pub fn verify(&self, deadline: Option<Deadline>) -> Result<()> {
        frontier::check_deadline(deadline)?;
        let state = self.read()?;
        state.live.verify(&state.entries, deadline)?;
        for ((id, generation), record) in &state.entries {
            frontier::check_deadline(deadline)?;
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
        frontier::check_deadline(deadline)
    }

    /// Visits each catalog-bound physical artifact without cloning full
    /// generation records. The callback runs under a read lock and must not
    /// re-enter a catalog mutation path.
    pub fn visit_bound_artifacts<E>(
        &self,
        mut visit: impl FnMut(&IndexId, Generation, &Digest) -> std::result::Result<(), E>,
    ) -> Result<std::result::Result<(), E>> {
        let state = self.read()?;
        for ((id, generation), record) in &state.entries {
            if record.state == LifecycleState::Reclaimed {
                continue;
            }
            if let Some(binding) = &record.artifact
                && let Err(error) = visit(id, *generation, &binding.manifest_digest)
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
