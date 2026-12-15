use std::mem::size_of;

use cognivium_common::{MemoryReservation, SharedMemoryBudget};
use cognivium_index_artifact_local::{
    EncryptedArtifactPhysicalBinding, EncryptedLocalArtifactStore,
};
use cognivium_index_catalog::IndexGenerationArtifactRebinding;

use super::*;
use crate::engine::indexes::artifact_open::open_encrypted_persistent_generation;
use crate::model::IndexActivation;

const ACTIVE_INDEX_IDS: [&str; 9] = [
    "claim-current",
    "claim-fulltext",
    "claim-vector",
    "claim-sparse",
    "claim-graph",
    "claim-graph-analytics",
    "resource-current",
    "memory-fulltext",
    "memory-temporal",
];
const ACTIVE_INDEX_ENTRY_OVERHEAD: usize = 256;
const ACTIVE_INDEX_SET_OVERHEAD: usize = 512;
const ACTIVE_INDEX_METADATA_BYTES: usize = ACTIVE_INDEX_SET_OVERHEAD
    + ACTIVE_INDEX_IDS.len() * (size_of::<ActiveIndexEntry>() + ACTIVE_INDEX_ENTRY_OVERHEAD);

struct ActiveIndexEntry {
    id: IndexId,
    generation: Generation,
    physical_binding: Option<EncryptedArtifactPhysicalBinding>,
    handle: Arc<dyn MutableIndex>,
}

/// A complete, privately prepared active set. It becomes visible only when
/// construction has validated every Catalog active generation.
#[allow(dead_code)] // Production Database handoff follows the private bootstrap proof.
pub(in crate::engine) struct EncryptedActiveIndexSet {
    registry: Arc<IndexRegistry>,
    entries: Vec<ActiveIndexEntry>,
    _metadata_memory: MemoryReservation,
}

pub(in crate::engine) struct PreparedActiveSwap {
    entry: ActiveIndexEntry,
    expected_previous: Option<Generation>,
    commit_seq: CommitSeq,
}

pub(in crate::engine) struct PreparedActiveRebinding {
    entry: ActiveIndexEntry,
    expected_previous_binding: EncryptedArtifactPhysicalBinding,
    expected_previous_watermark: CommitSeq,
    commit_seq: CommitSeq,
}

#[cfg(test)]
impl PreparedActiveRebinding {
    /// The native replay probe admits all copies before sharing this already
    /// caught-up reader. This grants no production Clone or early-open access.
    pub(in crate::engine) fn duplicate_for_rebinding_probe(&self) -> Self {
        Self {
            entry: ActiveIndexEntry {
                id: self.entry.id.clone(),
                generation: self.entry.generation,
                physical_binding: self.entry.physical_binding.clone(),
                handle: self.entry.handle.clone(),
            },
            expected_previous_binding: self.expected_previous_binding.clone(),
            expected_previous_watermark: self.expected_previous_watermark,
            commit_seq: self.commit_seq,
        }
    }
}

#[allow(dead_code)]
impl EncryptedActiveIndexSet {
    pub(in crate::engine) fn registry(&self) -> &Arc<IndexRegistry> {
        &self.registry
    }

    #[cfg(test)]
    pub(in crate::engine) fn exchange_registry_owner_for_test(
        &mut self,
        replacement: Arc<IndexRegistry>,
    ) -> Arc<IndexRegistry> {
        std::mem::replace(&mut self.registry, replacement)
    }

    pub(in crate::engine) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(in crate::engine) fn get(&self, index_id: &IndexId) -> Option<&Arc<dyn MutableIndex>> {
        self.entries
            .iter()
            .find(|entry| &entry.id == index_id)
            .map(|entry| &entry.handle)
    }

    pub(in crate::engine) fn generation(&self, index_id: &IndexId) -> Option<Generation> {
        self.entries
            .iter()
            .find(|entry| &entry.id == index_id)
            .map(|entry| entry.generation)
    }

    pub(in crate::engine) fn has_active(&self, logical_id: &str) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.id.as_str() == logical_id)
    }

    #[cfg(test)]
    pub(in crate::engine) fn install_test_handle(
        &mut self,
        handle: Arc<dyn MutableIndex>,
    ) -> Result<()> {
        let descriptor = handle.descriptor();
        if !ACTIVE_INDEX_IDS.contains(&descriptor.id.as_str()) {
            return Err(Error::InvalidInput(
                "test active index uses an unsupported logical ID".into(),
            ));
        }
        let entry = ActiveIndexEntry {
            id: descriptor.id.clone(),
            generation: descriptor.generation,
            physical_binding: None,
            handle,
        };
        if let Some(position) = self
            .entries
            .iter()
            .position(|existing| existing.id == entry.id)
        {
            self.entries[position] = entry;
        } else {
            if self.entries.len() == self.entries.capacity() {
                return Err(Error::Backpressure {
                    code: "ENCRYPTED_ACTIVE_SET_CAPACITY".into(),
                    message: "test active index set has no reserved slot".into(),
                });
            }
            self.entries.push(entry);
        }
        Ok(())
    }

    pub(in crate::engine) fn synchronize_commit(
        &self,
        state: &State,
        commit_seq: u64,
    ) -> Result<()> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let has_sparse = self.has_active("claim-sparse");
        let failures = super::sync::sync_index_handles(
            state,
            commit_seq,
            None,
            has_sparse,
            self.entries
                .iter()
                .map(|entry| (&entry.id, entry.generation, &entry.handle)),
        )?;
        if let Some(failure) = failures.first() {
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_INDEX_SYNC_FAILED".into(),
                message: format!(
                    "encrypted active index {} generation {} failed at {}: {}",
                    failure.index_id.as_str(),
                    failure.generation.0,
                    failure.trigger_seq,
                    failure.reason_code
                ),
            });
        }
        if self
            .entries
            .iter()
            .any(|entry| entry.handle.watermark().delta_seq != CommitSeq(commit_seq))
        {
            return Err(Error::RecoveryRequired {
                code: "ENCRYPTED_INDEX_SYNC_WATERMARK".into(),
                message: "encrypted active index did not reach the durable commit".into(),
            });
        }
        Ok(())
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_swap(
        &self,
        state: &State,
        artifact_store: &EncryptedLocalArtifactStore,
        index_memory: &IndexMemoryRuntime,
        activation: &IndexActivation,
        required_lifecycle: LifecycleState,
        learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
    ) -> Result<PreparedActiveSwap> {
        let generation = state
            .catalog
            .index_catalog
            .get(&activation.index_id, activation.current)
            .map_err(index_error)?
            .filter(|generation| generation.state == required_lifecycle)
            .ok_or_else(|| {
                Error::Conflict("encrypted index transition target has invalid lifecycle".into())
            })?;
        self.validate_swap_source(&generation, activation, required_lifecycle)?;
        let handle = open_generation(
            state,
            &self.registry,
            artifact_store,
            index_memory,
            &generation,
            learned_sparse_runtime,
        )?;
        self.finish_swap(
            state,
            &generation,
            handle,
            activation,
            learned_sparse_runtime,
        )
    }

    pub(in crate::engine) fn prepare_swap_from_opened(
        &self,
        state: &State,
        source: &GenerationRecord,
        activation: &IndexActivation,
        required_lifecycle: LifecycleState,
        opened: super::artifact_open::OpenedEncryptedGeneration<'_>,
    ) -> Result<PreparedActiveSwap> {
        self.validate_swap_source(source, activation, required_lifecycle)?;
        if !std::ptr::eq(opened.generation(), source) {
            return Err(Error::Conflict(
                "encrypted transition opened a different source owner".into(),
            ));
        }
        // The caller has already revalidated the entire original parent.
        let handle = opened
            .finish(state)
            .map_err(|failure| failure.into_error())?;
        self.finish_swap(state, source, handle, activation, None)
    }

    pub(in crate::engine) fn prepare_non_persistent_swap(
        &self,
        state: &State,
        source: &GenerationRecord,
        index_memory: &IndexMemoryRuntime,
        activation: &IndexActivation,
        required_lifecycle: LifecycleState,
    ) -> Result<PreparedActiveSwap> {
        self.validate_swap_source(source, activation, required_lifecycle)?;
        if source.artifact.is_some() {
            return Err(Error::Conflict(
                "persistent transition requires an opened artifact".into(),
            ));
        }
        let handle = open_non_persistent_generation(state, &self.registry, index_memory, source)?;
        self.finish_swap(state, source, handle, activation, None)
    }

    fn validate_swap_source(
        &self,
        source: &GenerationRecord,
        activation: &IndexActivation,
        required_lifecycle: LifecycleState,
    ) -> Result<()> {
        if self.generation(&activation.index_id) != activation.previous {
            return Err(Error::Conflict(
                "encrypted active set differs from expected Catalog generation".into(),
            ));
        }
        if source.descriptor.id != activation.index_id
            || source.descriptor.generation != activation.current
            || source.state != required_lifecycle
        {
            return Err(Error::Conflict(
                "encrypted index transition target has invalid lifecycle".into(),
            ));
        }
        Ok(())
    }

    fn finish_swap(
        &self,
        state: &State,
        source: &GenerationRecord,
        handle: Arc<dyn MutableIndex>,
        activation: &IndexActivation,
        learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
    ) -> Result<PreparedActiveSwap> {
        super::prepare_index_catalog_transition(
            state,
            source,
            handle.as_ref(),
            activation.commit_seq,
            learned_sparse_runtime,
        )?;
        if handle.descriptor() != &source.descriptor
            || handle.watermark().delta_seq != activation.commit_seq
        {
            return Err(Error::Conflict(
                "encrypted transition handle did not reach its commit frontier".into(),
            ));
        }
        handle.verify().map_err(index_error)?;
        Ok(PreparedActiveSwap {
            entry: ActiveIndexEntry {
                id: activation.index_id.clone(),
                generation: activation.current,
                physical_binding: generation_physical_binding(source)?,
                handle,
            },
            expected_previous: activation.previous,
            commit_seq: activation.commit_seq,
        })
    }

    /// Pure local proof before the irreversible Catalog WAL append.
    pub(in crate::engine) fn validate_prepared_swap(
        &self,
        state: &State,
        activation: &IndexActivation,
        required_lifecycle: LifecycleState,
        prepared: &PreparedActiveSwap,
    ) -> Result<()> {
        let mismatch = || {
            Error::Conflict("prepared encrypted transition differs from original authority".into())
        };
        if state.commit_seq.checked_add(1) != Some(activation.commit_seq.0)
            || prepared.commit_seq != activation.commit_seq
            || prepared.entry.id != activation.index_id
            || prepared.entry.generation != activation.current
            || prepared.expected_previous != activation.previous
            || self.generation(&activation.index_id) != activation.previous
            || prepared.entry.handle.watermark().delta_seq != activation.commit_seq
        {
            return Err(mismatch());
        }
        state
            .catalog
            .index_catalog
            .visit_generation(&activation.index_id, activation.current, |source| {
                if source.state != required_lifecycle
                    || prepared.entry.handle.descriptor() != &source.descriptor
                    || !physical_binding_matches(source, prepared.entry.physical_binding.as_ref())
                {
                    return Err(mismatch());
                }
                Ok(())
            })
            .map_err(index_error)?
            .ok_or_else(mismatch)??;
        if activation.previous.is_none()
            && (self.entries.len() == ACTIVE_INDEX_IDS.len()
                || self.entries.len() == self.entries.capacity())
        {
            return Err(Error::Backpressure {
                code: "ENCRYPTED_ACTIVE_SET_CAPACITY".into(),
                message: "prepared active set has no allocation-free slot".into(),
            });
        }
        Ok(())
    }

    pub(in crate::engine) fn install_swap(
        &mut self,
        state: &State,
        prepared: PreparedActiveSwap,
    ) -> Result<()> {
        let mut durable_matches = false;
        state
            .catalog
            .index_catalog
            .visit_active_generations(|durable| {
                if durable.descriptor.id == prepared.entry.id {
                    durable_matches = durable.descriptor == *prepared.entry.handle.descriptor()
                        && physical_binding_matches(
                            durable,
                            prepared.entry.physical_binding.as_ref(),
                        );
                }
                Ok::<(), Error>(())
            })
            .map_err(index_error)??;
        if state.commit_seq != prepared.commit_seq.0
            || !durable_matches
            || prepared.entry.handle.watermark().delta_seq != prepared.commit_seq
            || self.generation(&prepared.entry.id) != prepared.expected_previous
        {
            return Err(Error::Conflict(
                "durable Catalog and prepared encrypted active swap differ".into(),
            ));
        }
        if let Some(position) = self
            .entries
            .iter()
            .position(|entry| entry.id == prepared.entry.id)
        {
            self.entries[position] = prepared.entry;
        } else {
            if self.entries.len() == ACTIVE_INDEX_IDS.len()
                || self.entries.len() == self.entries.capacity()
            {
                return Err(Error::RecoveryRequired {
                    code: "ENCRYPTED_ACTIVE_SET_CAPACITY".into(),
                    message: "prepared active set has no allocation-free slot".into(),
                });
            }
            self.entries.push(prepared.entry);
        }
        Ok(())
    }

    /// Catch up only after the caller has revalidated its original Engine
    /// parent. All artifact authentication/open happened without that guard.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::engine) fn prepare_rebinding_from_opened(
        &self,
        state: &State,
        source: &GenerationRecord,
        replacement: &EncryptedArtifactPhysicalBinding,
        commit_seq: CommitSeq,
        opened: Option<super::artifact_open::OpenedEncryptedGeneration<'_>>,
    ) -> Result<Option<PreparedActiveRebinding>> {
        if source.state != LifecycleState::Active {
            if opened.is_none()
                && matches!(
                    source.state,
                    LifecycleState::Ready | LifecycleState::Retired
                )
            {
                return Ok(None);
            }
            return Err(Error::Conflict(
                "encrypted rebinding lifecycle differs from opened handle".into(),
            ));
        }
        let opened = opened.ok_or_else(|| {
            Error::Conflict("active encrypted rebinding requires an opened handle".into())
        })?;
        if !std::ptr::eq(opened.generation(), source) {
            return Err(Error::Conflict(
                "encrypted rebinding opened a different source owner".into(),
            ));
        }
        let previous = self
            .entries
            .iter()
            .find(|entry| entry.id == source.descriptor.id)
            .ok_or_else(|| Error::RecoveryRequired {
                code: "ENCRYPTED_ACTIVE_REBINDING_MISSING".into(),
                message: "active encrypted generation has no runtime handle".into(),
            })?;
        let expected = generation_physical_binding(source)?
            .ok_or_else(|| Error::Conflict("encrypted rebinding lost its source binding".into()))?;
        if previous.generation != source.descriptor.generation
            || previous.physical_binding.as_ref() != Some(&expected)
        {
            return Err(Error::Conflict(
                "active encrypted handle differs from rebinding source".into(),
            ));
        }
        let handle = opened.finish(state).map_err(|e| e.into_error())?;
        if handle.descriptor() != &source.descriptor
            || handle.watermark().delta_seq != CommitSeq(state.commit_seq)
        {
            return Err(Error::Conflict(
                "replacement encrypted handle did not reach the captured head".into(),
            ));
        }
        handle.verify().map_err(index_error)?;
        Ok(Some(PreparedActiveRebinding {
            entry: ActiveIndexEntry {
                id: source.descriptor.id.clone(),
                generation: source.descriptor.generation,
                physical_binding: Some(replacement.clone()),
                handle,
            },
            expected_previous_binding: expected,
            expected_previous_watermark: previous.handle.watermark().delta_seq,
            commit_seq,
        }))
    }

    /// Pure final validation: a caller cannot bypass an active replacement by
    /// supplying None, or reuse a handle prepared for another parent/binding.
    pub(in crate::engine) fn validate_prepared_rebinding(
        &self,
        state: &State,
        rebinding: &IndexGenerationArtifactRebinding,
        prepared: Option<&PreparedActiveRebinding>,
    ) -> Result<()> {
        let mismatch = || {
            Error::Conflict(
                "prepared encrypted rebinding differs from original active authority".into(),
            )
        };
        if state.commit_seq.checked_add(1) != Some(rebinding.commit_seq.0) {
            return Err(mismatch());
        }
        state.catalog.index_catalog.visit_generation(&rebinding.index_id, rebinding.generation, |source| {
            if source.state != LifecycleState::Active {
                return if prepared.is_none() && matches!(source.state, LifecycleState::Ready | LifecycleState::Retired) { Ok(()) } else { Err(mismatch()) };
            }
            let prepared = prepared.ok_or_else(mismatch)?;
            let previous = self.entries.iter().find(|entry| entry.id == rebinding.index_id).ok_or_else(mismatch)?;
            let binding_matches = |binding: &EncryptedArtifactPhysicalBinding, encryption: &cognivium_index_catalog::GenerationArtifactEncryption| {
                binding.format_version() == encryption.format_version
                    && binding.encrypted_manifest_digest() == &encryption.encrypted_manifest_digest
            };
            if prepared.entry.id != rebinding.index_id || prepared.entry.generation != rebinding.generation
                || prepared.commit_seq != rebinding.commit_seq
                || prepared.entry.handle.descriptor() != &source.descriptor
                || prepared.entry.handle.watermark().delta_seq != CommitSeq(state.commit_seq)
                || previous.generation != rebinding.generation
                || previous.handle.watermark().delta_seq != prepared.expected_previous_watermark
                || !previous.physical_binding.as_ref().is_some_and(|b| binding_matches(b, &rebinding.expected_encryption))
                || !binding_matches(&prepared.expected_previous_binding, &rebinding.expected_encryption)
                || !prepared.entry.physical_binding.as_ref().is_some_and(|b| binding_matches(b, &rebinding.replacement_encryption)) {
                return Err(mismatch());
            }
            Ok(())
        }).map_err(index_error)?.ok_or_else(mismatch)?
    }

    pub(in crate::engine) fn install_rebinding(
        &mut self,
        state: &State,
        prepared: PreparedActiveRebinding,
    ) -> Result<()> {
        let position = self
            .entries
            .iter()
            .position(|entry| entry.id == prepared.entry.id)
            .ok_or_else(|| Error::RecoveryRequired {
                code: "ENCRYPTED_ACTIVE_REBINDING_MISSING".into(),
                message: "active encrypted generation disappeared before replacement".into(),
            })?;
        let previous = &self.entries[position];
        state
            .catalog
            .index_catalog
            .visit_generation(&prepared.entry.id, prepared.entry.generation, |durable| {
                if durable.state != LifecycleState::Active {
                    return Err(Error::Conflict(
                        "durable rebinding target is no longer active".into(),
                    ));
                }
                // Validate the actual Catalog owner without copying potentially
                // large provider configuration after the durable handoff.
                let encryption = durable
                    .artifact
                    .as_ref()
                    .and_then(|a| a.encryption.as_deref());
                let binding_matches = match (encryption, prepared.entry.physical_binding.as_ref()) {
                    (Some(encryption), Some(binding)) => {
                        encryption.format_version == binding.format_version()
                            && &encryption.encrypted_manifest_digest
                                == binding.encrypted_manifest_digest()
                    }
                    _ => false,
                };
                if state.commit_seq != prepared.commit_seq.0
                    || &durable.descriptor != prepared.entry.handle.descriptor()
                    || !binding_matches
                    || previous.generation != prepared.entry.generation
                    || previous.physical_binding.as_ref()
                        != Some(&prepared.expected_previous_binding)
                    || previous.handle.watermark().delta_seq != prepared.expected_previous_watermark
                    || prepared.entry.handle.watermark().delta_seq
                        != CommitSeq(prepared.commit_seq.0.saturating_sub(1))
                {
                    return Err(Error::Conflict(
                        "durable Catalog and prepared encrypted rebinding differ".into(),
                    ));
                }
                Ok(())
            })
            .map_err(index_error)?
            .ok_or_else(|| {
                Error::Conflict("durable rebinding target is no longer active".into())
            })??;
        self.entries[position] = prepared.entry;
        Ok(())
    }
}

#[allow(dead_code)] // Called by the private encrypted bootstrap until public wiring lands.
pub(in crate::engine) fn build_encrypted_active_index_set(
    state: &State,
    registry: Arc<IndexRegistry>,
    artifact_store: &EncryptedLocalArtifactStore,
    index_memory: &IndexMemoryRuntime,
    metadata_memory: &SharedMemoryBudget,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> Result<EncryptedActiveIndexSet> {
    let metadata = metadata_memory
        .reserve(ACTIVE_INDEX_METADATA_BYTES)
        .map_err(index_error)?;
    let mut active_count = 0_usize;
    state
        .catalog
        .index_catalog
        .visit_active_generations(|generation| {
            active_count = active_count
                .checked_add(1)
                .ok_or_else(|| Error::Corruption {
                    offset: 0,
                    reason: "active index count overflow".into(),
                })?;
            if active_count > ACTIVE_INDEX_IDS.len()
                || !ACTIVE_INDEX_IDS.contains(&generation.descriptor.id.as_str())
            {
                return Err(Error::IncompatibleFormat(
                    "encrypted active catalog contains an unsupported logical index".into(),
                ));
            }
            validate_index_generation(generation)
        })
        .map_err(index_error)??;

    let mut entries = Vec::new();
    entries
        .try_reserve_exact(ACTIVE_INDEX_IDS.len())
        .map_err(|_| Error::Backpressure {
            code: "MEMORY_ALLOCATION_FAILED".into(),
            message: "encrypted active index set allocation failed".into(),
        })?;
    for logical_id in ACTIVE_INDEX_IDS {
        let id = IndexId::parse(logical_id).map_err(index_error)?;
        let Some(generation) = state
            .catalog
            .index_catalog
            .active(&id)
            .map_err(index_error)?
        else {
            continue;
        };
        let handle = open_generation(
            state,
            &registry,
            artifact_store,
            index_memory,
            &generation,
            learned_sparse_runtime,
        )?;
        let watermark = handle.watermark().delta_seq;
        let watermark_valid = match generation.descriptor.capabilities.consistency {
            cognivium_index_api::ConsistencyCapability::EventuallyConsistent => {
                watermark >= generation.watermark.delta_seq
                    && watermark <= CommitSeq(state.commit_seq)
            }
            cognivium_index_api::ConsistencyCapability::Synchronous
            | cognivium_index_api::ConsistencyCapability::DeltaAware => {
                watermark == CommitSeq(state.commit_seq)
            }
        };
        if handle.descriptor().id != generation.descriptor.id
            || handle.descriptor().generation != generation.descriptor.generation
            || !watermark_valid
        {
            return Err(Error::Corruption {
                offset: 0,
                reason: "encrypted active index handle differs from Catalog or State head".into(),
            });
        }
        handle.verify().map_err(index_error)?;
        entries.push(ActiveIndexEntry {
            id,
            generation: generation.descriptor.generation,
            physical_binding: generation_physical_binding(&generation)?,
            handle,
        });
    }
    if entries.len() != active_count {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted active index set differs from Catalog authority".into(),
        });
    }
    Ok(EncryptedActiveIndexSet {
        registry,
        entries,
        _metadata_memory: metadata,
    })
}

fn generation_physical_binding(
    generation: &GenerationRecord,
) -> Result<Option<EncryptedArtifactPhysicalBinding>> {
    generation
        .artifact
        .as_ref()
        .map(crate::engine::initialization::encrypted_index_artifact_physical_binding)
        .transpose()
}

fn open_generation(
    state: &State,
    registry: &IndexRegistry,
    artifact_store: &EncryptedLocalArtifactStore,
    index_memory: &IndexMemoryRuntime,
    generation: &GenerationRecord,
    learned_sparse_runtime: Option<&learned_sparse::LearnedSparseRuntime>,
) -> Result<Arc<dyn MutableIndex>> {
    if generation.artifact.is_some() {
        open_encrypted_persistent_generation(
            state,
            registry,
            artifact_store,
            index_memory,
            &generation.descriptor.id,
            generation.descriptor.generation,
            learned_sparse_runtime,
        )
        .map_err(|failure| failure.into_error())
    } else {
        open_non_persistent_generation(state, registry, index_memory, generation)
    }
}

fn open_non_persistent_generation(
    state: &State,
    registry: &IndexRegistry,
    index_memory: &IndexMemoryRuntime,
    generation: &GenerationRecord,
) -> Result<Arc<dyn MutableIndex>> {
    validate_non_persistent_generation(registry, generation)?;
    build_shadow_index(
        state,
        registry,
        index_memory,
        generation.descriptor.clone(),
        &generation.provider_config,
    )?
    .into_non_persistent()
    .map(|(index, _)| index)
    .map_err(index_error)
}

fn physical_binding_matches(
    generation: &GenerationRecord,
    physical: Option<&EncryptedArtifactPhysicalBinding>,
) -> bool {
    match (&generation.artifact, physical) {
        (None, None) => true,
        (Some(artifact), Some(physical)) => artifact.encryption.as_deref().is_some_and(|e| {
            e.format_version == physical.format_version()
                && &e.encrypted_manifest_digest == physical.encrypted_manifest_digest()
        }),
        _ => false,
    }
}

fn validate_non_persistent_generation(
    registry: &IndexRegistry,
    generation: &GenerationRecord,
) -> Result<()> {
    let provider = registry
        .provider(&generation.descriptor.provider)
        .map_err(index_error)?;
    if provider.provider_id() != generation.descriptor.provider
        || provider
            .validate(&generation.provider_config)
            .map_err(index_error)?
            != generation.descriptor.config_digest
        || provider
            .capabilities_for_format(generation.descriptor.format)
            .map_err(index_error)?
            != generation.descriptor.capabilities
    {
        return Err(Error::Corruption {
            offset: 0,
            reason: "encrypted in-memory index provider binding is invalid".into(),
        });
    }
    Ok(())
}
