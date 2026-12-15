//! Transitional Engine state ownership, split by domain and lifetime.
//!
//! These compatibility views are migrated to disk authority domain by domain
//! under ADR-0113. Persistence and query algorithms belong behind authority
//! ports, not in these data-only containers.

use super::*;

mod catalog;
mod delivery;
mod evidence_directory;
pub(in crate::engine) use evidence_directory::artifact_binding as evidence_artifact_binding;
#[cfg(test)]
pub(in crate::engine) use evidence_directory::tests::record_with_evidence as test_evidence_record;
pub(in crate::engine) use evidence_directory::{
    EvidenceAdmission, EvidenceDirectory, EvidenceMetadata,
};
mod history_memory;
mod knowledge;
mod observation_directory;
pub(in crate::engine) use observation_directory::{
    ObservationAdmission, ObservationDirectory, ObservationMetadata,
};
mod resource;
mod semantic;

use catalog::CatalogState;
use delivery::DeliveryState;
pub(in crate::engine) use history_memory::HistoryDirectoryAdmission;
use knowledge::KnowledgeState;
use resource::ResourceState;
pub(in crate::engine) use resource::{MemoryStateAdmission, ResourceCatalogAdmission};
use semantic::SemanticState;
pub(in crate::engine) use semantic::{
    ContextCatalogAdmission, OntologyActiveCatalogAdmission, OntologyCatalogAdmission,
    ProjectionRowsAdmission, ProjectionRowsDeltaAdmission, ProjectionSetActiveCatalogAdmission,
    ProjectionSetCatalogAdmission, SemanticDocumentStateAdmission, ShapeSetActiveCatalogAdmission,
    ShapeSetCatalogAdmission,
};

#[derive(Debug, Default)]
pub(crate) struct State {
    pub commit_seq: u64,
    pub(super) hooks: cognivium_hook_ir::HookCatalog,
    pub knowledge: KnowledgeState,
    pub semantic: SemanticState,
    pub resource: ResourceState,
    pub delivery: DeliveryState,
    pub catalog: CatalogState,
    pub(super) object_policies: object_policy::PolicyCatalog,
}

impl State {
    /// Private replay state: monotonic history/config caps remain enforced at
    /// every prefix; transient counts are validated at the proven final head.
    pub(super) fn for_retention_recovery(
        parent: &cognivium_common::SharedMemoryBudget,
        limits: cognivium_retention_catalog::RetentionCatalogLimits,
        history_hard_bytes: usize,
        hook_trust_roots: cognivium_hook_ir::TrustedKeys,
        hook_trust_snapshot: Option<cognivium_hook_ir::HookTrustSnapshotV2>,
    ) -> Result<Self> {
        limits
            .validate()
            .map_err(|error| Error::InvalidInput(error.to_string()))?;
        let replay_limits = cognivium_retention_catalog::RetentionCatalogLimits {
            maximum_live_generations: limits.maximum_history_generations,
            maximum_building_generations: limits.maximum_history_generations,
            ..limits
        };
        if hook_trust_snapshot.is_some() && !hook_trust_roots.is_empty() {
            return Err(Error::InvalidInput(
                "Hook trust legacy roots and v2 snapshot are mutually exclusive".into(),
            ));
        }
        let hooks = hook_trust_snapshot.map_or_else(
            || cognivium_hook_ir::HookCatalog::new(hook_trust_roots, parent),
            |snapshot| cognivium_hook_ir::HookCatalog::new_with_snapshot(snapshot, parent),
        );
        Ok(Self {
            commit_seq: 0,
            hooks,
            object_policies: object_policy::PolicyCatalog::with_parent(parent),
            knowledge: KnowledgeState::with_history_memory(parent, history_hard_bytes)?,
            semantic: SemanticState::with_catalog_memory(parent),
            resource: ResourceState::with_catalog_memory(parent),
            delivery: DeliveryState::default(),
            catalog: CatalogState {
                index_catalog: Arc::default(),
                retention_catalog: Arc::new(
                    cognivium_retention_catalog::RetentionCatalog::with_memory_and_limits(
                        parent,
                        replay_limits,
                    )
                    .map_err(retention_catalog::catalog_error)?,
                ),
                statistics: StatisticsCatalog::default(),
            },
        })
    }

    pub(super) fn finish_retention_recovery(
        &mut self,
        limits: cognivium_retention_catalog::RetentionCatalogLimits,
    ) -> Result<()> {
        self.hooks
            .finish_recovery()
            .map_err(|_| corrupt_message("Hook trust head is outside the operator snapshot"))?;
        Arc::get_mut(&mut self.catalog.retention_catalog)
            .ok_or_else(|| {
                corrupt_message("retention replay catalog escaped before final policy admission")
            })?
            .set_limits(limits)
            .map_err(retention_catalog::catalog_error)
    }
}
