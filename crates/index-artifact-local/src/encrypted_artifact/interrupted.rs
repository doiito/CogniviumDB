//! Seed-bound opaque recovery; unbound metadata never grants read authority.
use super::*;
use crate::generation_lock::GenerationProtection;
use cognivium_file_lock::FileLockMode;
use cognivium_index_api::{ArtifactManifestSeed, ArtifactQuarantineReceipt};
use std::mem::size_of;

#[derive(Debug)]
pub struct PreparedEncryptedInterruptedPublication<'a> {
    store: &'a EncryptedLocalArtifactStore,
    key: ArtifactKey,
    guard: Arc<GenerationProtection>,
    // The actual plan/control account remains paid through claim destruction.
    planning: Arc<workspace_plan::resources::WorkspaceResources>,
}

fn claim_bytes(store: &EncryptedLocalArtifactStore, seed: &ArtifactManifestSeed) -> Result<usize> {
    let path = GenerationProtection::path_bytes_bound(&store.store)?;
    GenerationProtection::charge_exclusive_path_bytes(path)?
        .checked_add(size_of::<PreparedEncryptedInterruptedPublication<'_>>() + 256)
        .and_then(|n| n.checked_add(seed.key.index_id.as_str().len()))
        .and_then(|n| {
            n.checked_add(
                store
                    .root
                    .historical_key_ids
                    .len()
                    .checked_mul(size_of::<&str>())?,
            )
        })
        .and_then(|n| n.checked_add(path.checked_add(256)?.checked_mul(8)?))
        .and_then(|n| n.checked_add(64 * 1024))
        .ok_or_else(|| limit("encrypted interrupted claim charge overflows"))
}

pub(super) fn maximum_load_bytes(
    store: &EncryptedLocalArtifactStore,
    seed: &ArtifactManifestSeed,
    manifest_bytes: usize,
) -> Result<usize> {
    claim_bytes(store, seed)?
        .checked_add(encrypted_manifest_memory_charge(manifest_bytes)?)
        .and_then(|n| {
            n.checked_add(cognivium_resource_governor::directory_io::DIRECTORY_HANDLE_MEMORY_BYTES)
        })
        .and_then(|n| {
            n.checked_add(cognivium_resource_governor::directory_io::DIRECTORY_BATCH_MEMORY_BYTES)
        })
        .ok_or_else(|| limit("encrypted recovery memory quote overflows"))
}

impl<'store> EncryptedWorkspacePublicationPlan<'store> {
    /// The lifecycle owner must prove this exact generation is still unbound.
    /// None is a bounded absent probe; a returned claim can only quarantine.
    /// Revision debt belongs to its authenticated revision owner, never here.
    pub fn prepare_interrupted_publication(
        &self,
        seed: &ArtifactManifestSeed,
        budget: &mut ResourceBudget,
    ) -> Result<Option<PreparedEncryptedInterruptedPublication<'store>>> {
        if seed != self.seed() || budget.deadline() != self.deadline() {
            return Err(error(
                "ARTIFACT_RECOVERY_PLAN",
                "recovery seed or original deadline differs",
            ));
        }
        self.preflight()?;
        budget.consume_candidates(1)?;
        budget.consume_io(1)?;
        let store = self.store;
        let memory = store
            .store
            .load_memory
            .reserve_generation_guard(claim_bytes(store, seed)?)?;
        let source = store.store.generation_path(&seed.key)?;
        let device_io = store.store.device_io.capture_write_operation()?;
        let deadline = device_io.write_operation_deadline(budget.deadline())?;
        let context = store.store.io_context();
        let present =
            artifact_io::metadata_with_deadline(&device_io, context, Some(deadline), || {
                match fs::symlink_metadata(&source) {
                    Ok(metadata) => Ok(Some(metadata)),
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(e),
                }
            })?;
        let Some(present) = present else {
            return Ok(None);
        };
        if !present.is_dir() || present.file_type().is_symlink() {
            return Err(corrupt(
                "encrypted interrupted generation is not a regular directory",
            ));
        }
        let guard = GenerationProtection::acquire_prepaid_with_io(
            &source,
            FileLockMode::Exclusive,
            memory,
            artifact_io::OperationIo {
                governor: &device_io,
                context,
                deadline: Some(deadline),
            },
        )?;
        let manifest_path = source.join(MANIFEST_FILE);
        let observed =
            artifact_io::metadata_with_deadline(&device_io, context, Some(deadline), || {
                fs::symlink_metadata(&manifest_path)
            })?;
        let maximum = self.quote().maximum_manifest_bytes();
        if !observed.is_file()
            || observed.file_type().is_symlink()
            || observed.len() == 0
            || observed.len() > maximum as u64
        {
            return Err(corrupt(
                "encrypted interrupted manifest type or length exceeds original plan",
            ));
        }
        let encoded = usize::try_from(observed.len())
            .map_err(|_| limit("interrupted manifest exceeds address space"))?;
        let memory = store
            .store
            .load_memory
            .reserve_manifest(encrypted_manifest_memory_charge(encoded)?)?;
        budget.consume_io(
            observed
                .len()
                .checked_add(1)
                .ok_or_else(|| limit("recovery manifest length overflows"))?,
        )?;
        let bytes = artifact_io::read_manifest_accounted(
            &manifest_path,
            &observed,
            &device_io,
            context,
            &memory,
            Some(deadline),
        )?;
        let mut historical = Vec::new();
        historical
            .try_reserve_exact(store.root.historical_key_ids.len())
            .map_err(|_| allocation_failed())?;
        historical.extend(store.root.historical_key_ids.iter().map(String::as_str));
        let root = TrustedEncryptedArtifactRoot {
            database_id: store.root.database_id,
            security_domain: store.root.security_domain,
            active_key_id: &store.root.active_key_id,
            historical_key_ids: &historical,
        };
        let mut limits = EncryptedArtifactLimits::for_logical_limits(
            store.store.max_file_bytes,
            store.store.max_generation_bytes,
        )?;
        limits.max_manifest_bytes = limits.max_manifest_bytes.min(maximum);
        let manifest = EncryptedArtifactManifest::decode_untrusted(&bytes, limits)?;
        root.validate()?;
        manifest
            .body
            .validate(&seed.key, LEGACY_FORMAT_VERSION, root, limits)?;
        if manifest.body.logical.seed != *seed
            || manifest.body.logical.files.len() != self.workspace().final_file_count as usize
        {
            return Err(error(
                "ARTIFACT_PUBLICATION_CONFLICT",
                "interrupted publication differs from complete frozen seed or file plan",
            ));
        }
        store.validate_generation_inventory_body(
            &source,
            &manifest.body,
            context,
            Some(deadline),
        )?;
        drop((manifest, bytes, memory, historical));
        budget.check_deadline()?;
        self.resources.check()?;
        #[cfg(any(test, feature = "fault-injection"))]
        store
            .store
            .hit_reclamation_fault(crate::ReclamationFaultPoint::ClaimBound)?;
        Ok(Some(PreparedEncryptedInterruptedPublication {
            store,
            key: seed.key.clone(),
            guard,
            planning: self.resources.clone(),
        }))
    }
}

impl PreparedEncryptedInterruptedPublication<'_> {
    pub fn require_original_plan(
        &self,
        plan: &EncryptedWorkspacePublicationPlan<'_>,
    ) -> Result<()> {
        if !std::ptr::eq(self.store, plan.store) || !Arc::ptr_eq(&self.planning, &plan.resources) {
            return Err(error(
                "ARTIFACT_RECOVERY_PLAN",
                "interrupted claim belongs to another original plan",
            ));
        }
        Ok(())
    }
    /// `moved` is recorded at the actual rename, even if a later check, sync,
    /// or panic fails. The lifecycle owner must fence any such uncertainty.
    pub fn quarantine(
        self,
        reason: &str,
        moved: &mut Option<ArtifactQuarantineReceipt>,
    ) -> Result<ArtifactQuarantineReceipt> {
        self.planning.check()?;
        crate::quarantine::move_generation_with_claim_observed(
            &self.store.store,
            &self.key,
            reason,
            &self.guard,
            moved,
        )
    }
}
