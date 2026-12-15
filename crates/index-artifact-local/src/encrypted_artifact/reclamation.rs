//! Catalog-authenticated encrypted reclamation and opaque quarantine purge.

use std::{fs, mem::size_of};

use cognivium_file_lock::FileLockMode;

use super::*;
use crate::{
    generation_lock::GenerationProtection, memory::ArtifactLoadReservation,
    quarantine_namespace::QuarantineNamespace,
};
use cognivium_index_api::ArtifactQuarantineReceipt;

/// One protected recovery window. It borrows the caller's original work
/// budget and never exposes the plaintext `ArtifactStore` facade.
#[derive(Debug)]
pub struct EncryptedArtifactReclamationSession<'a> {
    namespace: QuarantineNamespace,
    store: &'a EncryptedLocalArtifactStore,
    budget: &'a mut ResourceBudget,
    historical_key_ids: Vec<&'a str>,
    // All paths, borrowed key slices and namespace handles drop first.
    _memory: ArtifactLoadReservation,
}

/// One Catalog-bound encrypted generation held exclusively across a future
/// durable logical reclamation. Dropping an unconsumed owner only releases the
/// physical claim; it never moves the generation.
#[derive(Debug)]
pub struct PreparedEncryptedArtifactReclamation<'a> {
    store: &'a EncryptedLocalArtifactStore,
    key: ArtifactKey,
    logical_manifest_digest: Digest,
    binding: EncryptedArtifactPhysicalBinding,
    guard: std::sync::Arc<GenerationProtection>,
}

impl EncryptedLocalArtifactStore {
    /// Reserves metadata in this store's original reclamation/load account.
    /// This exposes no plaintext store facade or independent memory domain.
    pub fn reserve_reclamation_batch_memory(
        &self,
        bytes: usize,
    ) -> Result<cognivium_common::MemoryReservation> {
        self.store.reserve_reclamation_batch_memory(bytes)
    }

    /// Authenticates both Catalog digests and the complete encrypted artifact
    /// inventory while acquiring the real exclusive generation protection.
    /// The caller must retain the returned owner until its Catalog transition
    /// either commits or is abandoned.
    pub fn prepare_reclamation<'a>(
        &'a self,
        key: &ArtifactKey,
        expected_logical_manifest_digest: &Digest,
        expected_encrypted_manifest_digest: &Digest,
        budget: &mut ResourceBudget,
    ) -> Result<PreparedEncryptedArtifactReclamation<'a>> {
        let binding = EncryptedArtifactPhysicalBinding::legacy(expected_encrypted_manifest_digest)?;
        self.prepare_reclamation_bound(key, expected_logical_manifest_digest, &binding, budget)
    }

    pub fn prepare_reclamation_bound<'a>(
        &'a self,
        key: &ArtifactKey,
        expected_logical_manifest_digest: &Digest,
        binding: &EncryptedArtifactPhysicalBinding,
        budget: &mut ResourceBudget,
    ) -> Result<PreparedEncryptedArtifactReclamation<'a>> {
        self.store.require_writable()?;
        self.root.validate()?;
        validate_key(key)?;
        validate_digest(expected_logical_manifest_digest)?;
        budget.consume_candidates(1)?;
        budget.ensure_io(1)?;
        let device_io = self.store.device_io.capture_write_operation()?;
        let deadline = device_io.write_operation_deadline(budget.deadline())?;
        let path_bytes = physical_binding::path_bytes_bound(&self.store, binding)?;
        let historical_bytes = self
            .root
            .historical_key_ids
            .len()
            .checked_mul(size_of::<&str>())
            .ok_or_else(|| {
                error(
                    "ARTIFACT_MEMORY_SIZE",
                    "encrypted reclamation claim key policy charge overflows",
                )
            })?;
        let working = path_bytes
            .checked_add(256)
            .and_then(|bytes| bytes.checked_mul(8))
            .and_then(|bytes| bytes.checked_add(64 * 1024))
            .ok_or_else(|| {
                error(
                    "ARTIFACT_MEMORY_SIZE",
                    "encrypted reclamation claim working space overflows",
                )
            })?;
        let charge = GenerationProtection::charge_exclusive_path_bytes(path_bytes)?
            .checked_add(size_of::<PreparedEncryptedArtifactReclamation<'_>>() + 256)
            .and_then(|bytes| bytes.checked_add(key.index_id.as_str().len()))
            .and_then(|bytes| bytes.checked_add(2 * ("blake3".len() + 64)))
            .and_then(|bytes| bytes.checked_add(historical_bytes))
            .and_then(|bytes| bytes.checked_add(working))
            .ok_or_else(|| {
                error(
                    "ARTIFACT_MEMORY_SIZE",
                    "encrypted reclamation claim charge overflows",
                )
            })?;
        let memory = self.store.load_memory.reserve_generation_guard(charge)?;
        let source = physical_binding::directory_path(&self.store, key, binding)?;
        let guard = GenerationProtection::acquire_prepaid_with_io(
            &source,
            FileLockMode::Exclusive,
            memory,
            artifact_io::OperationIo {
                governor: &device_io,
                context: self.store.io_context(),
                deadline: Some(deadline),
            },
        )?;
        let mut historical_key_ids = Vec::new();
        historical_key_ids
            .try_reserve_exact(self.root.historical_key_ids.len())
            .map_err(|_| allocation_failed())?;
        historical_key_ids.extend(self.root.historical_key_ids.iter().map(String::as_str));
        let trusted_root = TrustedEncryptedArtifactRoot {
            database_id: self.root.database_id,
            security_domain: self.root.security_domain,
            active_key_id: &self.root.active_key_id,
            historical_key_ids: &historical_key_ids,
        };
        let (manifest, _) = self.load_authenticated_manifest(
            &source,
            key,
            binding,
            trusted_root,
            self.store.io_context(),
            Some(budget),
        )?;
        if manifest.logical_manifest_digest() != expected_logical_manifest_digest {
            return Err(corrupt(
                "encrypted reclamation logical manifest digest differs",
            ));
        }
        self.validate_generation_inventory(
            &source,
            &manifest,
            self.store.io_context(),
            Some(deadline),
        )?;
        drop(manifest);
        budget.check_deadline()?;
        Ok(PreparedEncryptedArtifactReclamation {
            store: self,
            key: key.clone(),
            logical_manifest_digest: expected_logical_manifest_digest.clone(),
            binding: binding.clone(),
            guard,
        })
    }

    pub fn begin_reclamation_recovery<'a>(
        &'a self,
        budget: &'a mut ResourceBudget,
    ) -> Result<EncryptedArtifactReclamationSession<'a>> {
        self.store.require_writable()?;
        self.root.validate()?;
        budget.check_deadline()?;
        if budget.remaining_candidates() == 0 {
            return Err(error(
                "BUDGET_EXCEEDED",
                "encrypted reclamation requires a candidate allowance",
            ));
        }
        let device_io = self.store.device_io.capture_write_operation()?;
        let deadline = device_io.write_operation_deadline(budget.deadline())?;
        let historical_bytes = self
            .root
            .historical_key_ids
            .len()
            .checked_mul(size_of::<&str>())
            .ok_or_else(|| {
                error(
                    "ARTIFACT_MEMORY_SIZE",
                    "encrypted reclamation key policy charge overflows",
                )
            })?;
        let charge = QuarantineNamespace::charge(&self.store)?
            .checked_add(size_of::<EncryptedArtifactReclamationSession<'_>>() + 4096)
            .and_then(|bytes| bytes.checked_add(historical_bytes))
            .ok_or_else(|| {
                error(
                    "ARTIFACT_MEMORY_SIZE",
                    "encrypted reclamation session charge overflows",
                )
            })?;
        let memory = self.store.load_memory.reserve_reconcile(charge)?;
        let mut historical_key_ids = Vec::new();
        historical_key_ids
            .try_reserve_exact(self.root.historical_key_ids.len())
            .map_err(|_| allocation_failed())?;
        historical_key_ids.extend(self.root.historical_key_ids.iter().map(String::as_str));
        let namespace = QuarantineNamespace::acquire(
            &self.store,
            artifact_io::OperationIo {
                governor: &device_io,
                context: self.store.io_context(),
                deadline: Some(deadline),
            },
            memory.bytes(),
        )?;
        namespace.sync_both(&self.store)?;
        Ok(EncryptedArtifactReclamationSession {
            namespace,
            store: self,
            budget,
            historical_key_ids,
            _memory: memory,
        })
    }

    /// Strict oldest-first purge using the encrypted namespace's opaque
    /// quarantine entries. No payload is decrypted or interpreted.
    pub fn sweep_quarantine(
        &self,
        before_unix_millis: u64,
        limit: u32,
    ) -> Result<ArtifactSweepReport> {
        self.root.validate()?;
        crate::quarantine_sweep::legacy(&self.store, before_unix_millis, limit)
    }

    pub fn begin_quarantine_sweep<'a>(
        &'a self,
        before_unix_millis: u64,
        limit: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactQuarantineSweep + 'a>> {
        self.root.validate()?;
        Ok(Box::new(crate::quarantine_sweep::SweepOwner::begin(
            &self.store,
            before_unix_millis,
            limit,
            budget,
        )?))
    }

    pub fn begin_owned_quarantine_sweep(
        &self,
        before_unix_millis: u64,
        limit: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactQuarantineSweep + 'static>> {
        self.root.validate()?;
        Ok(Box::new(crate::quarantine_sweep::SweepOwner::begin_owned(
            &self.store,
            before_unix_millis,
            limit,
            budget,
        )?))
    }

    pub fn begin_background_quarantine_sweep(
        &self,
        before_unix_millis: u64,
        batch_limit: u32,
        budget: &mut ResourceBudget,
    ) -> Result<Box<dyn ArtifactQuarantineSweep + 'static>> {
        self.root.validate()?;
        Ok(Box::new(
            crate::quarantine_sweep::SweepOwner::begin_background(
                &self.store,
                before_unix_millis,
                batch_limit,
                budget,
            )?,
        ))
    }
}

impl PreparedEncryptedArtifactReclamation<'_> {
    pub fn key(&self) -> &ArtifactKey {
        &self.key
    }

    pub fn logical_manifest_digest(&self) -> &Digest {
        &self.logical_manifest_digest
    }

    pub fn encrypted_manifest_digest(&self) -> &Digest {
        self.binding.encrypted_manifest_digest()
    }

    pub fn binding(&self) -> &EncryptedArtifactPhysicalBinding {
        &self.binding
    }

    pub fn reserved_memory_bytes(&self) -> usize {
        self.guard.reserved_memory_bytes()
    }

    /// Consumes the retained exclusive claim after the caller's durable
    /// Catalog transition has succeeded.
    pub fn quarantine(self, reason: &str) -> Result<ArtifactQuarantineReceipt> {
        let source = physical_binding::directory_path(&self.store.store, &self.key, &self.binding)?;
        let index = Digest::blake3(self.key.index_id.as_str().as_bytes());
        crate::quarantine::move_physical_generation_with_claim(
            &self.store.store,
            &index,
            self.key.generation.0,
            reason,
            &source,
            &self.guard,
        )
    }
}

impl EncryptedArtifactReclamationSession<'_> {
    pub fn reserved_memory_bytes(&self) -> usize {
        self._memory.bytes()
    }

    /// Authenticates both Catalog digests while holding exclusive physical
    /// protection, then moves the exact generation under the existing
    /// two-parent durability barrier.
    pub fn reconcile(
        &mut self,
        key: &ArtifactKey,
        expected_logical_manifest_digest: &Digest,
        expected_encrypted_manifest_digest: &Digest,
        reason: &str,
    ) -> Result<ArtifactReclamationOutcome> {
        let binding = EncryptedArtifactPhysicalBinding::legacy(expected_encrypted_manifest_digest)?;
        self.reconcile_bound(key, expected_logical_manifest_digest, &binding, reason)
    }

    pub fn reconcile_bound(
        &mut self,
        key: &ArtifactKey,
        expected_logical_manifest_digest: &Digest,
        binding: &EncryptedArtifactPhysicalBinding,
        reason: &str,
    ) -> Result<ArtifactReclamationOutcome> {
        validate_key(key)?;
        validate_digest(expected_logical_manifest_digest)?;
        if reason.trim().is_empty() || reason.len() > 1024 {
            return Err(error("INVALID_QUARANTINE", "bounded reason is required"));
        }
        let operation = self.namespace.operation();
        let deadline = operation
            .governor
            .write_operation_deadline(operation.deadline.expect("recovery window"))?;
        self.budget.consume_candidates(1)?;
        self.budget.ensure_io(1)?;
        let source = physical_binding::directory_path(&self.store.store, key, binding)?;
        let present = artifact_io::metadata_with_deadline(
            operation.governor,
            operation.context,
            Some(deadline),
            || match fs::symlink_metadata(&source) {
                Ok(metadata) => Ok(Some(metadata)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(error),
            },
        )?;
        self.namespace.revalidate()?;
        let Some(metadata) = present else {
            return Ok(ArtifactReclamationOutcome::AbsentAfterBarrier);
        };
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(error(
                "ARTIFACT_CORRUPT",
                "encrypted reclamation source is not a real directory",
            ));
        }
        let path_bytes = physical_binding::path_bytes_bound(&self.store.store, binding)?;
        let working = path_bytes
            .checked_add(256)
            .and_then(|bytes| bytes.checked_mul(8))
            .and_then(|bytes| bytes.checked_add(64 * 1024))
            .ok_or_else(|| {
                error(
                    "ARTIFACT_MEMORY_SIZE",
                    "encrypted reclamation working space overflows",
                )
            })?;
        let charge = GenerationProtection::charge_path_bytes(path_bytes)?
            .checked_add(size_of::<Self>() + 256)
            .and_then(|bytes| bytes.checked_add(key.index_id.as_str().len()))
            .and_then(|bytes| bytes.checked_add(2 * ("blake3".len() + 64)))
            .and_then(|bytes| bytes.checked_add(working))
            .ok_or_else(|| {
                error(
                    "ARTIFACT_MEMORY_SIZE",
                    "encrypted reclamation claim charge overflows",
                )
            })?;
        let memory = self
            .store
            .store
            .load_memory
            .reserve_generation_guard(charge)?;
        let guard = GenerationProtection::acquire_prepaid_with_io(
            &source,
            FileLockMode::Exclusive,
            memory,
            artifact_io::OperationIo {
                deadline: Some(deadline),
                ..operation
            },
        )?;
        let trusted_root = TrustedEncryptedArtifactRoot {
            database_id: self.store.root.database_id,
            security_domain: self.store.root.security_domain,
            active_key_id: &self.store.root.active_key_id,
            historical_key_ids: &self.historical_key_ids,
        };
        let (manifest, _) = self.store.load_authenticated_manifest(
            &source,
            key,
            binding,
            trusted_root,
            operation.context,
            Some(self.budget),
        )?;
        if manifest.logical_manifest_digest() != expected_logical_manifest_digest {
            return Err(corrupt(
                "encrypted reclamation logical manifest digest differs",
            ));
        }
        self.store.validate_generation_inventory(
            &source,
            &manifest,
            operation.context,
            Some(deadline),
        )?;
        drop(manifest);
        self.budget.check_deadline()?;
        crate::quarantine::move_generation_in_namespace(
            &self.store.store,
            key,
            reason,
            &source,
            &guard,
            &self.namespace,
        )
        .map(ArtifactReclamationOutcome::Quarantined)
    }
}
