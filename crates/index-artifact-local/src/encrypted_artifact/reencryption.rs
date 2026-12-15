//! Catalog-bound encrypted Index key-rotation candidates and immutable revisions.
//!
//! This owner unit publishes an authenticated physical revision but stops
//! before the Catalog CAS and Engine installation boundary.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::sync::Arc;

use cognivium_envelope_crypto::{ObjectIdentity, ObjectKind};
use cognivium_envelope_immutable::{ReencryptRequest, reencrypt_immutable_until};
use cognivium_file_lock::FileLockMode;
use cognivium_index_api::{ArtifactByteSource, ArtifactKey};
use cognivium_resource_governor::stream_io::GovernedWriter;

use super::*;

/// Fully authenticated active-key ciphertext that is still private staging.
/// Dropping it removes the bounded flat staging directory; `discard` reports
/// cleanup uncertainty, while `publish` installs an immutable v2 revision.
pub struct EncryptedArtifactReencryptionCandidateReceipt {
    inner: EncryptedArtifactPublicationReceipt,
    source_binding: EncryptedArtifactPhysicalBinding,
    replacement_binding: EncryptedArtifactPhysicalBinding,
}

impl std::fmt::Debug for EncryptedArtifactReencryptionCandidateReceipt {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedArtifactReencryptionCandidateReceipt")
            .field("total_files", &self.inner.manifest.body.physical.len())
            .field(
                "total_logical_bytes",
                &self.inner.manifest.body.logical.total_bytes,
            )
            .field(
                "total_physical_bytes",
                &self.inner.manifest.body.total_physical_bytes,
            )
            .finish_non_exhaustive()
    }
}

pub struct PreparedEncryptedArtifactReencryptionCandidate<'a> {
    store: &'a EncryptedLocalArtifactStore,
    receipt: EncryptedArtifactReencryptionCandidateReceipt,
    source_historical_files: usize,
    staging: Option<staging::OwnedStaging<'a>>,
    deadline: Option<Deadline>,
    _source_guard: Arc<crate::generation_lock::GenerationProtection>,
}

/// A durable v2 revision kept compensatable until the caller starts the
/// Catalog WAL append. It is not a logical generation publication.
pub struct PreparedEncryptedArtifactReencryption<'a> {
    receipt: Option<EncryptedArtifactReencryptionCandidateReceipt>,
    cleanup: Option<RevisionCleanup<'a>>,
}

impl std::fmt::Debug for PreparedEncryptedArtifactReencryption<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedEncryptedArtifactReencryption")
            .field("armed", &self.cleanup.is_some())
            .finish_non_exhaustive()
    }
}

struct RevisionCleanup<'a> {
    store: &'a LocalArtifactStore,
    key: ArtifactKey,
    binding: EncryptedArtifactPhysicalBinding,
    memory: ArtifactLoadReservation,
}

impl std::fmt::Debug for RevisionCleanup<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RevisionCleanup")
            .field("format_version", &self.binding.format_version())
            .finish_non_exhaustive()
    }
}

impl<'a> RevisionCleanup<'a> {
    fn new(
        store: &'a LocalArtifactStore,
        key: &ArtifactKey,
        binding: &EncryptedArtifactPhysicalBinding,
    ) -> Result<Self> {
        store.require_writable()?;
        validate_key(key)?;
        let path_bytes = physical_binding::path_bytes_bound(store, binding)?;
        let bytes =
            crate::generation_lock::GenerationProtection::charge_exclusive_path_bytes(path_bytes)?
                .checked_add(std::mem::size_of::<Self>() + 256)
                .and_then(|bytes| bytes.checked_add(key.index_id.as_str().len()))
                .and_then(|bytes| bytes.checked_add("blake3".len() + 64))
                .ok_or_else(|| {
                    error(
                        "ARTIFACT_MEMORY_SIZE",
                        "revision cleanup preparation charge overflows",
                    )
                })?;
        let memory = store.load_memory.reserve_generation_guard(bytes)?;
        Ok(Self {
            store,
            key: key.clone(),
            binding: binding.clone(),
            memory,
        })
    }

    fn quarantine(self, reason: &str) -> Result<cognivium_index_api::ArtifactQuarantineReceipt> {
        if reason.trim().is_empty() || reason.len() > 1024 {
            return Err(error("INVALID_QUARANTINE", "bounded reason is required"));
        }
        let source = physical_binding::directory_path(self.store, &self.key, &self.binding)?;
        let claim = crate::generation_lock::GenerationProtection::acquire_prepaid(
            self.store,
            &source,
            FileLockMode::Exclusive,
            self.store.io_context(),
            self.memory,
        )?;
        let index = Digest::blake3(self.key.index_id.as_str().as_bytes());
        let mut unique_reason = blake3::Hasher::new();
        unique_reason.update(reason.as_bytes());
        unique_reason.update(self.binding.encrypted_manifest_digest().value.as_bytes());
        crate::quarantine::move_physical_generation_with_claim(
            self.store,
            &index,
            self.key.generation.0,
            &unique_reason.finalize().to_hex(),
            &source,
            &claim,
        )
    }
}

impl std::fmt::Debug for PreparedEncryptedArtifactReencryptionCandidate<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PreparedEncryptedArtifactReencryptionCandidate")
            .field("source_historical_files", &self.source_historical_files)
            .field(
                "total_files",
                &self.receipt.inner.manifest.body.physical.len(),
            )
            .finish_non_exhaustive()
    }
}

impl<'a> PreparedEncryptedArtifactReencryptionCandidate<'a> {
    pub fn receipt(&self) -> &EncryptedArtifactReencryptionCandidateReceipt {
        &self.receipt
    }

    pub fn source_binding(&self) -> &EncryptedArtifactPhysicalBinding {
        self.receipt.source_binding()
    }

    pub const fn source_historical_files(&self) -> usize {
        self.source_historical_files
    }

    pub fn key_dependency_snapshot(&self) -> EncryptedArtifactKeyDependencySnapshot {
        self.receipt.key_dependency_snapshot()
    }

    pub fn discard(mut self) -> Result<()> {
        self.staging
            .take()
            .expect("reencryption staging candidate")
            .discard()
    }

    /// Publishes the private staging directory as an immutable v2 revision,
    /// then authenticates it through the binding-derived production read path.
    pub fn publish(mut self) -> Result<PreparedEncryptedArtifactReencryption<'a>> {
        if let Some(deadline) = self.deadline {
            deadline.check()?;
        }
        let key = self.receipt.inner.manifest.body.logical.seed.key.clone();
        let cleanup =
            RevisionCleanup::new(&self.store.store, &key, self.receipt.replacement_binding())?;
        let final_path = physical_binding::directory_path(
            &self.store.store,
            &key,
            self.receipt.replacement_binding(),
        )?;
        let staging = self.staging.take().expect("reencryption staging candidate");
        match self.deadline {
            Some(deadline) => staging.install_until(&final_path, deadline)?,
            None => staging.install(&final_path)?,
        }
        let prepared = PreparedEncryptedArtifactReencryption {
            receipt: Some(self.receipt),
            cleanup: Some(cleanup),
        };
        let reopen = match self.deadline {
            Some(deadline) => self.store.open_range_bound_until(
                &key,
                prepared.receipt().replacement_binding(),
                deadline,
            ),
            None => self
                .store
                .open_range_bound(&key, prepared.receipt().replacement_binding()),
        };
        let reopened = match reopen {
            Ok(reopened) => reopened,
            Err(error) => {
                return match prepared.quarantine("post-publish authentication failed") {
                    Ok(_) => Err(error),
                    Err(cleanup) => Err(cleanup),
                };
            }
        };
        if reopened.manifest.body != prepared.receipt().inner.manifest.body.logical
            || reopened.manifest.manifest_digest != *prepared.receipt().logical_manifest_digest()
        {
            drop(reopened);
            return match prepared.quarantine("post-publish logical binding differed") {
                Ok(_) => Err(corrupt(
                    "encrypted reencryption receipt differs after revision reopen",
                )),
                Err(cleanup) => Err(cleanup),
            };
        }
        drop(reopened);
        Ok(prepared)
    }

    #[cfg(test)]
    pub(crate) fn staging_path(&self) -> &Path {
        &self
            .staging
            .as_ref()
            .expect("reencryption staging candidate")
            .path
    }

    #[cfg(test)]
    pub(crate) fn expire_deadline_for_test(&mut self) {
        self.deadline = Some(Deadline::after(std::time::Duration::ZERO));
    }
}

impl PreparedEncryptedArtifactReencryption<'_> {
    pub fn receipt(&self) -> &EncryptedArtifactReencryptionCandidateReceipt {
        self.receipt
            .as_ref()
            .expect("prepared reencryption receipt")
    }

    pub fn begin_catalog_commit(mut self) {
        self.cleanup.take();
        self.receipt.take();
    }

    pub fn quarantine(
        mut self,
        reason: &str,
    ) -> Result<cognivium_index_api::ArtifactQuarantineReceipt> {
        self.receipt.take();
        self.cleanup
            .take()
            .expect("prepared reencryption cleanup")
            .quarantine(reason)
    }
}

impl Drop for PreparedEncryptedArtifactReencryption<'_> {
    fn drop(&mut self) {
        self.receipt.take();
        if let Some(cleanup) = self.cleanup.take() {
            let _ = cleanup.quarantine("reencryption abandoned before Catalog WAL");
        }
    }
}

impl EncryptedArtifactReencryptionCandidateReceipt {
    pub fn source_binding(&self) -> &EncryptedArtifactPhysicalBinding {
        &self.source_binding
    }

    pub fn replacement_binding(&self) -> &EncryptedArtifactPhysicalBinding {
        &self.replacement_binding
    }

    pub fn encrypted_manifest_digest(&self) -> &Digest {
        self.replacement_binding.encrypted_manifest_digest()
    }

    pub fn logical_manifest_digest(&self) -> &Digest {
        self.inner.logical_manifest_digest()
    }

    pub fn total_physical_bytes(&self) -> u64 {
        self.inner.total_physical_bytes()
    }

    pub fn key_dependency_snapshot(&self) -> EncryptedArtifactKeyDependencySnapshot {
        // Candidate construction requires every binding to use the configured
        // active key. Avoid storing or exposing that key again in this guard.
        EncryptedArtifactKeyDependencySnapshot {
            total_files: self.inner.manifest.body.physical.len(),
            historical_files: 0,
        }
    }
}

impl EncryptedLocalArtifactStore {
    /// Rewrites one Catalog-authenticated v1/v2 generation into fully validated
    /// active-key private staging. `None` means the generation already has no
    /// historical-key payload binding. No generation/revision path is made
    /// visible and no Catalog state is changed.
    pub fn prepare_reencryption_candidate(
        &self,
        key: &ArtifactKey,
        source_binding: &EncryptedArtifactPhysicalBinding,
    ) -> Result<Option<PreparedEncryptedArtifactReencryptionCandidate<'_>>> {
        self.prepare_reencryption_candidate_inner(key, source_binding, None)
    }

    /// Prepares one replacement under a caller-owned cumulative work budget.
    /// The complete payload/publish upper bound is charged before staging is
    /// created; the captured absolute deadline is retained through publish.
    pub fn prepare_reencryption_candidate_controlled(
        &self,
        key: &ArtifactKey,
        source_binding: &EncryptedArtifactPhysicalBinding,
        budget: &mut ResourceBudget,
    ) -> Result<Option<PreparedEncryptedArtifactReencryptionCandidate<'_>>> {
        self.prepare_reencryption_candidate_inner(key, source_binding, Some(budget))
    }

    fn prepare_reencryption_candidate_inner(
        &self,
        key: &ArtifactKey,
        source_binding: &EncryptedArtifactPhysicalBinding,
        mut budget: Option<&mut ResourceBudget>,
    ) -> Result<Option<PreparedEncryptedArtifactReencryptionCandidate<'_>>> {
        let deadline = budget.as_ref().map(|budget| budget.deadline());
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        self.store.require_writable()?;
        self.root.validate()?;
        validate_key(key)?;
        let context = self.store.io_context();
        let source_directory = physical_binding::directory_path(&self.store, key, source_binding)?;
        let source_guard = crate::generation_lock::GenerationProtection::acquire(
            &self.store,
            &source_directory,
            FileLockMode::Shared,
            context,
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
        let (source_manifest, _) = self.load_authenticated_manifest(
            &source_directory,
            key,
            source_binding,
            trusted_root,
            context,
            budget.as_deref_mut(),
        )?;
        self.validate_generation_inventory(&source_directory, &source_manifest, context, deadline)?;
        let source_historical_files = source_manifest
            .manifest
            .body
            .physical
            .values()
            .filter(|binding| binding.key_id != self.root.active_key_id)
            .count();
        if source_historical_files == 0 {
            return Ok(None);
        }

        let limits = EncryptedArtifactLimits::for_logical_limits(
            self.store.max_file_bytes,
            self.store.max_generation_bytes,
        )?;
        let logical = &source_manifest.manifest.body.logical;
        let physical_upper =
            encrypted_aggregate_physical_upper(logical.total_bytes, logical.files.len())?;
        if physical_upper > limits.max_physical_generation_bytes {
            return Err(limit(
                "encrypted reencryption physical upper bound exceeds generation limit",
            ));
        }
        let _capacity = capacity::reserve_streaming(
            physical_upper,
            logical.files.len(),
            &self.store.root,
            &self.store.device_io,
            context,
            self.store.capacity_emergency_reserve_bytes,
            &self.store.capacity_counters,
        )?;
        let manifest_memory = self
            .store
            .load_memory
            .reserve_manifest(encrypted_manifest_memory_charge(limits.max_manifest_bytes)?)?;
        if let Some(budget) = budget {
            let file_count = logical.files.len();
            let io_upper = reencryption_remaining_io_upper(
                source_manifest.manifest.body.total_physical_bytes,
                physical_upper,
                limits.max_manifest_bytes,
            )?;
            budget.ensure_candidates(file_count)?;
            budget.ensure_io(io_upper)?;
            budget.consume_candidates(file_count)?;
            budget.consume_io(io_upper)?;
        }
        let staging = match deadline {
            Some(deadline) => staging::OwnedStaging::create_until(&self.store, context, deadline),
            None => staging::OwnedStaging::create(&self.store, context),
        }?;
        let mut rewritten = BTreeMap::new();
        let mut used_object_ids = HashSet::new();
        used_object_ids
            .try_reserve(source_manifest.manifest.body.physical.len())
            .map_err(|_| allocation_failed())?;
        used_object_ids.extend(
            source_manifest
                .manifest
                .body
                .physical
                .values()
                .map(|binding| binding.object_id),
        );
        let mut total_physical_bytes = 0_u64;
        for (name, logical_file) in &logical.files {
            let source_binding = source_manifest
                .manifest
                .body
                .physical
                .get(name)
                .ok_or_else(|| corrupt("encrypted reencryption source binding disappeared"))?;
            if let Some(deadline) = deadline {
                deadline.check()?;
            }
            let target = artifact_io::metadata_with_deadline(
                &self.store.device_io,
                context,
                deadline,
                || {
                    OpenOptions::new()
                        .read(true)
                        .write(true)
                        .create_new(true)
                        .open(staging.path.join(name))
                },
            )?;
            let target = GovernedWriter::new(target, self.store.device_io.clone(), context);
            let target_binding = if source_binding.key_id == self.root.active_key_id {
                copy_active_ciphertext(
                    self,
                    &source_directory.join(name),
                    target,
                    source_binding,
                    context,
                    deadline,
                )?;
                source_binding.clone()
            } else {
                let source = Arc::new(match deadline {
                    Some(deadline) => GovernedArtifactSource::open_until(
                        &source_directory.join(name),
                        source_binding.physical_bytes,
                        self.store.device_io.clone(),
                        context,
                        self.store.range_read_metrics.clone(),
                        deadline,
                    ),
                    None => GovernedArtifactSource::open(
                        &source_directory.join(name),
                        source_binding.physical_bytes,
                        self.store.device_io.clone(),
                        context,
                        self.store.range_read_metrics.clone(),
                    ),
                }?);
                let object_id = unique_object_id(&mut used_object_ids)?;
                let target_identity = ObjectIdentity {
                    database_id: self.root.database_id,
                    security_domain: self.root.security_domain,
                    object_id,
                    generation: key.generation.0,
                    kind: ObjectKind::Index,
                };
                let source_identity = ObjectIdentity {
                    object_id: source_binding.object_id,
                    ..target_identity
                };
                let (target, binding) = reencrypt_immutable_until(
                    source,
                    target,
                    self.provider.as_ref(),
                    ReencryptRequest {
                        source_key_id: &source_binding.key_id,
                        source_identity,
                        source_binding: source_binding.immutable_binding(),
                        target_key_id: &self.root.active_key_id,
                        target_identity,
                        max_logical_bytes: limits.max_logical_file_bytes,
                    },
                    &self.encryption_memory,
                    deadline.unwrap_or_else(Deadline::unbounded),
                )
                .map_err(|error| controlled_encrypted_write_error(deadline, error))?;
                let file: File = target.into_inner();
                artifact_io::metadata_with_deadline(
                    &self.store.device_io,
                    context,
                    deadline,
                    || file.sync_all(),
                )?;
                EncryptedArtifactFileBinding {
                    object_id,
                    generation: key.generation.0,
                    key_id: self.root.active_key_id.clone(),
                    logical_bytes: binding.logical_bytes,
                    logical_digest: binding.logical_digest,
                    physical_bytes: binding.physical_bytes,
                    physical_digest: binding.physical_digest,
                    header_digest: binding.header_digest,
                    terminal_digest: binding.terminal_digest,
                    data_frames: binding.data_frames,
                }
            };
            if target_binding.logical_bytes != logical_file.bytes
                || target_binding.logical_digest
                    != *blake3::Hash::from_hex(&logical_file.digest.value)
                        .map_err(|_| corrupt("encrypted reencryption logical digest is invalid"))?
                        .as_bytes()
                || target_binding.key_id != self.root.active_key_id
            {
                return Err(corrupt(
                    "encrypted reencryption target logical binding differs",
                ));
            }
            total_physical_bytes = total_physical_bytes
                .checked_add(target_binding.physical_bytes)
                .ok_or_else(|| limit("encrypted reencryption physical total overflows"))?;
            rewritten.insert(name.clone(), target_binding);
        }

        let inventory = EncryptedPublicationInventory {
            format_version: REVISION_FORMAT_VERSION,
            logical_files: logical.files.clone(),
            physical: rewritten,
            total_logical_bytes: logical.total_bytes,
            total_physical_bytes,
        };
        let receipt = match deadline {
            Some(deadline) => self.write_staged_manifest_until(
                &staging.path,
                logical.seed.clone(),
                inventory,
                limits,
                manifest_memory,
                context,
                deadline,
            ),
            None => self.write_staged_manifest(
                &staging.path,
                logical.seed.clone(),
                inventory,
                limits,
                manifest_memory,
                context,
            ),
        }?;
        let replacement_binding = EncryptedArtifactPhysicalBinding::new(
            REVISION_FORMAT_VERSION,
            receipt.encrypted_manifest_digest().clone(),
        )?;
        validate_candidate(
            self,
            &staging.path,
            key,
            &replacement_binding,
            limits,
            context,
            deadline,
        )?;
        if receipt.logical_manifest_digest() != source_manifest.logical_manifest_digest() {
            return Err(corrupt(
                "encrypted reencryption changed the logical manifest binding",
            ));
        }
        Ok(Some(PreparedEncryptedArtifactReencryptionCandidate {
            store: self,
            receipt: EncryptedArtifactReencryptionCandidateReceipt {
                inner: receipt,
                source_binding: source_binding.clone(),
                replacement_binding,
            },
            source_historical_files,
            staging: Some(staging),
            deadline,
            _source_guard: source_guard,
        }))
    }
}

fn copy_active_ciphertext(
    store: &EncryptedLocalArtifactStore,
    source_path: &Path,
    mut target: GovernedWriter<File>,
    binding: &EncryptedArtifactFileBinding,
    context: IoContext,
    deadline: Option<Deadline>,
) -> Result<()> {
    let source = match deadline {
        Some(deadline) => GovernedArtifactSource::open_until(
            source_path,
            binding.physical_bytes,
            store.store.device_io.clone(),
            context,
            store.store.range_read_metrics.clone(),
            deadline,
        ),
        None => GovernedArtifactSource::open(
            source_path,
            binding.physical_bytes,
            store.store.device_io.clone(),
            context,
            store.store.range_read_metrics.clone(),
        ),
    }?;
    let chunk = usize::try_from(binding.physical_bytes.min(CHUNK_BYTES as u64))
        .map_err(|_| limit("encrypted reencryption copy length overflows"))?
        .max(1);
    let _memory = store
        .encryption_memory
        .reserve(chunk)
        .map_err(|_| retry("encrypted reencryption copy memory is unavailable"))?;
    let mut buffer = Vec::new();
    buffer
        .try_reserve_exact(chunk)
        .map_err(|_| limit("encrypted reencryption copy allocation failed"))?;
    buffer.resize(chunk, 0);
    let mut hasher = blake3::Hasher::new();
    let mut offset = 0_u64;
    while offset < binding.physical_bytes {
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        let count = usize::try_from((binding.physical_bytes - offset).min(chunk as u64))
            .map_err(|_| limit("encrypted reencryption copy length overflows"))?;
        ArtifactByteSource::read_exact_at(&source, offset, &mut buffer[..count])
            .map_err(crate::io_error)?;
        target
            .write_all(&buffer[..count])
            .map_err(crate::io_error)?;
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        hasher.update(&buffer[..count]);
        offset = offset
            .checked_add(count as u64)
            .ok_or_else(|| limit("encrypted reencryption copy offset overflows"))?;
    }
    if hasher.finalize().as_bytes() != &binding.physical_digest {
        return Err(corrupt(
            "encrypted reencryption active ciphertext digest differs",
        ));
    }
    target.flush().map_err(crate::io_error)?;
    let file = target.into_inner();
    artifact_io::metadata_with_deadline(&store.store.device_io, context, deadline, || {
        file.sync_all()
    })
}

fn validate_candidate(
    store: &EncryptedLocalArtifactStore,
    directory: &Path,
    key: &ArtifactKey,
    binding: &EncryptedArtifactPhysicalBinding,
    limits: EncryptedArtifactLimits,
    context: IoContext,
    deadline: Option<Deadline>,
) -> Result<()> {
    let mut deadline_budget =
        deadline.map(|deadline| ResourceBudget::new(usize::MAX, u64::MAX, deadline));
    let (manifest, _) = store.load_authenticated_manifest(
        directory,
        key,
        binding,
        store.root.active_root(),
        context,
        deadline_budget.as_mut(),
    )?;
    store.validate_generation_inventory(directory, &manifest, context, deadline)?;
    for name in manifest.logical_body().files.keys() {
        let expected = manifest
            .file(name)
            .ok_or_else(|| corrupt("encrypted reencryption target binding disappeared"))?;
        let source = match deadline {
            Some(deadline) => EncryptedArtifactByteSource::open_with_metrics_until(
                &directory.join(name),
                store.store.device_io.clone(),
                context,
                store.store.range_read_metrics.clone(),
                expected,
                store.provider.as_ref(),
                &store.encryption_memory,
                deadline,
            ),
            None => EncryptedArtifactByteSource::open_with_metrics(
                &directory.join(name),
                store.store.device_io.clone(),
                context,
                store.store.range_read_metrics.clone(),
                expected,
                store.provider.as_ref(),
                &store.encryption_memory,
            ),
        }?;
        drop(source);
    }
    if manifest.manifest.body.total_physical_bytes > limits.max_physical_generation_bytes {
        return Err(limit(
            "encrypted reencryption target exceeds physical generation limit",
        ));
    }
    Ok(())
}

fn reencryption_remaining_io_upper(
    source_physical_bytes: u64,
    replacement_physical_upper: u64,
    maximum_manifest_bytes: usize,
) -> Result<u64> {
    let manifest = u64::try_from(maximum_manifest_bytes)
        .map_err(|_| limit("encrypted reencryption manifest work exceeds address space"))?;
    // Historical sources are physically digested and logically preflighted
    // before a third streaming read. Replacements are written once, then both
    // candidate validation and post-publish reopen each perform digest plus
    // logical preflight passes.
    source_physical_bytes
        .checked_mul(3)
        .and_then(|bytes| {
            replacement_physical_upper
                .checked_mul(5)
                .and_then(|replacement| bytes.checked_add(replacement))
        })
        .and_then(|bytes| {
            manifest
                .checked_mul(3)
                .and_then(|manifests| bytes.checked_add(manifests))
        })
        .ok_or_else(|| limit("encrypted reencryption work upper bound overflows"))
}

fn controlled_encrypted_write_error(
    deadline: Option<Deadline>,
    error: std::io::Error,
) -> StableError {
    if let Some(deadline) = deadline
        && let Err(expired) = deadline.check()
    {
        return expired;
    }
    encrypted_write_error(error)
}

fn unique_object_id(used: &mut HashSet<[u8; 16]>) -> Result<[u8; 16]> {
    for _ in 0..32 {
        let object_id = Uuid::now_v7().into_bytes();
        if object_id != [0; 16] && used.insert(object_id) {
            return Ok(object_id);
        }
    }
    Err(corrupt(
        "encrypted reencryption object identity is unavailable",
    ))
}

fn retry(message: &'static str) -> StableError {
    StableError {
        code: "ARTIFACT_ENCRYPTION_RETRY".into(),
        message: message.into(),
        retryable: true,
    }
}
