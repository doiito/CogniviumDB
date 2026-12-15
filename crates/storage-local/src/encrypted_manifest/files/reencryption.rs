//! One bounded Storage v7 key-rotation publication.
mod identity;

use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_resource_governor::current_io_context;

use super::{EncryptedManifestFiles, FaultPoint, logical_files};
use crate::StorageKeyDependencySnapshot;
use crate::encrypted_manifest::{EncryptedManifest, immutable_writer};
use crate::manifest::FileBinding;
use crate::read_view::FileReadView;
use crate::{metadata_io, publisher};
use immutable_writer::{PreparedDataOutput, PreparedDataOutputs};

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "One linear preparation keeps its paid authority inline without another allocation"
)]
pub(crate) enum ReencryptionPreparation {
    Complete {
        generation: u64,
    },
    Publish {
        manifest: EncryptedManifest,
        file_reencrypted: bool,
        remaining_historical_files: usize,
        retirement: super::RetirementAdmission,
        data: Option<(usize, PreparedDataOutput)>,
    },
}

#[derive(Debug)]
pub(crate) struct ReencryptedStoragePublication {
    pub manifest: EncryptedManifest,
    pub file_view: Arc<FileReadView>,
    pub file_reencrypted: bool,
    pub remaining_historical_files: usize,
}

impl EncryptedManifestFiles<'_> {
    pub(crate) fn key_dependency_snapshot(
        &self,
        manifest: &EncryptedManifest,
    ) -> Result<StorageKeyDependencySnapshot> {
        let control_uses_historical_key =
            self.current_head_for(manifest)?.key_id != self.root.active_key_id;
        let historical_files = manifest
            .physical
            .iter()
            .filter(|binding| binding.key_id != self.root.active_key_id)
            .count();
        let (historical_version_owners, version_owner_epoch) =
            self.physical_metrics.key_owners.snapshot()?;
        Ok(StorageKeyDependencySnapshot {
            generation: manifest.generation,
            historical_files,
            control_uses_historical_key,
            historical_version_owners,
            version_owner_epoch,
        })
    }

    pub(crate) fn prepare_next_reencryption(
        &mut self,
        previous: &EncryptedManifest,
    ) -> Result<ReencryptionPreparation> {
        let dependencies = self.key_dependency_snapshot(previous)?;
        let control_uses_historical_key = dependencies.control_uses_historical_key;
        let candidate = previous
            .physical
            .iter()
            .position(|binding| binding.key_id != self.root.active_key_id);
        let historical_files = dependencies.historical_files;
        let Some(index) = candidate else {
            if !control_uses_historical_key {
                return Ok(ReencryptionPreparation::Complete {
                    generation: previous.generation,
                });
            }
            let mut next = previous.clone();
            advance_generation(&mut next)?;
            return Ok(ReencryptionPreparation::Publish {
                manifest: next,
                file_reencrypted: false,
                remaining_historical_files: 0,
                retirement: self.admit_retirement(
                    previous,
                    std::iter::empty(),
                    previous.physical.len(),
                )?,
                data: None,
            });
        };

        let retirement =
            self.admit_retirement(previous, index..index + 1, previous.physical.len())?;
        let source_physical = previous.physical.get(index).ok_or_else(corrupt)?.clone();
        let source_logical = logical_files(previous)
            .nth(index)
            .ok_or_else(corrupt)?
            .clone();
        let mut next = previous.clone();
        advance_generation(&mut next)?;
        retirement.apply_catalog(&mut next);
        let control_pair = self.admit_staged_output(source_logical.role)?;
        let target_ordinal = self.available_ordinal(previous, source_physical.generation)?;
        let target_object_id = identity::unique_object_id(previous)?;
        self.reclaim_ready = false;
        let output = immutable_writer::reencrypt_file(
            immutable_writer::EncryptedStageContext {
                database_dir: &self.database_dir,
                config: self.config,
                governor: self.governor,
                memory: self.memory,
                provider: self.provider,
                root: self.root,
                physical_metrics: &self.physical_metrics,
            },
            immutable_writer::StorageReencryptRequest {
                source_path: &self.directory.join(&source_logical.name),
                source_key_id: &source_physical.key_id,
                source_identity: source_physical.expected_identity(
                    self.root.database_id,
                    self.root.security_domain,
                    source_logical.role,
                ),
                source_binding: source_physical.immutable_binding(),
                target_object_id,
                target_ordinal,
                role: source_logical.role,
            },
            control_pair,
        )?;
        if output.binding.logical_bytes != source_physical.logical_bytes
            || output.binding.logical_digest != source_physical.logical_digest
            || output.binding.generation != source_physical.generation
            || output.binding.key_id != self.root.active_key_id
        {
            return Err(corrupt());
        }
        let logical = logical_file_mut(&mut next, index)?;
        logical.file_id.clone_from(&output.binding.file_id);
        logical.name = output.name;
        next.physical[index] = output.binding;
        Ok(ReencryptionPreparation::Publish {
            manifest: next,
            file_reencrypted: true,
            remaining_historical_files: historical_files.checked_sub(1).ok_or_else(corrupt)?,
            retirement,
            data: Some((index, output.data)),
        })
    }

    pub(crate) fn publish_prepared_reencryption(
        &mut self,
        previous: &EncryptedManifest,
        prepared: ReencryptionPreparation,
    ) -> Result<ReencryptedStoragePublication> {
        self.publish_prepared_reencryption_with_hook(previous, prepared, &|_| Ok(()))
    }

    pub(super) fn publish_prepared_reencryption_with_hook(
        &mut self,
        previous: &EncryptedManifest,
        prepared: ReencryptionPreparation,
        hook: &dyn Fn(FaultPoint) -> Result<()>,
    ) -> Result<ReencryptedStoragePublication> {
        let ReencryptionPreparation::Publish {
            manifest,
            file_reencrypted,
            remaining_historical_files,
            retirement,
            data,
        } = prepared
        else {
            return Err(corrupt());
        };
        self.current_head_for(previous)?;
        let outputs = data
            .as_ref()
            .map_or_else(PreparedDataOutputs::default, |(index, proof)| {
                PreparedDataOutputs::single(*index, proof)
            });
        let control = self.prepare_control_with_data_outputs(
            Some(previous),
            &manifest,
            None,
            retirement,
            outputs,
        )?;
        self.publish_prepared_control(control, hook)?;
        let file_view = self.current_view.as_ref().ok_or_else(corrupt)?.clone();
        Ok(ReencryptedStoragePublication {
            manifest,
            file_view,
            file_reencrypted,
            remaining_historical_files,
        })
    }

    fn available_ordinal(&self, manifest: &EncryptedManifest, generation: u64) -> Result<usize> {
        let context = current_io_context();
        let reserved = identity::ReservedOrdinals::new(manifest, generation)?;
        for ordinal in (0..identity::ORDINAL_COUNT).rev() {
            if reserved.contains(ordinal) {
                continue;
            }
            let base = self
                .directory
                .join(format!("{}.enc", publisher::base_name(generation, ordinal)));
            let run = self
                .directory
                .join(format!("{}.enc", publisher::run_name(generation, ordinal)));
            if metadata_io::optional_symlink_metadata(&base, self.governor, context)?.is_none()
                && metadata_io::optional_symlink_metadata(&run, self.governor, context)?.is_none()
            {
                return Ok(ordinal);
            }
        }
        Err(StableError {
            code: "STORAGE_BACKPRESSURE".into(),
            message: "encrypted Storage reencryption identity space is exhausted".into(),
            retryable: true,
        })
    }
}

fn advance_generation(manifest: &mut EncryptedManifest) -> Result<()> {
    let generation = manifest.generation.checked_add(1).ok_or_else(limit)?;
    manifest.generation = generation;
    manifest.logical.generation = generation;
    Ok(())
}

fn logical_file_mut(manifest: &mut EncryptedManifest, index: usize) -> Result<&mut FileBinding> {
    let bases = manifest.logical.bases.len();
    if index < bases {
        return manifest
            .logical
            .bases
            .get_mut(index)
            .map(|base| &mut base.file)
            .ok_or_else(corrupt);
    }
    manifest
        .logical
        .runs
        .get_mut(index.checked_sub(bases).ok_or_else(corrupt)?)
        .map(|run| &mut run.file)
        .ok_or_else(corrupt)
}

fn corrupt() -> StableError {
    StableError::new(
        "STORAGE_CORRUPT",
        "encrypted Storage reencryption state is invalid",
    )
}

fn limit() -> StableError {
    StableError::new(
        "STORAGE_LIMIT",
        "encrypted Storage reencryption generation is exhausted",
    )
}
