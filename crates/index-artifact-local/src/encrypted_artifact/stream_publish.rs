//! Sequential producer output encrypted directly into immutable staging files.

use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{ErrorKind, Write},
    path::Path,
};

use cognivium_resource_governor::{IoContext, stream_io::GovernedWriter};

use super::*;

struct EncryptedStreamingBuildSink<'a> {
    store: &'a EncryptedLocalArtifactStore,
    directory: &'a Path,
    context: IoContext,
    generation: u64,
    limits: EncryptedArtifactLimits,
    maximum_total_bytes: u64,
    maximum_physical_total_bytes: u64,
    maximum_file_count: usize,
    declared_total_bytes: u64,
    total_logical_bytes: u64,
    total_physical_bytes: u64,
    logical_files: BTreeMap<String, ArtifactFile>,
    physical: BTreeMap<String, EncryptedArtifactFileBinding>,
}

impl ArtifactBuildSink for EncryptedStreamingBuildSink<'_> {
    fn write_file(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        validate_filename(name)?;
        if self.logical_files.contains_key(name)
            || self.logical_files.len() == self.maximum_file_count
        {
            return Err(error(
                "INVALID_ARTIFACT",
                "encrypted streaming file count or identity is invalid",
            ));
        }
        let maximum = emitter.maximum_bytes();
        self.declared_total_bytes = self
            .declared_total_bytes
            .checked_add(maximum)
            .ok_or_else(|| limit("encrypted streaming declared byte count overflows"))?;
        if maximum > self.limits.max_logical_file_bytes
            || self.declared_total_bytes > self.maximum_total_bytes
        {
            return Err(limit(
                "encrypted streaming declared bytes exceed publication limits",
            ));
        }
        let object_id = Uuid::now_v7().into_bytes();
        if object_id == [0; 16] {
            return Err(corrupt("encrypted artifact object ID is invalid"));
        }
        let identity = ObjectIdentity {
            database_id: self.store.root.database_id,
            security_domain: self.store.root.security_domain,
            object_id,
            generation: self.generation,
            kind: ObjectKind::Index,
        };
        let file = artifact_io::metadata(&self.store.store.device_io, self.context, || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(self.directory.join(name))
        })?;
        let governed = GovernedWriter::new(file, self.store.store.device_io.clone(), self.context);
        let mut encrypted = cognivium_envelope_immutable::EncryptedSink::new(
            governed,
            self.store.provider.as_ref(),
            &self.store.root.active_key_id,
            identity,
            maximum,
            &self.store.encryption_memory,
        )
        .map_err(encrypted_write_error)?;
        emitter.emit(&mut encrypted)?;
        encrypted.flush().map_err(encrypted_write_error)?;
        let (governed, binding) = encrypted.finish().map_err(encrypted_write_error)?;
        self.total_logical_bytes = self
            .total_logical_bytes
            .checked_add(binding.logical_bytes)
            .ok_or_else(|| limit("encrypted streaming logical byte count overflows"))?;
        self.total_physical_bytes = self
            .total_physical_bytes
            .checked_add(binding.physical_bytes)
            .ok_or_else(|| limit("encrypted streaming physical byte count overflows"))?;
        if self.total_logical_bytes > self.maximum_total_bytes
            || self.total_physical_bytes > self.maximum_physical_total_bytes
            || self.total_physical_bytes > self.limits.max_physical_generation_bytes
        {
            return Err(limit(
                "encrypted streaming output exceeds publication limits",
            ));
        }
        let file: File = governed.into_inner();
        #[cfg(any(test, feature = "fault-injection"))]
        self.store
            .store
            .maybe_fail(crate::PublishFailurePoint::FileSync)?;
        artifact_io::metadata(&self.store.store.device_io, self.context, || {
            file.sync_all()
        })?;
        let logical = ArtifactFile {
            bytes: binding.logical_bytes,
            digest: Digest::from_blake3_bytes(binding.logical_digest),
        };
        self.logical_files.insert(name.to_owned(), logical.clone());
        self.physical.insert(
            name.to_owned(),
            EncryptedArtifactFileBinding {
                object_id,
                generation: self.generation,
                key_id: self.store.root.active_key_id.clone(),
                logical_bytes: binding.logical_bytes,
                logical_digest: binding.logical_digest,
                physical_bytes: binding.physical_bytes,
                physical_digest: binding.physical_digest,
                header_digest: binding.header_digest,
                terminal_digest: binding.terminal_digest,
                data_frames: binding.data_frames,
            },
        );
        Ok(logical)
    }
}

impl EncryptedLocalArtifactStore {
    pub fn publish_streaming(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactSetProducer>,
    ) -> Result<EncryptedArtifactPublicationReceipt> {
        self.store.require_writable()?;
        self.root.validate()?;
        crate::bound_manifest::ManifestBinding::Seed(&seed).validate()?;
        let file_count = producer.file_count();
        let producer_maximum = producer.maximum_total_bytes();
        if file_count == 0
            || file_count > MAX_ARTIFACT_FILES
            || producer_maximum == 0
            || producer_maximum > self.store.max_generation_bytes
        {
            return Err(limit("encrypted streaming producer limits are invalid"));
        }
        let limits = EncryptedArtifactLimits::for_logical_limits(
            self.store.max_file_bytes,
            self.store.max_generation_bytes,
        )?;
        let final_path = self.store.generation_path(&seed.key)?;
        let context = self.store.io_context();
        let final_entry =
            artifact_io::metadata(
                &self.store.device_io,
                context,
                || match fs::symlink_metadata(&final_path) {
                    Ok(metadata) => Ok(Some(metadata)),
                    Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
                    Err(error) => Err(error),
                },
            )?;
        if final_entry.is_some() {
            return Err(error(
                "ARTIFACT_EXISTS",
                "published artifact generation is immutable",
            ));
        }
        let manifest_memory = self
            .store
            .load_memory
            .reserve_manifest(encrypted_manifest_memory_charge(limits.max_manifest_bytes)?)?;
        let physical_upper = encrypted_aggregate_physical_upper(producer_maximum, file_count)?;
        if physical_upper > limits.max_physical_generation_bytes {
            return Err(limit(
                "encrypted streaming physical upper bound exceeds generation limit",
            ));
        }
        let _capacity = capacity::reserve_streaming(
            physical_upper,
            file_count,
            &self.store.root,
            &self.store.device_io,
            context,
            self.store.capacity_emergency_reserve_bytes,
            &self.store.capacity_counters,
        )?;
        let staging = staging::OwnedStaging::create(&self.store, context)?;
        let mut sink = EncryptedStreamingBuildSink {
            store: self,
            directory: &staging.path,
            context,
            generation: seed.key.generation.0,
            limits,
            maximum_total_bytes: producer_maximum,
            maximum_physical_total_bytes: physical_upper,
            maximum_file_count: file_count,
            declared_total_bytes: 0,
            total_logical_bytes: 0,
            total_physical_bytes: 0,
            logical_files: BTreeMap::new(),
            physical: BTreeMap::new(),
        };
        producer.produce(&mut sink)?;
        if sink.logical_files.len() != file_count || sink.physical.len() != file_count {
            return Err(error(
                "INVALID_ARTIFACT",
                "encrypted streaming producer emitted a different file set than declared",
            ));
        }
        let inventory = EncryptedPublicationInventory {
            format_version: LEGACY_FORMAT_VERSION,
            logical_files: sink.logical_files,
            physical: sink.physical,
            total_logical_bytes: sink.total_logical_bytes,
            total_physical_bytes: sink.total_physical_bytes,
        };
        self.finish_publication(staging, seed, inventory, limits, manifest_memory, context)
    }

    pub fn publish_streaming_for_catalog(
        &self,
        seed: cognivium_index_api::ArtifactManifestSeed,
        producer: Box<dyn ArtifactSetProducer>,
    ) -> Result<PreparedEncryptedArtifactPublication<'_>> {
        let key = seed.key.clone();
        self.prepare_publication_for_catalog(&key, || self.publish_streaming(seed, producer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_physical_upper_covers_boundary_distributions() {
        let shapes: &[&[u64]] = &[
            &[0],
            &[1],
            &[0, 0],
            &[1, 0],
            &[CHUNK_BYTES as u64, 1],
            &[CHUNK_BYTES as u64 + 1, CHUNK_BYTES as u64 - 1],
            &[CHUNK_BYTES as u64 + 1, CHUNK_BYTES as u64 + 1, 0],
            &[17, 29, 41, 53, 67, 79, 83],
        ];
        for lengths in shapes {
            let logical = lengths.iter().copied().sum();
            let actual: u64 = lengths
                .iter()
                .map(|length| maximum_physical_bytes(*length).unwrap())
                .sum();
            assert!(
                actual <= encrypted_aggregate_physical_upper(logical, lengths.len()).unwrap(),
                "shape {lengths:?}"
            );
        }
    }
}
