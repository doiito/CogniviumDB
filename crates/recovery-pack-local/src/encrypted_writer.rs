//! Staged ciphertext-only recovery-pack publication. The returned descriptor
//! is not authoritative until an authenticated WAL anchor publishes it.

use std::{
    fs::{self, OpenOptions},
    io::{self, ErrorKind, Write},
    path::{Path, PathBuf},
};

use crate::{
    EncryptedPackDescriptor, PackDescriptor, RecoveryPackCodecUsage, RecoveryPackConfig,
    RecoveryPackResources,
    capacity::{CapacityWriter, reserve_namespace},
    encrypted_descriptor::valid_key_id,
    files,
    format::{self, FileHeader},
    model::Hooks,
    writer::{
        BodyWriter, codec_error, compression_codec, compression_probe_error, maximum_decoded,
    },
};
use cognivium_common::{
    Digest, Result, SharedMemoryBudget, StableError, stream_io::DigestingWriter,
};
use cognivium_envelope_crypto::{KeyProvider, ObjectIdentity, ObjectKind};
use cognivium_envelope_immutable::EncryptedSink;
use cognivium_page_codec::PageCodecEncoderPool;

/// Supplied by an independently verified database root and WAL retention plan.
pub struct EncryptedPackWriteContext<'a> {
    pub provider: &'a dyn KeyProvider,
    pub active_key_id: &'a str,
    pub database_id: [u8; 16],
    pub security_domain: [u8; 16],
    pub generation: u64,
    pub memory: &'a SharedMemoryBudget,
}

impl std::fmt::Debug for EncryptedPackWriteContext<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedPackWriteContext")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub struct PublishedEncryptedPack {
    pub path: PathBuf,
    pub descriptor: EncryptedPackDescriptor,
    pub codec_usage: RecoveryPackCodecUsage,
    physical_source: crate::EncryptedPackPhysicalSource,
}

impl PublishedEncryptedPack {
    /// The original already-readable publication File, without a namespace open.
    pub fn physical_source(&self) -> &crate::EncryptedPackPhysicalSource {
        &self.physical_source
    }

    /// Transfer the original File to its coordinator; no FD or metadata clone.
    pub fn into_source_and_descriptor(
        self,
    ) -> (crate::EncryptedPackPhysicalSource, EncryptedPackDescriptor) {
        (self.physical_source, self.descriptor)
    }
}

pub fn publish_encrypted_with_resources(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    resources: RecoveryPackResources<'_>,
    trusted: EncryptedPackWriteContext<'_>,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
) -> Result<PublishedEncryptedPack> {
    let io = resources.io();
    io.check_deadline()?;
    config.validate()?;
    if last_commit_seq > config.max_records
        || trusted.generation == 0
        || trusted.database_id == [0; 16]
        || !valid_key_id(trusted.active_key_id)
    {
        return Err(format::limit(
            "encrypted recovery pack input exceeds supported bounds",
        ));
    }
    let mut encoders = PageCodecEncoderPool::with_runtime(resources.page_codecs.clone());
    if let Some((_, key)) = compression_codec(config.compression) {
        resources
            .page_codecs
            .compression_probes()
            .require(config.compression_probe)
            .map_err(compression_probe_error)?;
        encoders
            .prepare(key, maximum_decoded(config))
            .map_err(codec_error)?;
    }
    let parent = directory
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    crate::namespace::ensure_directory(parent, io)?;
    let namespace_capacity = reserve_namespace(
        parent,
        config.capacity_emergency_reserve_bytes,
        io,
        resources.capacity_counters,
    )?;
    files::prepare_encrypted(directory, config, io).and_then(|(inventory, _)| {
        io.check_deadline()?;
        publish_at_id(
            directory,
            config,
            last_commit_seq,
            resources,
            trusted,
            producer,
            encoders,
            namespace_capacity.allocation_unit_bytes(),
            inventory.next_id,
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn publish_at_id(
    directory: &Path,
    config: &RecoveryPackConfig,
    last_commit_seq: u64,
    resources: RecoveryPackResources<'_>,
    trusted: EncryptedPackWriteContext<'_>,
    producer: impl FnOnce(&mut dyn FnMut(u64, &[u8]) -> Result<()>) -> Result<()>,
    encoders: PageCodecEncoderPool,
    allocation_unit_bytes: u64,
    id: u64,
) -> Result<PublishedEncryptedPack> {
    let io = resources.io();
    io.check_deadline()?;
    let mut object_id = [0u8; 16];
    getrandom::fill(&mut object_id)
        .map_err(|_| StableError::new("RECOVERY_PACK_RANDOM", "object ID unavailable"))?;
    if object_id == [0; 16] {
        return Err(format::corrupt("encrypted recovery pack object ID is zero"));
    }
    let identity = ObjectIdentity {
        database_id: trusted.database_id,
        security_domain: trusted.security_domain,
        object_id,
        generation: trusted.generation,
        kind: ObjectKind::RecoveryPack,
    };
    let logical_name = files::pack_name(id);
    let file_name = files::encrypted_pack_name(id);
    let final_path = directory.join(&file_name);
    let temporary = directory.join(files::temporary_name(id));
    let mut file = io.metadata(|| {
        OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&temporary)
    })?;
    let governed = io.writer(&mut file);
    let capacity = CapacityWriter::new(
        governed,
        directory,
        io,
        config.capacity_emergency_reserve_bytes,
        allocation_unit_bytes,
        resources.capacity_counters,
    );
    io.check_deadline()?;
    let sink = EncryptedSink::new(
        capacity,
        trusted.provider,
        trusted.active_key_id,
        identity,
        config.max_file_bytes,
        trusted.memory,
    )
    .map_err(encryption_io_error)?;
    io.check_deadline()?;
    let mut digesting = DigestingWriter::new(sink);
    digesting
        .write_all(&format::file_header(FileHeader {
            page_target: config.page_decoded_bytes as u32,
            first_seq: u64::from(last_commit_seq > 0),
            last_seq: last_commit_seq,
            records: last_commit_seq,
        }))
        .map_err(encryption_io_error)?;
    let hooks = Hooks::default();
    let mut writer = BodyWriter::new(config, &mut digesting, &hooks, encoders)?;
    producer(&mut |seq, payload| writer.push(seq, payload))?;
    writer.finish(last_commit_seq)?;
    let summary = writer.summary;
    digesting.flush().map_err(encryption_io_error)?;
    let (sink, logical_digest, logical_bytes) = digesting.finish();
    if logical_bytes > config.max_file_bytes {
        return Err(format::limit("recovery pack exceeds file byte capacity"));
    }
    let (capacity, binding) = sink.finish().map_err(encryption_io_error)?;
    drop(capacity);
    if binding.logical_bytes != logical_bytes || binding.logical_digest != logical_digest {
        return Err(format::corrupt(
            "encrypted recovery pack logical digest differs",
        ));
    }
    io.metadata(|| file.sync_all())
        .map_err(format::governed_io_error)?;
    io.metadata_result(|| {
        fs::hard_link(&temporary, &final_path).map_err(|error| {
            if error.kind() == ErrorKind::AlreadyExists {
                StableError::new(
                    "RECOVERY_PACK_CONFLICT",
                    "immutable encrypted recovery pack already exists",
                )
            } else {
                format::io_error(error)
            }
        })
    })?;
    io.metadata(|| fs::remove_file(&temporary))
        .map_err(format::governed_io_error)?;
    files::sync_directory(directory, io)?;
    let logical = PackDescriptor {
        format_version: format::FORMAT_VERSION,
        file_name: logical_name,
        bytes: logical_bytes,
        digest: Digest::from_blake3_bytes(logical_digest),
        first_commit_seq: u64::from(last_commit_seq > 0),
        last_commit_seq,
        record_count: last_commit_seq,
        page_decoded_bytes: config.page_decoded_bytes,
        page_count: summary.pages,
        raw_pages: summary.raw_pages,
        compressed_pages: summary.compressed_pages,
        compression: config.compression,
    };
    let descriptor = EncryptedPackDescriptor {
        format_version: crate::encrypted_descriptor::ENCRYPTED_PACK_DESCRIPTOR_VERSION,
        file_name,
        logical,
        database_id: trusted.database_id,
        security_domain: trusted.security_domain,
        object_id,
        generation: trusted.generation,
        key_id: trusted.active_key_id.into(),
        logical_bytes,
        logical_digest,
        physical_bytes: binding.physical_bytes,
        physical_digest: binding.physical_digest,
        header_digest: binding.header_digest,
        terminal_digest: binding.terminal_digest,
        data_frames: binding.data_frames,
    };
    let physical_source = crate::EncryptedPackPhysicalSource::new(file, &descriptor)?;
    Ok(PublishedEncryptedPack {
        path: final_path,
        descriptor,
        codec_usage: summary.codec_usage,
        physical_source,
    })
}

fn encryption_io_error(error: io::Error) -> StableError {
    if error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StableError>())
        .is_some()
    {
        return format::io_error(error);
    }
    match error.kind() {
        ErrorKind::WouldBlock => StableError {
            code: "RECOVERY_PACK_ENCRYPTION_RETRY".into(),
            message: "encrypted recovery pack is temporarily unavailable".into(),
            retryable: true,
        },
        ErrorKind::PermissionDenied => StableError::new(
            "RECOVERY_PACK_KEY_DENIED",
            "encrypted recovery pack key access was denied",
        ),
        ErrorKind::InvalidData => format::corrupt("encrypted recovery pack is invalid"),
        _ => format::io_error(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use cognivium_envelope_crypto::{GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError};
    use cognivium_envelope_immutable::EncryptedReader;
    use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
    use zeroize::Zeroizing;

    #[cfg(target_os = "linux")]
    mod source_ownership;

    const KEY_ID: &str = "arn:aws:kms:local:key/recovery-pack-test";
    const DATABASE_ID: [u8; 16] = [41; 16];
    const DOMAIN: [u8; 16] = [42; 16];
    const MARKER: &[u8] = b"recovery-pack-private-record-marker";

    struct Provider {
        generated: AtomicUsize,
        decrypted: AtomicUsize,
        unavailable: bool,
    }

    struct ExpiringGenerateProvider {
        deadline: cognivium_common::Deadline,
        generated: AtomicUsize,
    }

    impl KeyProvider for Provider {
        fn generate_data_key(
            &self,
            key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(key_id, KEY_ID);
            assert_eq!(&context[8..24], &DATABASE_ID);
            assert_eq!(&context[24..40], &DOMAIN);
            self.generated.fetch_add(1, Ordering::Relaxed);
            if self.unavailable {
                return Err(KeyProviderError::Unavailable);
            }
            GeneratedDataKey::new(KEY_ID.into(), vec![7; 32], Zeroizing::new([9; 32]))
        }

        fn decrypt_data_key(
            &self,
            key_id: &str,
            wrapped: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            assert_eq!(key_id, KEY_ID);
            assert_eq!(wrapped, &[7; 32]);
            assert_eq!(&context[8..24], &DATABASE_ID);
            self.decrypted.fetch_add(1, Ordering::Relaxed);
            Ok(Zeroizing::new([9; 32]))
        }
    }

    impl KeyProvider for ExpiringGenerateProvider {
        fn generate_data_key(
            &self,
            key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(key_id, KEY_ID);
            assert_eq!(&context[8..24], &DATABASE_ID);
            self.generated.fetch_add(1, Ordering::Relaxed);
            while self.deadline.check().is_ok() {
                std::thread::yield_now();
            }
            GeneratedDataKey::new(KEY_ID.into(), vec![7; 32], Zeroizing::new([9; 32]))
        }

        fn decrypt_data_key(
            &self,
            _key_id: &str,
            _wrapped: &[u8],
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            unreachable!("publication must not decrypt a data key")
        }
    }

    fn context<'a>(
        provider: &'a Provider,
        memory: &'a SharedMemoryBudget,
    ) -> EncryptedPackWriteContext<'a> {
        EncryptedPackWriteContext {
            provider,
            active_key_id: KEY_ID,
            database_id: DATABASE_ID,
            security_domain: DOMAIN,
            generation: 7,
            memory,
        }
    }

    #[test]
    fn expired_deadline_rejects_before_namespace_or_kms_access() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let directory = root.path().join("recovery-encrypted");
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = crate::default_codec_runtime();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let provider = Provider {
            generated: AtomicUsize::new(0),
            decrypted: AtomicUsize::new(0),
            unavailable: false,
        };

        let error = publish_encrypted_with_resources(
            &directory,
            &RecoveryPackConfig::default(),
            1,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs)
                .with_deadline(cognivium_common::Deadline::after(Duration::ZERO)),
            context(&provider, &memory),
            |sink| sink(1, MARKER),
        )
        .unwrap_err();

        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert_eq!(provider.generated.load(Ordering::Relaxed), 0);
        assert!(!directory.exists());
    }

    #[test]
    fn late_kms_success_cannot_renew_publication_deadline() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let directory = root.path().join("recovery-encrypted");
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = crate::default_codec_runtime();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        // Leave enough time to reach the deliberately blocking KMS provider
        // even when the workspace gate is also running process-fault tests.
        // The provider still returns only after this same absolute deadline,
        // so the assertion continues to prove that KMS success cannot renew it.
        let deadline = cognivium_common::Deadline::after(Duration::from_secs(2));
        let provider = ExpiringGenerateProvider {
            deadline,
            generated: AtomicUsize::new(0),
        };
        let mut consumed = false;

        let error = publish_encrypted_with_resources(
            &directory,
            &RecoveryPackConfig::default(),
            1,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs)
                .with_deadline(deadline),
            EncryptedPackWriteContext {
                provider: &provider,
                active_key_id: KEY_ID,
                database_id: DATABASE_ID,
                security_domain: DOMAIN,
                generation: 7,
                memory: &memory,
            },
            |_| {
                consumed = true;
                Ok(())
            },
        )
        .unwrap_err();

        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert_eq!(provider.generated.load(Ordering::Relaxed), 1);
        assert!(!consumed);
        assert!(fs::read_dir(&directory).unwrap().all(|entry| {
            files::parse_encrypted_pack_name(&entry.unwrap().file_name().to_string_lossy())
                .is_none()
        }));
    }

    #[test]
    fn publishes_ciphertext_only_and_validated_binding_reopens() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let directory = root.path().join("recovery-encrypted");
        let config = RecoveryPackConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = crate::default_codec_runtime();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let provider = Provider {
            generated: AtomicUsize::new(0),
            decrypted: AtomicUsize::new(0),
            unavailable: false,
        };
        let published = publish_encrypted_with_resources(
            &directory,
            &config,
            1,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            context(&provider, &memory),
            |sink| sink(1, MARKER),
        )
        .unwrap();
        let physical = fs::read(&published.path).unwrap();
        assert_eq!(physical.len() as u64, published.descriptor.physical_bytes);
        assert!(!physical.windows(MARKER.len()).any(|part| part == MARKER));
        assert_eq!(provider.generated.load(Ordering::Relaxed), 1);
        assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
        let validated = published
            .descriptor
            .validate(
                &config,
                crate::EncryptedPackReadExpectation {
                    database_id: DATABASE_ID,
                    security_domain: DOMAIN,
                    generation: 7,
                    allowed_key_ids: &[KEY_ID],
                },
            )
            .unwrap();
        let reader = EncryptedReader::open(
            File::open(&published.path).unwrap(),
            &provider,
            validated.key_id,
            validated.identity,
            validated.binding,
            config.max_file_bytes,
            &memory,
        )
        .unwrap();
        let mut logical = vec![0; validated.binding.logical_bytes as usize];
        reader.read_exact_at(0, &mut logical).unwrap();
        let header: [u8; format::FILE_HEADER_BYTES] =
            logical[..format::FILE_HEADER_BYTES].try_into().unwrap();
        let parsed = format::parse_file(&header).unwrap();
        assert_eq!(parsed.records, 1);
        let page_start = format::FILE_HEADER_BYTES;
        let page_end = page_start + format::PAGE_HEADER_BYTES;
        let page: [u8; format::PAGE_HEADER_BYTES] =
            logical[page_start..page_end].try_into().unwrap();
        let parsed = format::parse_page(&page).unwrap();
        assert_eq!(parsed.records, 1);
        let (seq, length, _) = format::record_header(&logical[page_end..]).unwrap();
        assert_eq!((seq, length), (1, MARKER.len()));
        assert_eq!(&logical[page_end + format::RECORD_HEADER_BYTES..], MARKER);
        assert_eq!(provider.decrypted.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn unavailable_key_and_producer_failure_publish_no_pack() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let directory = root.path().join("recovery-encrypted");
        let config = RecoveryPackConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = crate::default_codec_runtime();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let unavailable = Provider {
            generated: AtomicUsize::new(0),
            decrypted: AtomicUsize::new(0),
            unavailable: true,
        };
        let mut consumed = false;
        let error = publish_encrypted_with_resources(
            &directory,
            &config,
            1,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            context(&unavailable, &memory),
            |_| {
                consumed = true;
                Ok(())
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "RECOVERY_PACK_ENCRYPTION_RETRY");
        assert!(error.retryable);
        assert!(!consumed);
        assert!(!directory.join(files::encrypted_pack_name(1)).exists());

        let provider = Provider {
            generated: AtomicUsize::new(0),
            decrypted: AtomicUsize::new(0),
            unavailable: false,
        };
        let error = publish_encrypted_with_resources(
            &directory,
            &config,
            1,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            context(&provider, &memory),
            |sink| {
                sink(1, MARKER)?;
                Err(StableError::new("TEST_PRODUCER", "stop"))
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "TEST_PRODUCER");
        assert!(!directory.join(files::encrypted_pack_name(1)).exists());
        for entry in fs::read_dir(&directory).unwrap() {
            let bytes = fs::read(entry.unwrap().path()).unwrap();
            assert!(!bytes.windows(MARKER.len()).any(|part| part == MARKER));
        }
    }

    #[test]
    fn empty_and_compressed_packs_use_distinct_ciphertext_objects() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let directory = root.path().join("recovery-encrypted");
        let config = RecoveryPackConfig {
            compression: crate::PackCompression::AdaptiveZstdLevel1,
            ..RecoveryPackConfig::default()
        };
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = crate::default_codec_runtime();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let provider = Provider {
            generated: AtomicUsize::new(0),
            decrypted: AtomicUsize::new(0),
            unavailable: false,
        };
        let empty = publish_encrypted_with_resources(
            &directory,
            &config,
            0,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            context(&provider, &memory),
            |_| Ok(()),
        )
        .unwrap();
        assert_eq!(empty.descriptor.logical.record_count, 0);
        assert_eq!(empty.descriptor.logical.page_count, 0);
        let first = vec![b'x'; 4095];
        let second = "边界与转义\"\\λ".repeat(3072).into_bytes();
        let compressed = publish_encrypted_with_resources(
            &directory,
            &config,
            2,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            context(&provider, &memory),
            |sink| {
                sink(1, &first)?;
                sink(2, &second)
            },
        )
        .unwrap();
        assert_ne!(empty.path, compressed.path);
        assert_ne!(empty.descriptor.object_id, compressed.descriptor.object_id);
        assert_eq!(compressed.descriptor.logical.record_count, 2);
        assert_eq!(compressed.descriptor.logical.compressed_pages, 1);
        assert!(
            !fs::read(&compressed.path)
                .unwrap()
                .windows(32)
                .any(|part| part.iter().all(|byte| *byte == b'x'))
        );
        assert_eq!(provider.generated.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn same_sequence_publications_use_distinct_v2_ids_and_both_verify() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let directory = root.path().join("recovery-encrypted");
        let config = RecoveryPackConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = crate::default_codec_runtime();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let provider = Provider {
            generated: AtomicUsize::new(0),
            decrypted: AtomicUsize::new(0),
            unavailable: false,
        };
        let resources = RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs);
        let first = publish_encrypted_with_resources(
            &directory,
            &config,
            1,
            resources,
            context(&provider, &memory),
            |sink| sink(1, MARKER),
        )
        .unwrap();
        let second = publish_encrypted_with_resources(
            &directory,
            &config,
            1,
            resources,
            context(&provider, &memory),
            |sink| sink(1, MARKER),
        )
        .unwrap();

        assert_ne!(first.path, second.path);
        assert_ne!(first.descriptor.file_name, second.descriptor.file_name);
        assert_ne!(first.descriptor.object_id, second.descriptor.object_id);
        assert_eq!(first.descriptor.logical.last_commit_seq, 1);
        assert_eq!(second.descriptor.logical.last_commit_seq, 1);

        let expected = crate::EncryptedPackReadExpectation {
            database_id: DATABASE_ID,
            security_domain: DOMAIN,
            generation: 7,
            allowed_key_ids: &[KEY_ID],
        };
        for published in [&first, &second] {
            let inspection = crate::verify_encrypted_with_resources(
                &directory,
                &published.descriptor,
                &config,
                resources,
                crate::EncryptedPackReadContext {
                    provider: &provider,
                    expected,
                    memory: &memory,
                },
            )
            .unwrap();
            assert_eq!(inspection.descriptor.last_commit_seq, 1);
            assert_eq!(inspection.descriptor.record_count, 1);
        }
        assert_eq!(provider.generated.load(Ordering::Relaxed), 2);
        assert_eq!(provider.decrypted.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn plaintext_entry_in_encrypted_namespace_rejects_before_kms() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let directory = root.path().join("recovery-encrypted");
        fs::create_dir(&directory).unwrap();
        fs::write(directory.join(files::pack_name(1)), MARKER).unwrap();
        let config = RecoveryPackConfig::default();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let codecs = crate::default_codec_runtime();
        let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
        let provider = Provider {
            generated: AtomicUsize::new(0),
            decrypted: AtomicUsize::new(0),
            unavailable: false,
        };
        let mut consumed = false;
        let error = publish_encrypted_with_resources(
            &directory,
            &config,
            1,
            RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
            context(&provider, &memory),
            |_| {
                consumed = true;
                Ok(())
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "RECOVERY_PACK_CORRUPT");
        assert!(!consumed);
        assert_eq!(provider.generated.load(Ordering::Relaxed), 0);
        assert_eq!(
            fs::read(directory.join(files::pack_name(1))).unwrap(),
            MARKER
        );
    }
}
