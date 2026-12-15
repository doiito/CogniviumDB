//! Governed ciphertext preflight followed by the shared logical pack parser.
//! The caller must supply an authenticated descriptor and independent root.

use std::{
    fs::File,
    io::{self, BufReader, ErrorKind, Read},
    path::Path,
};

use cognivium_common::{Result, SharedMemoryBudget, StableError, positioned_io::read_exact_at};
use cognivium_envelope_crypto::KeyProvider;
use cognivium_envelope_immutable::{EncryptedReader, PhysicalReadAt};
use cognivium_resource_governor::{IoOutcome, IoRequest};

use crate::{
    EncryptedPackDescriptor, EncryptedPackReadExpectation, PackInspection, RecoveryPackConfig,
    RecoveryPackResources, format, reader, resources::RecoveryPackIo,
};

/// Read authority assembled by the caller from an authenticated WAL anchor
/// and independent deployment policy, before a file or KMS is accessed.
#[derive(Clone, Copy)]
pub struct EncryptedPackReadContext<'a> {
    pub provider: &'a dyn KeyProvider,
    pub expected: EncryptedPackReadExpectation<'a>,
    pub memory: &'a SharedMemoryBudget,
}

impl std::fmt::Debug for EncryptedPackReadContext<'_> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EncryptedPackReadContext")
            .field("generation", &self.expected.generation)
            .finish_non_exhaustive()
    }
}

pub fn verify_encrypted_with_resources(
    directory: &Path,
    descriptor: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
) -> Result<PackInspection> {
    visit_encrypted_with_resources(
        directory,
        descriptor,
        config,
        resources,
        read,
        |_, _| Ok(()),
    )
}

pub fn visit_encrypted_with_resources(
    directory: &Path,
    descriptor: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<PackInspection> {
    visit_path_retaining_file(directory, descriptor, config, resources, read, visitor)
        .map(|(inspection, _)| inspection)
}

pub(crate) fn visit_path_retaining_file(
    directory: &Path,
    descriptor: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<(PackInspection, File)> {
    let io = resources.io();
    let prepared = PreparedRead::new(descriptor, config, resources, read, None)?;
    crate::namespace::ensure_directory(directory, io)?;
    let path = directory.join(prepared.validated.file_name);
    let verified = crate::namespace::verified_open(&path, false, io)?;
    if verified.bytes != prepared.validated.binding.physical_bytes {
        return Err(format::corrupt(
            "encrypted recovery pack length differs from descriptor",
        ));
    }
    let inspection = prepared.visit(&verified.file, visitor)?;
    Ok((inspection, verified.file))
}

pub(crate) fn visit_original_file(
    file: &File,
    source_binding: [u8; 32],
    descriptor: &EncryptedPackDescriptor,
    config: &RecoveryPackConfig,
    resources: RecoveryPackResources<'_>,
    read: EncryptedPackReadContext<'_>,
    visitor: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<PackInspection> {
    PreparedRead::new(descriptor, config, resources, read, Some(source_binding))?
        .visit(file, visitor)
}

struct PreparedRead<'a> {
    descriptor: &'a EncryptedPackDescriptor,
    validated: crate::ValidatedEncryptedPack<'a>,
    config: &'a RecoveryPackConfig,
    resources: RecoveryPackResources<'a>,
    read: EncryptedPackReadContext<'a>,
    decoders: cognivium_page_codec::PageCodecDecoderPool,
}

impl<'a> PreparedRead<'a> {
    fn new(
        descriptor: &'a EncryptedPackDescriptor,
        config: &'a RecoveryPackConfig,
        resources: RecoveryPackResources<'a>,
        read: EncryptedPackReadContext<'a>,
        source_binding: Option<[u8; 32]>,
    ) -> Result<Self> {
        resources.io().check_deadline()?;
        let validated = descriptor.validate(config, read.expected)?;
        if let Some(binding) = source_binding
            && crate::encrypted_source::descriptor_binding(descriptor)? != binding
        {
            return Err(format::corrupt(
                "recovery pack descriptor differs from original physical source",
            ));
        }
        let decoders = reader::prepare_decoders(&descriptor.logical, config, resources)?;
        Ok(Self {
            descriptor,
            validated,
            config,
            resources,
            read,
            decoders,
        })
    }

    fn visit(
        self,
        file: &File,
        visitor: impl FnMut(u64, &[u8]) -> Result<()>,
    ) -> Result<PackInspection> {
        let io = self.resources.io();
        io.check_deadline()?;
        let physical = GovernedPhysicalFile {
            file,
            length: self.validated.binding.physical_bytes,
            io,
        };
        let encrypted = EncryptedReader::open(
            physical,
            self.read.provider,
            self.validated.key_id,
            self.validated.identity,
            self.validated.binding,
            self.config.max_file_bytes,
            self.read.memory,
        )
        .map_err(encryption_io_error)?;
        io.check_deadline()?;
        let logical = LogicalReader {
            encrypted,
            position: 0,
        };
        let inspection = reader::visit_stream(
            BufReader::with_capacity(64 * 1024, logical),
            &self.descriptor.logical,
            self.config,
            self.decoders,
            visitor,
        )?;
        // The final visitor and buffered EOF may perform no more physical I/O.
        // Their success must still belong to the same original absolute TTL.
        io.check_deadline()?;
        Ok(inspection)
    }
}

#[derive(Debug)]
struct GovernedPhysicalFile<'a> {
    file: &'a File,
    length: u64,
    io: RecoveryPackIo<'a>,
}

impl PhysicalReadAt for GovernedPhysicalFile<'_> {
    fn physical_len(&self) -> io::Result<u64> {
        self.io
            .metadata(|| self.file.metadata())
            .map(|metadata| metadata.len())
            .map_err(io::Error::other)
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let requested = u64::try_from(output.len())
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "read length overflow"))?;
        if offset
            .checked_add(requested)
            .is_none_or(|end| end > self.length)
        {
            return Err(io::Error::new(
                ErrorKind::UnexpectedEof,
                "encrypted recovery pack range exceeds file",
            ));
        }
        let maximum =
            usize::try_from(self.io.device_io.config().max_request_bytes).unwrap_or(usize::MAX);
        let mut position = offset;
        for chunk in output.chunks_mut(maximum) {
            let permit = self
                .io
                .acquire(IoRequest::read(
                    self.io.context.class,
                    self.io.context.workload,
                    chunk.len() as u64,
                ))
                .map_err(io::Error::other)?;
            match read_exact_at(self.file, position, chunk) {
                Ok(receipt) => {
                    permit
                        .finish(receipt.bytes, IoOutcome::Success)
                        .map_err(io::Error::other)?;
                    self.io.check_deadline().map_err(io::Error::other)?;
                }
                Err(error) => {
                    permit
                        .finish(error.receipt().bytes, IoOutcome::Failed)
                        .map_err(io::Error::other)?;
                    return Err(error.into_io_error());
                }
            }
            position = position
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| io::Error::new(ErrorKind::InvalidInput, "read offset overflow"))?;
        }
        Ok(())
    }
}

struct LogicalReader<'a> {
    encrypted: EncryptedReader<GovernedPhysicalFile<'a>>,
    position: u64,
}

impl Read for LogicalReader<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let remaining = self.encrypted.len().saturating_sub(self.position);
        let count = usize::try_from(remaining.min(output.len() as u64))
            .map_err(|_| io::Error::new(ErrorKind::InvalidInput, "logical read exceeds usize"))?;
        if count == 0 {
            return Ok(0);
        }
        self.encrypted
            .read_exact_at(self.position, &mut output[..count])
            .map_err(|error| {
                let kind = error.kind();
                io::Error::new(kind, encryption_io_error(error))
            })?;
        self.position += count as u64;
        Ok(count)
    }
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
        ErrorKind::InvalidData | ErrorKind::UnexpectedEof => {
            format::corrupt("encrypted recovery pack authentication failed")
        }
        ErrorKind::InvalidInput => format::limit("encrypted recovery pack read exceeds limit"),
        _ => format::io_error(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use cognivium_envelope_crypto::{GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProviderError};
    use cognivium_page_codec::PageCodecRuntime;
    use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
    use zeroize::Zeroizing;

    use crate::{EncryptedPackWriteContext, PackCompression, publish_encrypted_with_resources};

    const KEY_ID: &str = "arn:aws:kms:local:key/recovery-reader-test";
    const DATABASE_ID: [u8; 16] = [61; 16];
    const DOMAIN: [u8; 16] = [62; 16];

    struct Provider {
        generated: AtomicUsize,
        decrypted: AtomicUsize,
        unavailable: AtomicBool,
        denied: AtomicBool,
    }

    struct ExpiringDecryptProvider {
        deadline: cognivium_common::Deadline,
        decrypted: AtomicUsize,
    }

    impl KeyProvider for Provider {
        fn generate_data_key(
            &self,
            expected_key_id: &str,
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(&context[8..24], &DATABASE_ID);
            self.generated.fetch_add(1, Ordering::Relaxed);
            GeneratedDataKey::new(KEY_ID.into(), vec![11; 32], Zeroizing::new([12; 32]))
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            wrapped: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(wrapped, &[11; 32]);
            assert_eq!(&context[8..24], &DATABASE_ID);
            self.decrypted.fetch_add(1, Ordering::Relaxed);
            if self.denied.load(Ordering::Relaxed) {
                return Err(KeyProviderError::AccessDenied);
            }
            if self.unavailable.load(Ordering::Relaxed) {
                return Err(KeyProviderError::Unavailable);
            }
            Ok(Zeroizing::new([12; 32]))
        }
    }

    impl KeyProvider for ExpiringDecryptProvider {
        fn generate_data_key(
            &self,
            _expected_key_id: &str,
            _context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
            unreachable!("verification must not generate a data key")
        }

        fn decrypt_data_key(
            &self,
            expected_key_id: &str,
            wrapped: &[u8],
            context: &[u8; KMS_CONTEXT_BYTES],
        ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
            assert_eq!(expected_key_id, KEY_ID);
            assert_eq!(wrapped, &[11; 32]);
            assert_eq!(&context[8..24], &DATABASE_ID);
            self.decrypted.fetch_add(1, Ordering::Relaxed);
            while self.deadline.check().is_ok() {
                std::thread::yield_now();
            }
            Ok(Zeroizing::new([12; 32]))
        }
    }

    struct Fixture {
        root: tempfile::TempDir,
        descriptor: EncryptedPackDescriptor,
        config: RecoveryPackConfig,
        governor: DeviceIoGovernor,
        codecs: PageCodecRuntime,
        memory: SharedMemoryBudget,
        provider: Provider,
        values: Vec<Vec<u8>>,
    }

    impl Fixture {
        fn new(values: Vec<Vec<u8>>) -> Self {
            let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
            let directory = root.path().join("recovery-encrypted");
            let config = RecoveryPackConfig {
                compression: PackCompression::AdaptiveZstdLevel1,
                ..RecoveryPackConfig::default()
            };
            let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
            let codecs = crate::default_codec_runtime();
            let memory = SharedMemoryBudget::new(2 * 1024 * 1024);
            let provider = Provider {
                generated: AtomicUsize::new(0),
                decrypted: AtomicUsize::new(0),
                unavailable: AtomicBool::new(false),
                denied: AtomicBool::new(false),
            };
            let published = publish_encrypted_with_resources(
                &directory,
                &config,
                values.len() as u64,
                RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
                EncryptedPackWriteContext {
                    provider: &provider,
                    active_key_id: KEY_ID,
                    database_id: DATABASE_ID,
                    security_domain: DOMAIN,
                    generation: 7,
                    memory: &memory,
                },
                |sink| {
                    for (index, value) in values.iter().enumerate() {
                        sink(index as u64 + 1, value)?;
                    }
                    Ok(())
                },
            )
            .unwrap();
            Self {
                root,
                descriptor: published.descriptor,
                config,
                governor,
                codecs,
                memory,
                provider,
                values,
            }
        }

        fn directory(&self) -> std::path::PathBuf {
            self.root.path().join("recovery-encrypted")
        }

        fn resources(&self) -> RecoveryPackResources<'_> {
            RecoveryPackResources::new(&self.governor, IoContext::commit_recovery(), &self.codecs)
        }

        fn expected<'a>(&self, keys: &'a [&'a str]) -> EncryptedPackReadExpectation<'a> {
            EncryptedPackReadExpectation {
                database_id: DATABASE_ID,
                security_domain: DOMAIN,
                generation: 7,
                allowed_key_ids: keys,
            }
        }

        fn read_context<'a>(&'a self, keys: &'a [&'a str]) -> EncryptedPackReadContext<'a> {
            EncryptedPackReadContext {
                provider: &self.provider,
                expected: self.expected(keys),
                memory: &self.memory,
            }
        }
    }

    #[test]
    fn visits_empty_and_compressed_ciphertext_with_shared_record_checks() {
        for values in [
            Vec::new(),
            vec![
                b"first private record".to_vec(),
                "边界与转义\"\\λ".repeat(3072).into_bytes(),
            ],
        ] {
            let fixture = Fixture::new(values);
            let mut observed = Vec::new();
            let inspection = visit_encrypted_with_resources(
                &fixture.directory(),
                &fixture.descriptor,
                &fixture.config,
                fixture.resources(),
                fixture.read_context(&[KEY_ID]),
                |seq, payload| {
                    observed.push((seq, payload.to_vec()));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(inspection.descriptor, fixture.descriptor.logical);
            if !fixture.values.is_empty() {
                assert!(inspection.descriptor.compressed_pages > 0);
            }
            assert_eq!(
                observed,
                fixture
                    .values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| (index as u64 + 1, value.clone()))
                    .collect::<Vec<_>>()
            );
            assert_eq!(fixture.provider.generated.load(Ordering::Relaxed), 1);
            assert_eq!(fixture.provider.decrypted.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn wrong_root_generation_and_key_reject_before_kms_or_record_callback() {
        let fixture = Fixture::new(vec![b"private".to_vec()]);
        let mut called = false;
        let mut read = fixture.read_context(&[KEY_ID]);
        read.expected.database_id = [99; 16];
        assert!(
            visit_encrypted_with_resources(
                &fixture.directory(),
                &fixture.descriptor,
                &fixture.config,
                fixture.resources(),
                read,
                |_, _| {
                    called = true;
                    Ok(())
                },
            )
            .is_err()
        );
        read = fixture.read_context(&[KEY_ID]);
        read.expected.generation += 1;
        assert!(
            visit_encrypted_with_resources(
                &fixture.directory(),
                &fixture.descriptor,
                &fixture.config,
                fixture.resources(),
                read,
                |_, _| {
                    called = true;
                    Ok(())
                },
            )
            .is_err()
        );
        assert!(
            visit_encrypted_with_resources(
                &fixture.directory(),
                &fixture.descriptor,
                &fixture.config,
                fixture.resources(),
                fixture.read_context(&["arn:aws:kms:local:key/other"]),
                |_, _| {
                    called = true;
                    Ok(())
                },
            )
            .is_err()
        );
        assert!(!called);
        assert_eq!(fixture.provider.decrypted.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn physical_damage_rejects_before_kms_and_kms_outage_remains_retryable() {
        let fixture = Fixture::new(vec![b"private".to_vec()]);
        let path = fixture.directory().join(&fixture.descriptor.file_name);
        let tiny_memory = SharedMemoryBudget::new(1);
        let mut read = fixture.read_context(&[KEY_ID]);
        read.memory = &tiny_memory;
        let error = verify_encrypted_with_resources(
            &fixture.directory(),
            &fixture.descriptor,
            &fixture.config,
            fixture.resources(),
            read,
        )
        .unwrap_err();
        assert_eq!(error.code, "RECOVERY_PACK_ENCRYPTION_RETRY");
        assert!(error.retryable);
        assert_eq!(fixture.provider.decrypted.load(Ordering::Relaxed), 0);

        fixture.provider.denied.store(true, Ordering::Relaxed);
        let error = verify_encrypted_with_resources(
            &fixture.directory(),
            &fixture.descriptor,
            &fixture.config,
            fixture.resources(),
            fixture.read_context(&[KEY_ID]),
        )
        .unwrap_err();
        assert_eq!(error.code, "RECOVERY_PACK_KEY_DENIED");
        assert!(!error.retryable);
        fixture.provider.denied.store(false, Ordering::Relaxed);
        fixture.provider.unavailable.store(true, Ordering::Relaxed);
        let error = verify_encrypted_with_resources(
            &fixture.directory(),
            &fixture.descriptor,
            &fixture.config,
            fixture.resources(),
            fixture.read_context(&[KEY_ID]),
        )
        .unwrap_err();
        assert_eq!(error.code, "RECOVERY_PACK_ENCRYPTION_RETRY");
        assert!(error.retryable);
        fixture.provider.unavailable.store(false, Ordering::Relaxed);
        let decrypted = fixture.provider.decrypted.load(Ordering::Relaxed);

        let mut physical = fs::read(&path).unwrap();
        let last = physical.len() - 1;
        physical[last] ^= 1;
        fs::write(&path, &physical).unwrap();
        let mut called = false;
        assert!(
            visit_encrypted_with_resources(
                &fixture.directory(),
                &fixture.descriptor,
                &fixture.config,
                fixture.resources(),
                fixture.read_context(&[KEY_ID]),
                |_, _| {
                    called = true;
                    Ok(())
                },
            )
            .is_err()
        );
        assert!(!called);
        assert_eq!(
            fixture.provider.decrypted.load(Ordering::Relaxed),
            decrypted
        );

        fs::write(&path, &physical[..last]).unwrap();
        assert!(
            verify_encrypted_with_resources(
                &fixture.directory(),
                &fixture.descriptor,
                &fixture.config,
                fixture.resources(),
                fixture.read_context(&[KEY_ID]),
            )
            .is_err()
        );
        assert_eq!(
            fixture.provider.decrypted.load(Ordering::Relaxed),
            decrypted
        );
    }

    #[test]
    fn visitor_error_is_returned_without_a_successful_inspection() {
        let fixture = Fixture::new(vec![b"first".to_vec(), b"second".to_vec()]);
        let mut calls = 0;
        let error = visit_encrypted_with_resources(
            &fixture.directory(),
            &fixture.descriptor,
            &fixture.config,
            fixture.resources(),
            fixture.read_context(&[KEY_ID]),
            |_, _| {
                calls += 1;
                Err(StableError::new(
                    "TEST_VISITOR_STOP",
                    "staged state rejected",
                ))
            },
        )
        .unwrap_err();
        assert_eq!(error.code, "TEST_VISITOR_STOP");
        assert_eq!(calls, 1);
    }

    #[test]
    fn late_kms_decrypt_success_cannot_renew_verification_deadline() {
        let fixture = Fixture::new(vec![b"private".to_vec()]);
        // Leave enough time to reach the deliberately blocking KMS provider
        // even when the workspace gate is also running process-fault tests.
        // The provider still returns only after this same absolute deadline,
        // so the assertion continues to prove that KMS success cannot renew it.
        let deadline = cognivium_common::Deadline::after(Duration::from_secs(2));
        let provider = ExpiringDecryptProvider {
            deadline,
            decrypted: AtomicUsize::new(0),
        };
        let error = verify_encrypted_with_resources(
            &fixture.directory(),
            &fixture.descriptor,
            &fixture.config,
            fixture.resources().with_deadline(deadline),
            EncryptedPackReadContext {
                provider: &provider,
                expected: fixture.expected(&[KEY_ID]),
                memory: &fixture.memory,
            },
        )
        .unwrap_err();

        assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
        assert!(error.retryable);
        assert_eq!(provider.decrypted.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn positioned_source_rechecks_physical_length_before_envelope_open() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let path = root.path().join("physical.enc");
        fs::write(&path, [1u8]).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let file = File::open(&path).unwrap();
        let source = GovernedPhysicalFile {
            file: &file,
            length: 1,
            io: RecoveryPackIo::unbounded(&governor, IoContext::commit_recovery(), None),
        };
        fs::write(&path, [1u8, 2]).unwrap();
        assert_eq!(source.physical_len().unwrap(), 2);
        assert!(source.read_exact_at(0, &mut [0; 2]).is_err());
    }

    #[test]
    fn positioned_source_chunks_reads_to_governor_request_limit() {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let path = root.path().join("physical.enc");
        let expected = vec![37u8; 8192];
        fs::write(&path, &expected).unwrap();
        let governor = DeviceIoGovernor::new(IoGovernorConfig {
            max_request_bytes: 1024,
            ..IoGovernorConfig::default()
        })
        .unwrap();
        let file = File::open(&path).unwrap();
        let source = GovernedPhysicalFile {
            file: &file,
            length: expected.len() as u64,
            io: RecoveryPackIo::unbounded(&governor, IoContext::commit_recovery(), None),
        };
        let mut actual = vec![0; expected.len()];
        source.read_exact_at(0, &mut actual).unwrap();
        assert_eq!(actual, expected);
        let snapshot = governor.snapshot().unwrap();
        assert_eq!(
            snapshot
                .classes
                .values()
                .map(|class| class.completed_bytes_total)
                .sum::<u64>(),
            expected.len() as u64
        );
        assert_eq!(
            snapshot
                .classes
                .values()
                .map(|class| class.completed_total)
                .sum::<u64>(),
            8
        );
    }
}
