//! Observe the original publisher inode rather than opening a replacement path.
use super::*;
use std::os::unix::fs::MetadataExt;

mod contracts;
mod operations;

struct FailureRoot(Option<tempfile::TempDir>);

impl FailureRoot {
    fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }

    fn path(&self) -> &Path {
        self.0.as_ref().unwrap().path()
    }
}

impl Drop for FailureRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_recovery_pack_source_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[test]
fn successful_pack_publication_retains_its_original_readable_inode_until_last_owner_drop() {
    let root = FailureRoot::new();
    let directory = root.path().join("recovery-encrypted");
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
        &RecoveryPackConfig::default(),
        1,
        RecoveryPackResources::new(&governor, IoContext::maintenance(), &codecs),
        context(&provider, &memory),
        |sink| sink(1, MARKER),
    )
    .unwrap();
    let metadata = fs::metadata(&published.path).unwrap();
    let identity = (metadata.dev(), metadata.ino());
    let count_original = || {
        let mut count = 0;
        for entry in fs::read_dir("/proc/self/fd").unwrap() {
            let entry = entry.unwrap();
            let Ok(metadata) = fs::metadata(entry.path()) else {
                continue;
            };
            if (metadata.dev(), metadata.ino()) == identity {
                let info =
                    fs::read_to_string(Path::new("/proc/self/fdinfo").join(entry.file_name()))
                        .unwrap();
                let flags = info
                    .lines()
                    .find_map(|s| s.strip_prefix("flags:\t"))
                    .unwrap();
                assert_ne!(u32::from_str_radix(flags, 8).unwrap() & 3, 1);
                count += 1;
            }
        }
        count
    };
    assert_eq!(
        count_original(),
        1,
        "publisher must retain its original readable inode"
    );
    assert_eq!(provider.generated.load(Ordering::Relaxed), 1);
    assert_eq!(provider.decrypted.load(Ordering::Relaxed), 0);
    assert_eq!(
        memory.usage().used,
        0,
        "only the original fixed File is retained"
    );
    std::hint::black_box(&published);
    drop(published);
    assert_eq!(count_original(), 0);
}

struct Fixture {
    root: FailureRoot,
    config: RecoveryPackConfig,
    governor: DeviceIoGovernor,
    codecs: cognivium_page_codec::PageCodecRuntime,
    memory: SharedMemoryBudget,
    provider: Provider,
}

impl Fixture {
    fn new(compression: crate::PackCompression) -> Self {
        Self {
            root: FailureRoot::new(),
            config: RecoveryPackConfig {
                compression,
                ..RecoveryPackConfig::default()
            },
            governor: DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            codecs: crate::default_codec_runtime(),
            memory: SharedMemoryBudget::new(2 * 1024 * 1024),
            provider: Provider {
                generated: AtomicUsize::new(0),
                decrypted: AtomicUsize::new(0),
                unavailable: false,
            },
        }
    }

    fn directory(&self) -> PathBuf {
        self.root.path().join("recovery-encrypted")
    }

    fn resources(&self) -> RecoveryPackResources<'_> {
        RecoveryPackResources::new(&self.governor, IoContext::bulk(), &self.codecs)
    }

    fn read(&self) -> crate::EncryptedPackReadContext<'_> {
        crate::EncryptedPackReadContext {
            provider: &self.provider,
            expected: crate::EncryptedPackReadExpectation {
                database_id: DATABASE_ID,
                security_domain: DOMAIN,
                generation: 7,
                allowed_key_ids: &[KEY_ID],
            },
            memory: &self.memory,
        }
    }

    fn publish(&self, values: &[Vec<u8>]) -> PublishedEncryptedPack {
        publish_encrypted_with_resources(
            &self.directory(),
            &self.config,
            values.len() as u64,
            self.resources(),
            context(&self.provider, &self.memory),
            |sink| {
                for (index, value) in values.iter().enumerate() {
                    sink(index as u64 + 1, value)?;
                }
                Ok(())
            },
        )
        .unwrap()
    }
}
