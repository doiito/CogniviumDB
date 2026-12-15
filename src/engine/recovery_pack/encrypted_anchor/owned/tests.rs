use super::*;
use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError,
};
use cognivium_page_codec::PageCodecRuntime;
use cognivium_recovery_pack_local::{EncryptedPackWriteContext, PublishedEncryptedPack};
use cognivium_resource_governor::{DeviceIoGovernor, IoContext, IoGovernorConfig};
use std::sync::atomic::{AtomicUsize, Ordering};
use zeroize::Zeroizing;

const KEY: &str = "kms://pack-owner/A";
const NEW_KEY: &str = "kms://pack-owner/B";

#[derive(Default)]
struct Provider(AtomicUsize);
impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        _: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        assert_eq!(key, KEY);
        GeneratedDataKey::new(KEY.into(), vec![9], Zeroizing::new([8; 32]))
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        _: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        assert_eq!(key, KEY);
        assert_eq!(wrapped, &[9]);
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Zeroizing::new([8; 32]))
    }
}

struct Fixture {
    root: Option<tempfile::TempDir>,
    config: RecoveryPackConfig,
    io: DeviceIoGovernor,
    codecs: PageCodecRuntime,
    envelope: SharedMemoryBudget,
    provider: Provider,
}
impl Fixture {
    fn new() -> Self {
        Self {
            root: Some(tempfile::tempdir().unwrap()),
            config: RecoveryPackConfig::default(),
            io: DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
            codecs: PageCodecRuntime::isolated_with_builtins(),
            envelope: SharedMemoryBudget::new(2 * 1024 * 1024),
            provider: Provider::default(),
        }
    }
    fn path(&self) -> &Path {
        self.root.as_ref().unwrap().path()
    }
    fn resources(&self) -> RecoveryPackResources<'_> {
        RecoveryPackResources::new(&self.io, IoContext::maintenance(), &self.codecs)
    }
    fn read(&self) -> EncryptedPackReadContext<'_> {
        EncryptedPackReadContext {
            provider: &self.provider,
            expected: EncryptedPackReadExpectation {
                database_id: [81; 16],
                security_domain: [82; 16],
                generation: 1,
                allowed_key_ids: &[KEY, NEW_KEY],
            },
            memory: &self.envelope,
        }
    }
    fn publish(&self) -> (PublishedEncryptedPack, WalRetentionAnchor) {
        let pack = cognivium_recovery_pack_local::publish_encrypted_with_resources(
            &directory(self.path()),
            &self.config,
            1,
            self.resources(),
            EncryptedPackWriteContext {
                provider: &self.provider,
                active_key_id: KEY,
                database_id: [81; 16],
                security_domain: [82; 16],
                generation: 1,
                memory: &self.envelope,
            },
            |append| append(1, b"record"),
        )
        .unwrap();
        let anchor =
            anchor_from_descriptor(&pack.descriptor, &self.config, self.read().expected).unwrap();
        (pack, anchor)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_root_pack_registry_failure_root={}",
                self.root.take().unwrap().keep().display()
            );
        }
    }
}

fn owners(memory: &SharedMemoryBudget) -> PackOwners {
    PackOwners::new(memory, [81; 16], [82; 16], NEW_KEY).unwrap()
}

#[test]
fn original_parent_exact_short_pending_refund_clone_and_last_drop_key_epoch() {
    let f = Fixture::new();
    let memory = SharedMemoryBudget::new(65536);
    let owners = owners(&memory);
    let baseline = memory.usage().used;
    let pending = owners.admit().unwrap();
    let fee = memory.usage().used - baseline;
    drop(pending);
    assert_eq!(memory.usage().used, baseline);
    let short = memory
        .reserve(memory.usage().limit - baseline - fee + 1)
        .unwrap();
    assert!(
        matches!(owners.admit(), Err(Error::Backpressure { ref code, .. }) if code=="RECOVERY_PACK_OWNER_MEMORY")
    );
    assert_eq!(owners.key_snapshot().unwrap(), (0, 0));
    drop(short);
    let exact = memory
        .reserve(memory.usage().limit - baseline - fee)
        .unwrap();
    let pending = owners.admit().unwrap();
    assert_eq!(memory.usage().used, memory.usage().limit);
    let (pack, anchor) = f.publish();
    let (source, descriptor) = pack.into_source_and_descriptor();
    let version = pending.finish(source, descriptor, &anchor, 1).unwrap();
    assert_eq!(owners.key_snapshot().unwrap(), (1, 1));
    let clone = version.clone();
    drop(version);
    assert_eq!(owners.key_snapshot().unwrap(), (1, 1));
    drop(clone);
    assert_eq!(owners.key_snapshot().unwrap(), (0, 2));
    assert_eq!(memory.usage().used, baseline + exact.bytes());
    drop(exact);
    drop(owners);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn startup_adopts_first_full_visit_and_current_reads_original_after_unlink_without_extra_scan() {
    let f = Fixture::new();
    let (pack, anchor) = f.publish();
    let name = pack.path.clone();
    drop(pack);
    let memory = SharedMemoryBudget::new(65536);
    let owners = owners(&memory);
    for visit in 1..=2 {
        let mut seen = 0;
        let mode = if visit == 1 {
            PackHistory::Startup(&owners)
        } else {
            PackHistory::Current(&owners)
        };
        mode.visit(
            &anchor,
            f.path(),
            &f.config,
            f.resources(),
            f.read(),
            |seq, bytes| {
                assert_eq!(seq, 1);
                assert_eq!(bytes, b"record");
                seen += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(seen, 1);
        assert_eq!(f.provider.0.load(Ordering::SeqCst), visit);
        if visit == 1 {
            std::fs::remove_file(&name).unwrap();
        }
    }
    assert_eq!(owners.key_snapshot().unwrap(), (1, 1));
    let version = owners.current(Some(&anchor), Some(1)).unwrap().unwrap();
    drop(owners);
    assert!(memory.usage().used > 0);
    version
        .source
        .verify_with_resources(&version.descriptor, &f.config, f.resources(), f.read())
        .unwrap();
    drop(version);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn foreign_registry_anchor_and_epoch_are_refused_before_provider_and_poison_fails_closed() {
    let f = Fixture::new();
    let (pack, anchor) = f.publish();
    let memory = SharedMemoryBudget::new(65536);
    let owners = owners(&memory);
    let (source, descriptor) = pack.into_source_and_descriptor();
    let version = owners
        .admit()
        .unwrap()
        .finish(source, descriptor, &anchor, 1)
        .unwrap();
    let foreign = super::PackOwners::new(&memory, [81; 16], [82; 16], NEW_KEY).unwrap();
    assert!(foreign.prepare_install(&version, &anchor, 1).is_err());
    assert!(owners.prepare_install(&version, &anchor, 2).is_err());
    let mut changed = anchor.clone();
    changed.record_count += 1;
    assert!(owners.prepare_install(&version, &changed, 1).is_err());
    assert_eq!(f.provider.0.load(Ordering::SeqCst), 0);
    let registry = owners.registry.clone();
    assert!(
        std::panic::catch_unwind(move || {
            let _guard = registry.state.lock().unwrap();
            panic!("poison historical registry");
        })
        .is_err()
    );
    assert!(owners.key_snapshot().is_err());
    drop(version);
    assert!(owners.key_snapshot().is_err());
    drop(foreign);
    drop(owners);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn callback_abort_unwind_and_expired_parent_pressure_never_install_or_leak_owner() {
    let f = Fixture::new();
    let (pack, anchor) = f.publish();
    drop(pack);
    let memory = SharedMemoryBudget::new(65536);
    let owners = owners(&memory);
    let baseline = memory.usage().used;
    assert!(
        PackHistory::Startup(&owners)
            .visit(
                &anchor,
                f.path(),
                &f.config,
                f.resources(),
                f.read(),
                |_, _| Err(cognivium_common::StableError::new(
                    "VISITOR_REFUSED",
                    "visitor refused"
                )),
            )
            .is_err()
    );
    assert_eq!(owners.key_snapshot().unwrap(), (0, 0));
    assert_eq!(memory.usage().used, baseline);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            PackHistory::Startup(&owners).visit(
                &anchor,
                f.path(),
                &f.config,
                f.resources(),
                f.read(),
                |_, _| panic!("visitor unwind before owner installation"),
            )
        }))
        .is_err()
    );
    assert_eq!(owners.key_snapshot().unwrap(), (0, 0));
    assert_eq!(memory.usage().used, baseline);
    let before = f.provider.0.load(Ordering::SeqCst);
    let pressure = memory.reserve(memory.usage().limit - baseline).unwrap();
    let error = PackHistory::Startup(&owners)
        .visit(
            &anchor,
            f.path(),
            &f.config,
            f.resources()
                .with_deadline(cognivium_common::Deadline::after(std::time::Duration::ZERO)),
            f.read(),
            |_, _| panic!("expired admission must not visit"),
        )
        .unwrap_err();
    assert!(
        matches!(error, Error::Backpressure { ref code, .. } | Error::RecoveryRequired { ref code, .. } if code=="IO_ADMISSION_TIMEOUT"),
        "{error:?}"
    );
    assert_eq!(f.provider.0.load(Ordering::SeqCst), before);
    assert_eq!(owners.key_snapshot().unwrap(), (0, 0));
    drop(pressure);
    assert_eq!(memory.usage().used, baseline);
    PackHistory::Startup(&owners)
        .visit(
            &anchor,
            f.path(),
            &f.config,
            f.resources(),
            f.read(),
            |_, _| Ok(()),
        )
        .unwrap();
    drop(owners);
    assert_eq!(memory.usage().used, 0);
}
