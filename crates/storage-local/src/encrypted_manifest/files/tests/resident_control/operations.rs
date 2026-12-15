//! Real original-account reads and provider expiry/refusal/unwind.
use super::*;
use cognivium_common::Deadline;
use cognivium_resource_governor::{DeviceIoOperationLimits, stream_io::GovernedReader};
use std::sync::Mutex;
use std::time::Duration;

fn header_bytes(bytes: &[u8]) -> u64 {
    80 + u64::from(u16::from_le_bytes([bytes[76], bytes[77]]))
        + u64::from(u16::from_le_bytes([bytes[78], bytes[79]]))
}

#[test]
fn resident_control_original_readonly_scope_accounts_exact_physical_bytes_and_followup() {
    with_owner(|owner, first, f| {
        let baseline = f.memory.usage().used;
        let version = owner.control.as_ref().unwrap();
        let slot = owner.head.as_ref().unwrap().slot;
        let expected = [HEAD_NAME, SLOT_NAMES[slot as usize]]
            .into_iter()
            .map(|name| {
                let bytes = fs::read(f.path.join("base").join(name)).unwrap();
                bytes.len() as u64 + header_bytes(&bytes)
            })
            .sum::<u64>();
        let scope = f
            .governor
            .observe_scoped_read_operation(
                f.memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: expected + 3,
                    maximum_metadata_operations: 1,
                },
                Deadline::after(Duration::from_secs(5)),
            )
            .unwrap();
        scope
            .run(|| {
                assert_eq!(
                    f.governor
                        .capture_required_write_operation()
                        .unwrap_err()
                        .code,
                    "IO_OPERATION_READ_ONLY"
                );
                let (head, model) = version.authenticate(&owner).unwrap();
                assert_eq!(model.manifest, first);
                let receipt = scope.receipt().unwrap();
                assert_eq!(receipt.completed_read_bytes, expected);
                assert_eq!(receipt.admitted_data_bytes, expected + 2); // two real EOF checks
                assert_eq!(receipt.metadata_operations, 0);
                assert_eq!(receipt.completed_write_bytes, 0);
                let mut followup = GovernedReader::new(
                    std::io::Cursor::new(b"xy"),
                    f.governor.clone(),
                    IoContext::bulk(),
                );
                followup.read_exact(&mut [0; 1]).unwrap();
                assert!(followup.read_exact(&mut [0; 1]).is_err());
                assert_eq!(scope.receipt().unwrap().completed_read_bytes, expected + 1);
                drop((head, model));
                Ok(())
            })
            .unwrap();
        scope.seal().unwrap();
        drop(scope);
        assert_eq!(f.memory.usage().used, baseline);
    });
}

#[test]
fn original_control_one_byte_read_limit_refuses_before_provider_and_refunds_authentication() {
    with_owner(|owner, _, f| {
        let version = owner.control.as_ref().unwrap();
        let baseline = f.memory.usage().used;
        let before = calls(f.provider);
        let scope = f
            .governor
            .observe_scoped_read_operation(
                f.memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1,
                    maximum_metadata_operations: 1,
                },
                Deadline::after(Duration::from_secs(5)),
            )
            .unwrap();
        assert_eq!(
            scope
                .run(|| version.authenticate(&owner))
                .err()
                .unwrap()
                .code,
            "IO_OPERATION_LIMIT"
        );
        assert_eq!(scope.receipt().unwrap().completed_read_bytes, 0);
        assert_eq!(calls(f.provider), before);
        drop(scope);
        assert_eq!(f.memory.usage().used, baseline);
    });
}

struct Provider {
    inner: TestProvider,
    mode: AtomicU8,
    decrypts: AtomicU64,
    endpoint: Mutex<Option<Deadline>>,
}

impl Provider {
    fn new() -> Self {
        Self {
            inner: TestProvider::new(),
            mode: AtomicU8::new(0),
            decrypts: AtomicU64::new(0),
            endpoint: Mutex::new(None),
        }
    }
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.inner.generate_data_key(key, context)
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts.fetch_add(1, Ordering::SeqCst);
        match self.mode.swap(0, Ordering::SeqCst) {
            1 => return Err(KeyProviderError::Unavailable),
            2 => panic!("original Control decrypt unwind"),
            3 => {
                let endpoint = self.endpoint.lock().unwrap().unwrap();
                std::thread::sleep(endpoint.remaining());
                while endpoint.check().is_ok() {
                    std::thread::yield_now();
                }
            }
            _ => {}
        }
        self.inner.decrypt_data_key(key, wrapped, context)
    }
}

fn with_provider(
    run: impl FnOnce(EncryptedManifestFiles<'_>, &Provider, &DeviceIoGovernor, &SharedMemoryBudget),
) {
    let root = FailureRoot::new();
    write_root(root.path());
    let config = LocalStorageConfig::default();
    let (cache, codecs) = reader_context(&config);
    let governor = governor();
    let memory = memory();
    let provider = Provider::new();
    let (owner, _) = EncryptedManifestFiles::initialize(
        root.path(),
        &config,
        SemanticReaders {
            cache: &cache,
            codecs: &codecs,
        },
        &governor,
        &memory,
        &provider,
        trusted_root(),
    )
    .unwrap();
    run(owner, &provider, &governor, &memory);
}

#[test]
fn original_control_provider_expiry_never_starts_the_second_decrypt() {
    with_provider(|owner, provider, governor, memory| {
        let baseline = memory.usage().used;
        let endpoint = Deadline::after(Duration::from_secs(1));
        *provider.endpoint.lock().unwrap() = Some(endpoint);
        provider.mode.store(3, Ordering::SeqCst);
        let before = provider.decrypts.load(Ordering::SeqCst);
        let scope = governor
            .observe_scoped_read_operation(
                memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024 * 1024,
                    maximum_metadata_operations: 1,
                },
                endpoint,
            )
            .unwrap();
        let error = scope
            .run(|| owner.control.as_ref().unwrap().authenticate(&owner))
            .err()
            .unwrap();
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), before + 1);
        assert_eq!(error.code, "IO_OPERATION_DEADLINE");
        drop(scope);
        assert_eq!(memory.usage().used, baseline);
        assert!(!owner.recovery_status().recovery_required);
    });
}

#[test]
fn unscoped_control_authentication_preserves_none_during_real_delayed_decrypt() {
    with_provider(|owner, provider, _, memory| {
        let baseline = memory.usage().used;
        *provider.endpoint.lock().unwrap() = Some(Deadline::after(Duration::from_secs(1)));
        provider.mode.store(3, Ordering::SeqCst);
        let before = provider.decrypts.load(Ordering::SeqCst);
        let authenticated = owner
            .control
            .as_ref()
            .unwrap()
            .authenticate(&owner)
            .unwrap();
        assert_eq!(provider.decrypts.load(Ordering::SeqCst), before + 2);
        drop(authenticated);
        assert_eq!(memory.usage().used, baseline);
    });
}

#[test]
fn original_control_provider_denial_and_unwind_refund_then_same_version_authenticates() {
    for mode in [1, 2] {
        with_provider(|owner, provider, _, memory| {
            let baseline = memory.usage().used;
            let version = owner.control.as_ref().unwrap();
            provider.mode.store(mode, Ordering::SeqCst);
            let result = catch_unwind(AssertUnwindSafe(|| version.authenticate(&owner)));
            if mode == 2 {
                assert!(result.is_err());
            } else {
                assert!(result.unwrap().is_err());
            }
            assert_eq!(memory.usage().used, baseline);
            assert!(!owner.recovery_status().recovery_required);
            let authenticated = version.authenticate(&owner).unwrap();
            assert_eq!(authenticated.1.manifest.generation, 1);
            drop(authenticated);
            assert_eq!(memory.usage().used, baseline);
        });
    }
}
