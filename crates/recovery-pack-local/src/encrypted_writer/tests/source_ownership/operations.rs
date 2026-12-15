use super::*;
use cognivium_common::{Deadline, positioned_io::read_exact_at};
use cognivium_resource_governor::{DeviceIoOperationLimits, IoOutcome, IoRequest};

struct ReadProvider<'a> {
    fixture: &'a Fixture,
    mode: u8,
    deadline: Deadline,
    calls: AtomicUsize,
}

impl KeyProvider for ReadProvider<'_> {
    fn generate_data_key(
        &self,
        _: &str,
        _: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        panic!("a retained input must never generate a DEK")
    }
    fn decrypt_data_key(
        &self,
        key: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            0 => return Err(KeyProviderError::AccessDenied),
            1 => return Err(KeyProviderError::Unavailable),
            2 => panic!("original recovery-pack decrypt unwind"),
            3 => {
                while self.deadline.check().is_ok() {
                    std::thread::yield_now();
                }
            }
            _ => {
                assert_eq!(
                    self.fixture
                        .governor
                        .capture_required_operation()
                        .unwrap_err()
                        .code,
                    "IO_OPERATION_REQUIRED"
                );
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        self.fixture
            .provider
            .decrypt_data_key(key, wrapped, context)
    }
}

#[test]
fn retained_source_kms_denial_retry_and_unwind_refund_the_original_reader_parent() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    for mode in 0..3 {
        let provider = ReadProvider {
            fixture: &f,
            mode,
            deadline: Deadline::unbounded(),
            calls: AtomicUsize::new(0),
        };
        let mut read = f.read();
        read.provider = &provider;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            published.physical_source().verify_with_resources(
                &published.descriptor,
                &f.config,
                f.resources(),
                read,
            )
        }));
        match mode {
            0 => {
                let e = result.unwrap().unwrap_err();
                assert_eq!(e.code, "RECOVERY_PACK_KEY_DENIED");
                assert!(!e.retryable);
            }
            1 => {
                let e = result.unwrap().unwrap_err();
                assert_eq!(e.code, "RECOVERY_PACK_ENCRYPTION_RETRY");
                assert!(e.retryable);
            }
            _ => assert!(result.is_err()),
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert_eq!(f.memory.usage().used, 0);
        published
            .physical_source()
            .verify_with_resources(&published.descriptor, &f.config, f.resources(), f.read())
            .unwrap();
    }
}

#[test]
fn original_deadline_expiring_inside_real_kms_refuses_late_success_and_refunds() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let deadline = Deadline::after(Duration::from_secs(1));
    let provider = ReadProvider {
        fixture: &f,
        mode: 3,
        deadline,
        calls: AtomicUsize::new(0),
    };
    let mut read = f.read();
    read.provider = &provider;
    let mut visited = false;
    let e = published
        .physical_source()
        .visit_with_resources(
            &published.descriptor,
            &f.config,
            f.resources().with_deadline(deadline),
            read,
            |_, _| {
                visited = true;
                Ok(())
            },
        )
        .unwrap_err();
    assert_eq!(e.code, "IO_ADMISSION_TIMEOUT");
    assert!(e.retryable && !visited);
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.memory.usage().used, 0);
}

#[test]
fn original_readonly_account_follows_threaded_authentication_and_charges_physical_copy_once() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let deadline = Deadline::after(Duration::from_secs(5));
    let (bound, observer) = f
        .governor
        .observe_read_operation(
            &f.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024,
                maximum_metadata_operations: 2,
            },
            deadline,
        )
        .unwrap();
    let resources = RecoveryPackResources::new(&bound, IoContext::bulk(), &f.codecs);
    let source = published.physical_source();
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                source.verify_with_resources(&published.descriptor, &f.config, resources, f.read())
            })
            .join()
            .unwrap()
    })
    .unwrap();
    let first = observer.receipt().unwrap();
    assert!(first.completed_read_bytes > 0);
    assert_eq!(first.metadata_operations, 1);
    assert_eq!(first.completed_write_bytes, 0);
    assert_eq!(
        bound.capture_required_write_operation().unwrap_err().code,
        "IO_OPERATION_READ_ONLY"
    );
    let mut bytes = vec![0; source.physical_bytes() as usize];
    let context = IoContext::bulk();
    let permit = bound
        .acquire(
            IoRequest::read(context.class, context.workload, bytes.len() as u64),
            deadline,
        )
        .unwrap();
    let receipt = read_exact_at(source.physical_input(), 0, &mut bytes).unwrap();
    permit.finish(receipt.bytes, IoOutcome::Success).unwrap();
    let copied = observer.receipt().unwrap();
    assert_eq!(
        copied.completed_read_bytes,
        first.completed_read_bytes + source.physical_bytes()
    );
    assert_eq!(copied.metadata_operations, 1);
    source
        .verify_with_resources(&published.descriptor, &f.config, resources, f.read())
        .unwrap();
    let twice = observer.receipt().unwrap();
    assert_eq!(
        twice.completed_read_bytes,
        2 * first.completed_read_bytes + source.physical_bytes()
    );
    assert_eq!(twice.metadata_operations, 2);
    assert_eq!(twice.completed_write_bytes, 0);
    drop(observer);
    drop(bound);
    assert_eq!(f.memory.usage().used, 0);
}

#[test]
fn original_one_byte_read_limit_refuses_before_kms_and_leaves_only_its_observer_fee() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let (bound, observer) = f
        .governor
        .observe_read_operation(
            &f.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1,
                maximum_metadata_operations: 1,
            },
            Deadline::after(Duration::from_secs(5)),
        )
        .unwrap();
    let baseline = f.memory.usage().used;
    let resources = RecoveryPackResources::new(&bound, IoContext::bulk(), &f.codecs);
    let e = published
        .physical_source()
        .verify_with_resources(&published.descriptor, &f.config, resources, f.read())
        .unwrap_err();
    assert_eq!(e.code, "IO_OPERATION_LIMIT");
    assert_eq!(f.provider.decrypted.load(Ordering::SeqCst), 0);
    assert_eq!(observer.receipt().unwrap().completed_read_bytes, 0);
    assert_eq!(observer.receipt().unwrap().completed_write_bytes, 0);
    assert_eq!(f.memory.usage().used, baseline);
    drop(observer);
    drop(bound);
    assert_eq!(f.memory.usage().used, 0);
}

#[test]
fn unscoped_none_stays_unobserved_but_last_callback_and_original_scope_expiry_cannot_succeed() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let provider = ReadProvider {
        fixture: &f,
        mode: 4,
        deadline: Deadline::unbounded(),
        calls: AtomicUsize::new(0),
    };
    let mut read = f.read();
    read.provider = &provider;
    assert!(f.resources().io().deadline.is_none());
    published
        .physical_source()
        .verify_with_resources(&published.descriptor, &f.config, f.resources(), read)
        .unwrap();
    assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
    assert_eq!(f.memory.usage().used, 0);
    let deadline = Deadline::after(Duration::from_secs(1));
    let mut callbacks = 0;
    let result = published.physical_source().visit_with_resources(
        &published.descriptor,
        &f.config,
        f.resources().with_deadline(deadline),
        f.read(),
        |_, _| {
            callbacks += 1;
            while deadline.check().is_ok() {
                std::thread::yield_now();
            }
            Ok(())
        },
    );
    assert_eq!(callbacks, 1);
    assert_eq!(result.unwrap_err().code, "IO_ADMISSION_TIMEOUT");
    assert_eq!(f.memory.usage().used, 0);
    let original = Deadline::after(Duration::from_millis(50));
    let (bound, observer) = f
        .governor
        .observe_read_operation(
            &f.memory,
            DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 1024 * 1024,
                maximum_metadata_operations: 1,
            },
            original,
        )
        .unwrap();
    while original.check().is_ok() {
        std::thread::yield_now();
    }
    let tiny = SharedMemoryBudget::new(1);
    let mut read = f.read();
    read.memory = &tiny;
    let e = published
        .physical_source()
        .verify_with_resources(
            &published.descriptor,
            &f.config,
            RecoveryPackResources::new(&bound, IoContext::bulk(), &f.codecs),
            read,
        )
        .unwrap_err();
    assert_eq!(e.code, "IO_OPERATION_DEADLINE");
    assert_eq!(tiny.usage().used, 0);
    drop(observer);
    drop(bound);
    assert_eq!(f.memory.usage().used, 0);
}
