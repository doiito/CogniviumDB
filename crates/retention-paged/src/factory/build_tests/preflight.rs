use super::*;
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoOperationReceipt};
use std::panic::{AssertUnwindSafe, catch_unwind};

#[derive(Debug)]
struct ReplayProbe {
    source: Arc<Source>,
    action: u8,
    calls: AtomicUsize,
}

impl RetentionGenerationSource for ReplayProbe {
    fn authority(&self) -> &RetentionAuthorityBinding {
        self.source.authority()
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.source.shares_parent_memory(memory)
    }
    fn preflight_replay(&self, deadline: Deadline) -> Result<()> {
        deadline.check()?;
        self.calls.fetch_add(1, Ordering::Relaxed);
        match self.action {
            1 => Err(StableError::new(
                "TEST_REPLAY_DENIED",
                "injected replay refusal",
            )),
            2 => panic!("injected replay preflight unwind"),
            _ => Ok(()),
        }
    }
    fn scan_table(
        &self,
        table: RetentionTable,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        self.source.scan_table(table, deadline, sink)
    }
}

#[test]
fn source_preflight_refusal_and_unwind_are_before_workspace_io_and_release_owners() {
    for action in [1, 2] {
        let fixture = Fixture::new(false, 64 * 1024 * 1024);
        let source = Arc::new(ReplayProbe {
            source: fixture.source.clone(),
            action,
            calls: AtomicUsize::new(0),
        });
        let mut request = fixture.request();
        request.source = source.clone();
        let prepared = fixture
            .registry
            .prepare_build(request, fixture.verification.clone())
            .unwrap();
        assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        let scanned = fixture.source.calls.load(Ordering::Relaxed);
        assert_eq!(scanned, 4);
        let before = fixture.verification.snapshot().unwrap();
        let operation = fixture
            .governor
            .observe_scoped_operation(
                &fixture.memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 512 * 1024 * 1024,
                    maximum_metadata_operations: 100_000,
                },
                fixture.deadline,
            )
            .unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| {
            operation.run(|| prepared.publish_and_open(&fixture.store))
        }));
        if action == 1 {
            assert_eq!(result.unwrap().unwrap_err().code, "TEST_REPLAY_DENIED");
        } else {
            assert!(result.is_err());
        }
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(fixture.source.calls.load(Ordering::Relaxed), scanned);
        assert_eq!(fixture.verification.snapshot().unwrap(), before);
        assert_eq!(
            operation.seal().unwrap(),
            DeviceIoOperationReceipt::default()
        );
        assert_eq!(fixture.store.published.load(Ordering::Relaxed), 0);
        assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 0);
        assert!(!fixture.store.contains(&fixture.seed.key).unwrap());
        let memory = fixture.memory.clone();
        drop((fixture, source, operation));
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn successful_source_preflight_never_substitutes_for_real_replay_or_full_verification() {
    let fixture = Fixture::new(false, 64 * 1024 * 1024);
    let source = Arc::new(ReplayProbe {
        source: fixture.source.clone(),
        action: 0,
        calls: AtomicUsize::new(0),
    });
    let mut request = fixture.request();
    request.source = source.clone();
    let candidate = fixture
        .registry
        .prepare_build(request, fixture.verification.clone())
        .unwrap()
        .publish_and_open(&fixture.store)
        .unwrap();
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.source.calls.load(Ordering::Relaxed), 8);
    assert_eq!(fixture.store.published.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.store.opened.load(Ordering::Relaxed), 1);
    assert!(candidate.opened().verification.full_artifact);
    assert!(candidate.proof().verification.full_artifact);
    let memory = fixture.memory.clone();
    drop((candidate, fixture, source));
    assert_eq!(memory.usage().used, 0);
}
