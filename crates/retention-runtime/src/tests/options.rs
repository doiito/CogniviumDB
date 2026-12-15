use super::*;
use std::sync::atomic::AtomicBool;

#[derive(Debug, Clone, Copy)]
enum Output {
    Normal,
    Empty,
    Large,
    Capacity,
    Drift,
    Parent,
    Error,
    Panic,
}

#[derive(Debug)]
struct OptionsFactory {
    inner: Arc<ProbeFactory>,
    output: Output,
    changed: AtomicBool,
}

impl RetentionGenerationFactory for OptionsFactory {
    fn provider_id(&self) -> &ProviderId {
        &self.inner.id
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        !self.changed.load(Ordering::Relaxed) && self.inner.shares_parent_memory(memory)
    }
    fn canonicalize_options(&self, _: &[u8], _: Deadline) -> Result<Vec<u8>> {
        let call = self.inner.calls.fetch_add(1, Ordering::Relaxed);
        match self.output {
            Output::Normal => Ok(b"canonical-private-options".to_vec()),
            Output::Empty => Ok(Vec::new()),
            Output::Large => Ok(vec![0; MAX_RETENTION_CONFIG_BYTES + 1]),
            Output::Capacity => {
                let mut bytes = Vec::with_capacity(MAX_RETENTION_CONFIG_BYTES + 1);
                bytes.push(0);
                Ok(bytes)
            }
            Output::Drift => Ok(vec![call as u8]),
            Output::Parent => {
                self.changed.store(true, Ordering::Relaxed);
                Ok(vec![0])
            }
            Output::Error => Err(StableError::new("TEST_OPTIONS_FAILED", "injected")),
            Output::Panic => panic!("injected canonicalization unwind"),
        }
    }
    fn bind_configuration(
        &self,
        request: &RetentionBindRequest<'_>,
    ) -> Result<RetentionConfiguration> {
        self.inner.bind_configuration(request)
    }
    fn prepare_build(
        &self,
        request: &RetentionBuildRequest<'_>,
    ) -> Result<Box<dyn RetentionBuildAlgorithm>> {
        self.inner.prepare_build(request)
    }
    fn prepare_open(
        &self,
        request: &RetentionOpenRequest<'_>,
    ) -> Result<Box<dyn RetentionOpenAlgorithm>> {
        self.inner.prepare_open(request)
    }
}

fn setup(
    memory: &SharedMemoryBudget,
    output: Output,
) -> (RetentionFactoryRegistry, Arc<ProbeFactory>) {
    let inner = factory(memory, "test.options", Mode::Normal);
    let mut builder = RetentionFactoryRegistryBuilder::new(memory).unwrap();
    builder
        .register(Arc::new(OptionsFactory {
            inner: inner.clone(),
            output,
            changed: AtomicBool::new(false),
        }))
        .unwrap();
    (builder.freeze(), inner)
}

#[test]
fn canonical_owner_is_redacted_and_charged_until_last_owner() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let (registry, inner) = setup(&memory, Output::Normal);
    let baseline = memory.usage().used;
    let options = registry
        .canonicalize_options(&inner.id, b"input", Deadline::unbounded())
        .unwrap();
    assert_eq!(options.as_bytes(), b"canonical-private-options");
    assert!(!format!("{options:?}").contains("private"));
    assert_eq!(inner.calls.load(Ordering::Relaxed), 2);
    assert!(memory.usage().used > baseline + options.as_bytes().len());
    drop(registry);
    assert!(memory.usage().used > 0);
    drop(options);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn invalid_input_deadline_and_parent_denial_precede_normalizer_calls() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let (registry, inner) = setup(&memory, Output::Normal);
    let baseline = memory.usage().used;
    for input in [Vec::new(), vec![0; MAX_RETENTION_CONFIG_BYTES + 1]] {
        assert!(
            registry
                .canonicalize_options(&inner.id, &input, Deadline::unbounded())
                .is_err()
        );
    }
    assert!(
        registry
            .canonicalize_options(&inner.id, b"input", Deadline::after(Duration::ZERO))
            .is_err()
    );
    assert!(
        registry
            .canonicalize_options(
                &ProviderId::parse("missing").unwrap(),
                b"input",
                Deadline::unbounded()
            )
            .is_err()
    );
    let held = memory.reserve(memory.usage().limit - baseline - 1).unwrap();
    assert!(
        registry
            .canonicalize_options(&inner.id, b"input", Deadline::unbounded())
            .is_err()
    );
    assert_eq!(inner.calls.load(Ordering::Relaxed), 0);
    drop(held);
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn unsupported_default_is_explicit_and_refunds_prepaid_owner() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let inner = factory(&memory, "test.unsupported", Mode::Normal);
    let registry = registry(&memory, inner.clone());
    let baseline = memory.usage().used;
    assert_eq!(
        registry
            .canonicalize_options(&inner.id, b"input", Deadline::unbounded())
            .unwrap_err()
            .code,
        "RETENTION_OPTIONS_UNSUPPORTED"
    );
    assert_eq!(inner.calls.load(Ordering::Relaxed), 0);
    assert_eq!(memory.usage().used, baseline);
}

#[test]
fn oversized_capacity_nondeterminism_parent_drift_error_and_unwind_refund() {
    for output in [
        Output::Empty,
        Output::Large,
        Output::Capacity,
        Output::Drift,
        Output::Parent,
        Output::Error,
        Output::Panic,
    ] {
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let (registry, inner) = setup(&memory, output);
        let baseline = memory.usage().used;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            registry.canonicalize_options(&inner.id, b"input", Deadline::unbounded())
        }));
        if matches!(output, Output::Panic) {
            assert!(result.is_err());
        } else {
            let error = result.unwrap().unwrap_err();
            if matches!(output, Output::Error) {
                assert_eq!(error.code, "TEST_OPTIONS_FAILED");
            }
        }
        assert_eq!(memory.usage().used, baseline, "{output:?}");
    }
}
