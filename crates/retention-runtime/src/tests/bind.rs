use super::*;

fn bind_request(id: &ProviderId) -> RetentionBindRequest<'_> {
    RetentionBindRequest {
        provider: id,
        generation: Generation(1),
        base_seq: CommitSeq(3),
        options: b"private-options-never-log",
        delta: request(&descriptor(id.as_str())).delta,
        deadline: Deadline::unbounded(),
    }
}

#[test]
fn binding_owns_charged_canonical_identity_until_the_last_owner_drops() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "test.binding", Mode::Normal);
    let registry = registry(&memory, factory.clone());
    let baseline = memory.usage().used;
    let request = bind_request(&factory.id);
    assert!(!format!("{request:?}").contains("private-options"));
    let bound = registry.bind_configuration(request).unwrap();
    assert_eq!(bound.descriptor(), &descriptor(factory.id.as_str()));
    assert_eq!(bound.provider_config(), CONFIG);
    assert_eq!(bound.base_seq(), CommitSeq(3));
    assert!(!format!("{bound:?}").contains(std::str::from_utf8(CONFIG).unwrap()));
    assert_eq!(factory.calls.load(Ordering::Relaxed), 2);
    assert!(memory.usage().used > baseline + CONFIG.len());
    drop(registry);
    assert!(memory.usage().used > 0);
    drop(bound);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn invalid_binding_requests_and_memory_pressure_are_rejected_before_adapter_calls() {
    let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
    let factory = factory(&memory, "test.binding", Mode::Normal);
    let registry = registry(&memory, factory.clone());
    let missing = ProviderId::parse("not.registered").unwrap();
    let large = vec![b'x'; MAX_RETENTION_CONFIG_BYTES + 1];
    let baseline = memory.usage().used;
    for case in 0..7 {
        let mut request = bind_request(&factory.id);
        match case {
            0 => request.provider = &missing,
            1 => request.generation = Generation(0),
            2 => request.base_seq = CommitSeq(0),
            3 => request.options = b"",
            4 => request.options = &large,
            5 => request.deadline = Deadline::after(Duration::ZERO),
            6 => request.delta.maximum_batch_mutations = 0,
            _ => unreachable!(),
        }
        assert!(registry.bind_configuration(request).is_err(), "case {case}");
        assert_eq!(memory.usage().used, baseline);
        assert_eq!(factory.calls.load(Ordering::Relaxed), 0);
    }
    let competing = memory.reserve(memory.usage().limit - baseline - 1).unwrap();
    assert!(
        registry
            .bind_configuration(bind_request(&factory.id))
            .is_err()
    );
    assert_eq!(factory.calls.load(Ordering::Relaxed), 0);
    drop(competing);
    assert_eq!(memory.usage().used, baseline);
}

#[derive(Debug, Clone, Copy)]
enum Drift {
    Provider,
    Generation,
    EmptyConfig,
    LargeConfig,
    Digest,
    Capability,
    Format,
    Base,
    Parent,
    Error,
}

#[derive(Debug)]
struct DriftingBindingFactory {
    inner: Arc<ProbeFactory>,
    drift: Drift,
    changed: std::sync::atomic::AtomicBool,
}

impl RetentionGenerationFactory for DriftingBindingFactory {
    fn prepare_build(
        &self,
        request: &RetentionBuildRequest<'_>,
    ) -> Result<Box<dyn RetentionBuildAlgorithm>> {
        self.inner.prepare_build(request)
    }
    fn provider_id(&self) -> &ProviderId {
        &self.inner.id
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        !self.changed.load(Ordering::Relaxed) && self.inner.shares_parent_memory(memory)
    }
    fn bind_configuration(
        &self,
        request: &RetentionBindRequest<'_>,
    ) -> Result<RetentionConfiguration> {
        let mut value = self.inner.bind_configuration(request)?;
        match self.drift {
            Drift::Provider => value.descriptor.provider = ProviderId::parse("other").unwrap(),
            Drift::Generation => value.descriptor.generation = Generation(2),
            Drift::EmptyConfig => value.provider_config.clear(),
            Drift::LargeConfig => value.provider_config = vec![0; MAX_RETENTION_CONFIG_BYTES + 1],
            Drift::Digest => value.descriptor.config_digest = Digest::blake3(b"different"),
            Drift::Capability => value.descriptor.capabilities.capabilities.clear(),
            Drift::Format => value.descriptor.format.major = 99,
            Drift::Base => {}
            Drift::Parent => self.changed.store(true, Ordering::Relaxed),
            Drift::Error => return Err(StableError::new("TEST_BIND_FAILED", "injected")),
        }
        Ok(value)
    }
    fn prepare_open(
        &self,
        request: &RetentionOpenRequest<'_>,
    ) -> Result<Box<dyn RetentionOpenAlgorithm>> {
        self.inner.prepare_open(request)
    }
}

#[test]
fn adapter_identity_config_native_base_and_parent_drift_fail_closed_without_leaks() {
    for drift in [
        Drift::Provider,
        Drift::Generation,
        Drift::EmptyConfig,
        Drift::LargeConfig,
        Drift::Digest,
        Drift::Capability,
        Drift::Format,
        Drift::Base,
        Drift::Parent,
        Drift::Error,
    ] {
        let memory = SharedMemoryBudget::new(4 * 1024 * 1024);
        let inner = factory(
            &memory,
            "test.binding",
            if matches!(drift, Drift::Base) {
                Mode::WrongBase
            } else {
                Mode::Normal
            },
        );
        let wrapped = Arc::new(DriftingBindingFactory {
            inner: inner.clone(),
            drift,
            changed: std::sync::atomic::AtomicBool::new(false),
        });
        let mut builder = RetentionFactoryRegistryBuilder::new(&memory).unwrap();
        builder.register(wrapped).unwrap();
        let registry = builder.freeze();
        let baseline = memory.usage().used;
        let error = registry
            .bind_configuration(bind_request(&inner.id))
            .unwrap_err();
        if matches!(drift, Drift::Error) {
            assert_eq!(error.code, "TEST_BIND_FAILED");
        }
        assert_eq!(memory.usage().used, baseline, "{drift:?}");
        drop(registry);
        assert_eq!(memory.usage().used, 0);
    }
}
