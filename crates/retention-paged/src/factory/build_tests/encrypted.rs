use super::*;
use crate::encrypted_test_support::{Keys, protection};

#[test]
fn encrypted_scratch_factory_derives_the_requested_generation_and_preserves_frozen_fees() {
    let fixture = Fixture::with_sort_mode_in(false, 64 * 1024 * 1024, true, &std::env::temp_dir());
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(&fixture)));
    if let Err(payload) = outcome {
        let path = fixture._root.keep();
        eprintln!(
            "retained encrypted retention factory fixture: {}",
            path.display()
        );
        std::panic::resume_unwind(payload);
    }
}

fn run(fixture: &Fixture) {
    let trace = crate::test_stage_trace::TestStageTrace::new(
        "encrypted-scratch-factory",
        "durable",
        fixture._root.path(),
    );
    let event = |stage: &'static str, error: Option<&str>| {
        trace.event(
            stage,
            Some(fixture.deadline),
            fixture.source.calls.load(Ordering::Relaxed),
            error,
        )
    };
    event("start", None);
    let keys = Arc::new(Keys {
        generation: fixture.seed.key.generation.0,
        ..Default::default()
    });
    let factory = PagedRetentionFactory::new(fixture.factory.resources.clone())
        .unwrap()
        .with_build_services(fixture.factory.build.clone().unwrap())
        .unwrap()
        .with_scratch_encryption(protection(keys.clone(), 999));
    let mut registry = RetentionFactoryRegistryBuilder::new(&fixture.memory).unwrap();
    registry.register(Arc::new(factory)).unwrap();
    let registry = registry.freeze();
    let baseline = fixture.memory.usage().used;
    let plain = fixture.prepare().unwrap();
    event("plain-planned", None);
    let prepared = registry
        .prepare_build(fixture.request(), fixture.verification.clone())
        .unwrap();
    event("encrypted-planned", None);
    assert_eq!(plain.plan().workspace, prepared.plan().workspace);
    assert!(
        plain.plan().maximum_external_scratch_bytes
            < prepared.plan().maximum_external_scratch_bytes
    );
    let native = crate::provider::plan_paged_retention_open(
        &fixture.descriptor,
        &fixture.wire,
        fixture.factory.resources.codecs(),
    )
    .unwrap();
    let resources = crate::build::RetentionBuildResources::new(
        fixture.memory.clone(),
        fixture.factory.resources.codecs().clone(),
        fixture.factory.build.as_ref().unwrap().locator_reads,
    )
    .unwrap()
    .with_scratch_encryption(protection(keys.clone(), keys.generation));
    let source = crate::build::profile_retention_generation_source(
        fixture.source.clone(),
        &fixture.memory,
        fixture.deadline,
    )
    .unwrap();
    let expected = crate::build::plan_external_retention_generation(
        &source.tables,
        fixture.factory.build.as_ref().unwrap().policies,
        native.config.generation,
        &resources,
    )
    .unwrap();
    assert_eq!(
        prepared.plan().maximum_operation_memory_bytes,
        expected
            .maximum_combined_memory_bytes
            .max(native.memory.retained_bytes + native.memory.verify_operation_peak_bytes,)
    );
    assert_eq!(
        prepared.plan().maximum_external_scratch_bytes,
        expected.maximum_external_scratch_bytes
    );
    assert_eq!(keys.generates.load(Ordering::Relaxed), 0);
    event("caps-checked", None);
    let mut short = fixture.request();
    short.limits.maximum_external_scratch_bytes =
        prepared.plan().maximum_external_scratch_bytes - 1;
    assert!(
        registry
            .prepare_build(short, fixture.verification.clone())
            .is_err()
    );
    let mut short = fixture.request();
    short.limits.maximum_combined_device_bytes = prepared.plan().maximum_combined_device_bytes - 1;
    assert!(
        registry
            .prepare_build(short, fixture.verification.clone())
            .is_err()
    );
    assert_eq!(keys.generates.load(Ordering::Relaxed), 0);
    // The source and producer are the real frozen Paged implementation. This
    // control isolates sort protection; encrypted workspace is a later owner.
    let io = fixture
        .governor
        .observe_scoped_operation(
            &fixture.memory,
            cognivium_resource_governor::DeviceIoOperationLimits {
                maximum_admitted_data_bytes: 512 * 1024 * 1024,
                maximum_metadata_operations: 100_000,
            },
            fixture.deadline,
        )
        .unwrap();
    event("publish-start", None);
    let result = io.run(|| prepared.publish_and_open(&fixture.store));
    event(
        "publish-end",
        result.as_ref().err().map(|error| error.code.as_str()),
    );
    if trace.enabled() {
        eprintln!(
            "ENCRYPTED_RETENTION_IO {:?} generates={} decrypts={}",
            io.receipt(),
            keys.generates.load(Ordering::Relaxed),
            keys.decrypts.load(Ordering::Relaxed)
        );
    }
    let built = result.unwrap();
    assert!(built.opened().verification.full_artifact);
    let observation = built.proof().physical_observation.unwrap();
    assert!(observation.scratch_runs_created > 4);
    assert_eq!(observation.scratch_workspaces_created, 4);
    assert_eq!(observation.scratch_workspaces_removed, 4);
    assert!(keys.generates.load(Ordering::Relaxed) > 4);
    assert!(keys.decrypts.load(Ordering::Relaxed) > 4);
    let mut request = fixture.request();
    request.limits.maximum_operation_memory_bytes = expected
        .maximum_combined_memory_bytes
        .max(native.memory.retained_bytes + native.memory.verify_operation_peak_bytes)
        - 1;
    assert!(
        registry
            .prepare_build(request, fixture.verification.clone())
            .is_err()
    );
    drop(built);
    drop(plain);
    drop(source);
    drop(io);
    assert_eq!(fixture.memory.usage().used, baseline);
    event("complete", None);
}
