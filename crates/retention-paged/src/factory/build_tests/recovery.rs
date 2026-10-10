use std::collections::BTreeSet;
use std::path::Path;
use std::sync::OnceLock;

use cognivium_index_artifact_local::ArtifactLoadMemory;
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoOperationReceipt};

use super::*;

fn limits(metadata: u64) -> DeviceIoOperationLimits {
    DeviceIoOperationLimits {
        maximum_admitted_data_bytes: 512 * 1024 * 1024,
        maximum_metadata_operations: metadata,
    }
}

fn debt(root: &Path, prefix: &str) -> usize {
    std::fs::read_dir(root)
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(prefix)
        })
        .count()
}

fn preserve_generation(fixture: &Fixture) -> ArtifactManifest {
    let mut seed = fixture.seed.clone();
    seed.key.index_id = cognivium_types::IndexId::parse("preserved").unwrap();
    fixture
        .store
        .inner
        .publish(
            seed,
            BTreeMap::from([("data.bin".into(), b"keep".to_vec())]),
        )
        .unwrap()
}

fn recover(fixture: &Fixture, preserved: &ArtifactManifest) {
    let scratch = &fixture.factory.build.as_ref().unwrap().scratch;
    let was_published = fixture.store.contains(&fixture.seed.key).unwrap();
    let small = fixture
        .governor
        .observe_scoped_operation(&fixture.memory, limits(1), fixture.deadline)
        .unwrap();
    assert_eq!(
        small
            .run(|| scratch.reconcile(&fixture.memory))
            .unwrap_err()
            .code,
        "IO_OPERATION_LIMIT"
    );
    assert_eq!(small.seal().unwrap().metadata_operations, 1);
    let recovery = fixture
        .governor
        .observe_scoped_operation(&fixture.memory, limits(10_000), fixture.deadline)
        .unwrap();
    let (scratch_report, store) = recovery
        .run(|| {
            let report = scratch.reconcile(&fixture.memory)?;
            let store = LocalArtifactStore::open_with_resources(
                fixture._root.path().join("artifacts"),
                fixture.governor.clone(),
                ArtifactLoadMemory::new(fixture.memory.clone()),
            )?;
            Ok((report, store))
        })
        .unwrap();
    let receipt = recovery.seal().unwrap();
    assert!(receipt.metadata_operations > 1 && receipt.metadata_operations <= 10_000);
    assert_eq!(receipt.completed_unclassified_bytes, 0);
    assert_eq!(scratch_report.validation_passes, 1);
    assert_eq!(scratch_report.mutation_passes, 1);
    assert_eq!(
        debt(&fixture._root.path().join("scratch"), ".cognivium-sort-"),
        0
    );
    assert_eq!(
        debt(&fixture._root.path().join("artifacts/staging"), "build-"),
        0
    );
    assert_eq!(store.contains(&fixture.seed.key).unwrap(), was_published);
    assert_eq!(
        store
            .open(&preserved.body.seed.key, &preserved.manifest_digest)
            .unwrap()
            .files["data.bin"],
        b"keep"
    );
    assert_eq!(
        recovery.receipt().unwrap(),
        receipt,
        "subsequent ordinary reads do not alter the cleanup receipt"
    );
}

#[test]
fn exhausted_metadata_builds_leave_owned_debt_then_reconcile_under_a_new_account() {
    for external in [false, true] {
        metadata_cutoff_matrix(external);
    }
}

fn metadata_cutoff_matrix(external: bool) {
    let reference = super::scoped_io::build_receipt_for(Fixture::with_sort_mode(
        false,
        64 * 1024 * 1024,
        external,
    ));
    let limits = (1..=32)
        .chain([64, 128, 256, reference.metadata_operations - 1])
        .filter(|limit| *limit < reference.metadata_operations)
        .collect::<BTreeSet<_>>();
    let mut staging_seen = false;
    let mut scratch_seen = false;
    let mut published_seen = false;
    for metadata in limits {
        let fixture = Fixture::with_sort_mode(false, 64 * 1024 * 1024, external);
        let preserved = preserve_generation(&fixture);
        let operation = fixture
            .governor
            .observe_scoped_operation(&fixture.memory, self::limits(metadata), fixture.deadline)
            .unwrap();
        let result = operation.run(|| fixture.prepare()?.publish_and_open(&fixture.store));
        assert!(
            result.is_err(),
            "metadata cutoff {metadata} cannot complete"
        );
        let original = operation.seal().unwrap();
        assert!(original.metadata_operations <= metadata);
        assert!(original.admitted_data_bytes <= 512 * 1024 * 1024);
        staging_seen |= debt(&fixture._root.path().join("artifacts/staging"), "build-") > 0;
        scratch_seen |= debt(&fixture._root.path().join("scratch"), ".cognivium-sort-") > 0;
        published_seen |= fixture.store.contains(&fixture.seed.key).unwrap();
        recover(&fixture, &preserved);
        assert_eq!(operation.receipt().unwrap(), original);
        let memory = fixture.memory.clone();
        drop((result, operation, fixture));
        assert_eq!(memory.usage().used, 0, "cutoff {metadata}");
    }
    assert!(staging_seen, "exercise actual staging cleanup debt");
    assert_eq!(
        scratch_seen, external,
        "actual multi-run debt must remain covered; resident sort creates none"
    );
    assert!(
        published_seen,
        "late final-open failure must not lead cleanup to delete a published generation"
    );
}

#[derive(Debug)]
struct DelayedReplay {
    source: Arc<Source>,
    calls: AtomicUsize,
    expiry: OnceLock<Deadline>,
    trace: crate::test_stage_trace::TestStageTrace,
}

impl RetentionGenerationSource for DelayedReplay {
    fn authority(&self) -> &RetentionAuthorityBinding {
        self.source.authority()
    }
    fn shares_parent_memory(&self, memory: &SharedMemoryBudget) -> bool {
        self.source.shares_parent_memory(memory)
    }
    fn scan_table(
        &self,
        table: RetentionTable,
        deadline: Deadline,
        sink: &mut RetentionExternalRecordSink<'_>,
    ) -> Result<()> {
        if self.calls.fetch_add(1, Ordering::Relaxed) == 4 {
            let expiry = self.expiry.get().expect("set after profile");
            self.trace.event("first_replay", Some(*expiry), 5, None);
            while expiry.check().is_ok() {
                std::thread::sleep(Duration::from_millis(10));
            }
            self.trace
                .event("replay_wait_expired", Some(*expiry), 5, None);
        }
        self.source.scan_table(table, deadline, sink)
    }
}

#[test]
fn actual_build_scope_expiry_keeps_debt_recoverable_without_extending_the_old_deadline() {
    for external in [false, true] {
        scope_expiry(external);
    }
}

fn scope_expiry(external: bool) {
    let fixture = Fixture::with_sort_mode(false, 64 * 1024 * 1024, external);
    let preserved = preserve_generation(&fixture);
    let source = Arc::new(DelayedReplay {
        source: fixture.source.clone(),
        calls: AtomicUsize::new(0),
        expiry: OnceLock::new(),
        trace: crate::test_stage_trace::TestStageTrace::new(
            "factory::build_tests::recovery::actual_build_scope_expiry_keeps_debt_recoverable_without_extending_the_old_deadline",
            if external { "external" } else { "resident" },
            fixture._root.path(),
        ),
    });
    let mut request = fixture.request();
    request.source = source.clone();
    let prepared = fixture
        .registry
        .prepare_build(request, fixture.verification.clone())
        .unwrap();
    assert_eq!(source.calls.load(Ordering::Relaxed), 4);
    source.trace.event("profile_complete", None, 4, None);
    let deadline = Deadline::after(Duration::from_secs(1));
    source.expiry.set(deadline).unwrap();
    source.trace.event("scope_start", Some(deadline), 4, None);
    let operation = fixture
        .governor
        .observe_scoped_operation(&fixture.memory, limits(100_000), deadline)
        .unwrap();
    let result = operation.run(|| prepared.publish_and_open(&fixture.store));
    source.trace.event(
        "publication_return",
        Some(deadline),
        source.calls.load(Ordering::Relaxed),
        result.as_ref().err().map(|error| error.code.as_str()),
    );
    if source.trace.enabled() {
        let receipt = operation.receipt();
        let receipt = serde_json::json!({
            "root": fixture._root.path(),
            "receipt": receipt.as_ref().ok(),
            "error": receipt.as_ref().err().map(|error| error.code.as_str()),
        });
        eprintln!("RETENTION_TEST_RECEIPT {receipt}");
    }
    assert!(result.is_err());
    let error = result.as_ref().unwrap_err();
    assert_eq!(error.code, "IO_OPERATION_DEADLINE");
    assert!(error.retryable);
    assert!(source.calls.load(Ordering::Relaxed) > 4);
    let original: DeviceIoOperationReceipt = operation.seal().unwrap();
    assert!(original.metadata_operations > 0);
    assert!(debt(&fixture._root.path().join("artifacts/staging"), "build-") > 0);
    assert_eq!(
        debt(&fixture._root.path().join("scratch"), ".cognivium-sort-") > 0,
        external
    );
    assert!(!fixture.store.contains(&fixture.seed.key).unwrap());
    recover(&fixture, &preserved);
    source.trace.event(
        "recovery_complete",
        Some(deadline),
        source.calls.load(Ordering::Relaxed),
        None,
    );
    assert_eq!(operation.receipt().unwrap(), original);
    let memory = fixture.memory.clone();
    drop((source, result, operation, fixture));
    assert_eq!(memory.usage().used, 0);
}
