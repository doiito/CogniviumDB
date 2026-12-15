use super::*;
use cognivium_index_api::{
    CapabilitySet, ConsistencyCapability, IndexVerificationReport, IndexWatermark, QueryCapability,
};
use cognivium_index_artifact_local::ArtifactLoadMemory;
use cognivium_index_catalog::GenerationRecord;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_types::Domain;

#[cfg(feature = "fault-injection")]
mod runtime;

fn directory() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

fn store(path: &Path, memory: &SharedMemoryBudget) -> LocalArtifactStore {
    LocalArtifactStore::open_with_resources(
        path,
        DeviceIoGovernor::new(Default::default()).unwrap(),
        ArtifactLoadMemory::new(memory.clone()),
    )
    .unwrap()
}

fn view() -> CatalogView {
    CatalogView {
        index: Arc::new(IndexCatalog::default()),
        retention: Arc::new(RetentionCatalog::default()),
        head: CommitSeq(900),
    }
}

fn index_record(id: &str, generation: u64) -> GenerationRecord {
    let config = vec![b'x'; 64 * 1024];
    let watermark = IndexWatermark {
        base_seq: CommitSeq(generation),
        delta_seq: CommitSeq(generation),
        schema_generation: Generation(1),
        policy_generation: Generation(1),
    };
    GenerationRecord {
        descriptor: IndexDescriptor {
            id: IndexId::parse(id).unwrap(),
            provider: ProviderId::parse("builtin.test").unwrap(),
            domain: Domain::Claim,
            capabilities: CapabilitySet {
                queries: BTreeSet::from([QueryCapability::Exact]),
                consistency: ConsistencyCapability::Synchronous,
                supports_pre_filter: true,
                supports_delete: true,
            },
            format: FormatVersion { major: 1, minor: 0 },
            generation: Generation(generation),
            config_digest: Digest::blake3(&config),
        },
        provider_config: config,
        state: LifecycleState::Ready,
        target_seq: CommitSeq(generation),
        watermark,
        artifact: Some(GenerationArtifact {
            manifest_digest: Digest::blake3(&generation.to_be_bytes()),
            encryption: None,
            watermark,
            total_bytes: 1,
            verification: IndexVerificationReport {
                checked_files: 1,
                ..Default::default()
            },
        }),
        activated_at: None,
        retired_at: None,
        reclaimed_at: None,
        failure_code: None,
    }
}

fn index_history(view: &CatalogView, count: u64, skip_first: bool) {
    let id = IndexId::parse("debt-pages").unwrap();
    for generation in 1..=count {
        view.index
            .publish_ready(index_record(id.as_str(), generation))
            .unwrap();
        view.index
            .activate(
                &id,
                Generation(generation),
                (generation > 1).then_some(Generation(generation - 1)),
                CommitSeq(generation),
            )
            .unwrap();
    }
    let generations = ((if skip_first { 2 } else { 1 })..count)
        .map(Generation)
        .collect::<Vec<_>>();
    for batch in generations.chunks(256) {
        view.index.reclaim(&id, batch, view.head).unwrap();
    }
}

fn retention_history(view: &CatalogView, count: u64) {
    for generation in 1..=count {
        let mut record =
            super::super::retention_catalog_tests::ready(generation, generation, generation);
        record.provider_config = vec![b'x'; 64 * 1024];
        record.descriptor.config_digest = Digest::blake3(&record.provider_config);
        view.retention.publish_ready(record).unwrap();
        view.retention
            .mark_failed(Generation(generation), "OPEN_IO")
            .unwrap();
    }
    let generations = (1..=count).map(Generation).collect::<Vec<_>>();
    for batch in generations.chunks(256) {
        view.retention.discard_failed(batch, view.head).unwrap();
    }
}

#[test]
fn both_domains_advance_bounded_pages_and_original_accounts_without_history_clones() {
    let root = directory();
    let parent = SharedMemoryBudget::new(16 * 1024 * 1024);
    let memory = parent.child(parent.usage().limit);
    let store = store(root.path(), &memory);
    // Keep actual startup admission intact; apply pressure only afterwards.
    let pressure = memory.reserve(memory.usage().limit - 256 * 1024).unwrap();
    let view = view();
    index_history(&view, 300, false);
    retention_history(&view, 270);
    let mut coordinator = Coordinator::new();
    let mut examined = 0;
    let mut matched = 0;
    for round in 0..3 {
        let mut work = work_budget(256, Deadline::unbounded()).unwrap();
        let allowance = work.remaining_candidates();
        let io = work.remaining_io_bytes();
        let report = coordinator
            .global(
                &view,
                &store,
                indexes::IndexStartupMode::WritableRecovery,
                &mut work,
            )
            .unwrap();
        assert!(report.examined <= 256);
        assert!(report.matched <= report.examined);
        assert_eq!(
            allowance - work.remaining_candidates(),
            report.examined + report.matched
        );
        assert_eq!(
            work.remaining_io_bytes(),
            io,
            "absent source reads no Manifest/payload"
        );
        assert_eq!(report.physical.physical_pending, 0);
        assert_eq!(report.physical.quarantined, 0);
        assert_eq!(report.physical.quarantined_bytes, 0);
        assert_eq!(report.scan_complete, round == 2);
        examined += report.examined;
        matched += report.matched;
        assert_eq!(parent.usage().used, memory.usage().used);
    }
    assert_eq!((examined, matched), (570, 569));
    drop(coordinator);
    assert_eq!(parent.usage().used, pressure.bytes());
    assert!(parent.usage().peak - pressure.bytes() < 160 * 1024);
    drop(pressure);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn earlier_new_debt_and_appended_tail_wait_for_next_fixed_upper_cycle() {
    let root = directory();
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = store(root.path(), &memory);
    let pressure = memory.reserve(memory.usage().limit - 256 * 1024).unwrap();
    let mut view = view();
    index_history(&view, 300, true);
    let mut coordinator = Coordinator::new();
    let mut run = |view: &CatalogView| {
        coordinator
            .global(
                view,
                &store,
                indexes::IndexStartupMode::WritableRecovery,
                &mut work_budget(256, Deadline::unbounded()).unwrap(),
            )
            .unwrap()
    };
    let first = run(&view);
    assert_eq!((first.examined, first.matched), (128, 127));
    view.index
        .reclaim(
            &IndexId::parse("debt-pages").unwrap(),
            &[Generation(1)],
            CommitSeq(901),
        )
        .unwrap();
    view.index
        .publish_ready(index_record("debt-pages", 301))
        .unwrap();
    view.head = CommitSeq(901);
    assert_eq!((run(&view).examined, run(&view).examined), (128, 44));
    let next = run(&view);
    assert_eq!((next.examined, next.matched), (128, 128));
    drop(coordinator);
    drop(pressure);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn scoped_slot_progresses_and_releases_completed_or_replaced_owners() {
    let root = directory();
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = store(root.path(), &memory);
    let pressure = memory.reserve(memory.usage().limit - 256 * 1024).unwrap();
    let view = view();
    index_history(&view, 300, false);
    let mut coordinator = Coordinator::new();
    let id = IndexId::parse("debt-pages").unwrap();
    let mut work = work_budget(256, Deadline::unbounded()).unwrap();
    let first = coordinator
        .scoped(
            &view,
            &store,
            &id,
            None,
            indexes::IndexStartupMode::WritableRecovery,
            &mut work,
        )
        .unwrap();
    assert_eq!(
        (first.examined, first.matched, first.scan_complete),
        (256, 256, false)
    );
    assert!(memory.usage().used > pressure.bytes());
    let mut work = work_budget(256, Deadline::unbounded()).unwrap();
    let last = coordinator
        .scoped(
            &view,
            &store,
            &id,
            None,
            indexes::IndexStartupMode::WritableRecovery,
            &mut work,
        )
        .unwrap();
    assert_eq!(
        (last.examined, last.matched, last.scan_complete),
        (44, 43, true)
    );
    assert_eq!(memory.usage().used, pressure.bytes());
    let mut work = work_budget(256, Deadline::unbounded()).unwrap();
    coordinator
        .scoped(
            &view,
            &store,
            &id,
            Some(view.head),
            indexes::IndexStartupMode::WritableRecovery,
            &mut work,
        )
        .unwrap();
    let mut work = work_budget(256, Deadline::unbounded()).unwrap();
    let other = coordinator
        .scoped(
            &view,
            &store,
            &IndexId::parse("absent").unwrap(),
            None,
            indexes::IndexStartupMode::WritableRecovery,
            &mut work,
        )
        .unwrap();
    assert_eq!((other.examined, other.matched), (0, 0));
    drop(pressure);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn selection_deadline_candidate_and_parent_refusal_have_zero_physical_io() {
    let root = directory();
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = store(root.path(), &memory);
    let pressure = memory.reserve(memory.usage().limit - 64 * 1024).unwrap();
    let view = view();
    index_history(&view, 3, false);
    let mut coordinator = Coordinator::new();
    for mut work in [
        ResourceBudget::new(0, 1, Deadline::unbounded()),
        ResourceBudget::new(512, 1, Deadline::after(Duration::ZERO)),
    ] {
        let before = store.range_read_snapshot();
        assert!(
            coordinator
                .global(
                    &view,
                    &store,
                    indexes::IndexStartupMode::WritableRecovery,
                    &mut work
                )
                .is_err()
        );
        assert_eq!(store.range_read_snapshot(), before);
        assert_eq!(memory.usage().used, pressure.bytes());
    }
    let held = memory
        .reserve(memory.usage().limit - memory.usage().used - 1)
        .unwrap();
    let mut work = work_budget(256, Deadline::unbounded()).unwrap();
    assert_eq!(
        coordinator
            .global(
                &view,
                &store,
                indexes::IndexStartupMode::WritableRecovery,
                &mut work
            )
            .unwrap_err()
            .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    drop(held);
    drop(pressure);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn immutable_startup_checks_all_pages_without_writes_or_per_page_budget_refill() {
    let root = directory();
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let store = store(root.path(), &memory);
    let pressure = memory.reserve(memory.usage().limit - 256 * 1024).unwrap();
    let view = view();
    index_history(&view, 600, false);
    retention_history(&view, 270);
    let read_only = LocalArtifactStore::open_existing_read_only_with_resources(
        root.path(),
        DeviceIoGovernor::new(Default::default()).unwrap(),
        ArtifactLoadMemory::new(memory.clone()),
    )
    .unwrap();
    let before = crate::engine::retention_catalog_tests::reclamation::disk_files(root.path());
    let report = Coordinator::new()
        .startup(
            &view,
            &read_only,
            indexes::IndexStartupMode::ImmutableReplica,
            Deadline::unbounded(),
        )
        .unwrap();
    assert_eq!(report.physical_pending, 0);
    assert_eq!(
        crate::engine::retention_catalog_tests::reclamation::disk_files(root.path()),
        before
    );
    assert_eq!(memory.usage().used, pressure.bytes());
    let key = ArtifactKey {
        index_id: IndexId::parse("debt-pages").unwrap(),
        generation: Generation(599),
    };
    let name = format!(
        "i-{}-g-{:020}",
        Digest::blake3(key.index_id.as_str().as_bytes()).value,
        key.generation.0
    );
    fs::create_dir(root.path().join("generations").join(name)).unwrap();
    let error = Coordinator::new()
        .startup(
            &view,
            &read_only,
            indexes::IndexStartupMode::ImmutableReplica,
            Deadline::unbounded(),
        )
        .unwrap_err();
    assert_eq!(error.code, "INDEX_RECLAIMED_ARTIFACT_PRESENT");
    drop(pressure);
    assert_eq!(memory.usage().used, 0);
    drop(store);
}
