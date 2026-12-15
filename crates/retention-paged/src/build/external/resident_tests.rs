use super::*;

fn build(
    source: RetentionExternalTableSource,
    policy: SortPolicy,
    workspace: &mut MemoryWorkspace,
) -> Result<RetentionExternalTableBuildReceipt> {
    let config = config();
    let planning = PageCodecRuntime::isolated_with_builtins();
    let expected = plan_external_retention_table(source.shape(), policy, config, &planning)?;
    let memory = SharedMemoryBudget::new(expected.maximum_combined_memory_bytes as usize);
    let resources = RetentionBuildResources::new(
        memory.clone(),
        PageCodecRuntime::with_builtins(memory.clone())?,
        LocatorScratchReadLimits {
            maximum_read_calls: 10_000,
            maximum_read_bytes: config.scratch.maximum_file_bytes,
        },
    )?;
    let directory = persistent_root();
    let scratch = ScratchRoot::open(
        directory.path(),
        DeviceIoGovernor::new(IoGovernorConfig::default())?,
        ScratchLimits::default(),
    )?;
    let result = build_external_retention_table(
        RetentionExternalTableBuildRequest {
            source,
            policy,
            config,
            expected,
            emergency_reserve_bytes: 0,
            deadline: Deadline::after(Duration::from_secs(10)),
        },
        &resources,
        &scratch,
        workspace,
    );
    assert_eq!(memory.usage().used, 0);
    assert!(memory.usage().peak <= expected.maximum_combined_memory_bytes as usize);
    assert!(
        std::fs::read_dir(directory.path())
            .unwrap()
            .next()
            .is_none()
    );
    result
}

pub(super) fn scrub(workspace: &MemoryWorkspace, records: u64) {
    let config = config();
    let mut budget = ResourceBudget::new(
        10_000,
        64 * 1024 * 1024,
        Deadline::after(Duration::from_secs(10)),
    );
    let report = scrub_retention_files(
        workspace.source("claim.tree"),
        workspace.source("claim.data"),
        PageCodecRuntime::isolated_with_builtins(),
        RetentionScrubConfig {
            tree: config.tree,
            data: config.data,
            tree_reads: TreeReadLimits {
                maximum_read_calls: 10_000,
                maximum_read_bytes: 64 * 1024 * 1024,
            },
            data_reads: DataReadLimits {
                maximum_read_calls: 10_000,
                maximum_read_bytes: 64 * 1024 * 1024,
            },
        },
        &mut budget,
    )
    .unwrap();
    assert!(report.full_file_pair);
    assert_eq!(report.checked_records, records);
}

#[test]
fn resident_and_multi_run_have_identical_final_bytes_and_full_scrub() {
    let _physical_build_permit = crate::test_load_admission::physical_build_permit();
    let opens = Arc::new(AtomicUsize::new(0));
    let source = profiled((0..17).rev().map(record).collect(), opens.clone());
    let mut resident_policy = policy();
    resident_policy.maximum_records_per_run = 64;
    let mut resident = MemoryWorkspace::default();
    let small = build(source.clone(), resident_policy, &mut resident).unwrap();
    assert_eq!(small.sort_io, Default::default());
    assert_eq!(opens.load(Ordering::Relaxed), 2);
    let mut external = MemoryWorkspace::default();
    let large = build(source, policy(), &mut external).unwrap();
    assert!(large.sort_io.runs_created > 1);
    assert!(large.sort_io.file_sync_calls > 0);
    assert_eq!(opens.load(Ordering::Relaxed), 3);
    assert_eq!(resident.finals, external.finals);
    assert_eq!(small.table, large.table);
    scrub(&resident, 17);
    scrub(&external, 17);
}

#[test]
fn empty_source_is_actually_rescanned_and_emits_valid_empty_pair_without_sort_io() {
    let _physical_build_permit = crate::test_load_admission::physical_build_permit();
    let opens = Arc::new(AtomicUsize::new(0));
    let source = profiled(vec![], opens.clone());
    let mut workspace = MemoryWorkspace::default();
    let receipt = build(source, policy(), &mut workspace).unwrap();
    assert_eq!(receipt.sort_io, Default::default());
    assert_eq!(receipt.source_records, 0);
    assert_eq!(opens.load(Ordering::Relaxed), 2);
    assert_eq!(workspace.finals.len(), 2);
    assert!(workspace.scratch.is_empty());
    scrub(&workspace, 0);
}

#[derive(Debug)]
struct ChangedSource {
    profiled: Vec<RetentionRecord>,
    actual: Vec<RetentionRecord>,
    opens: Arc<AtomicUsize>,
}
impl RetentionExternalRecordSource for ChangedSource {
    fn scan(&self, deadline: Deadline, sink: &mut RetentionExternalRecordSink<'_>) -> Result<()> {
        let records = if self.opens.fetch_add(1, Ordering::Relaxed) == 0 {
            &self.profiled
        } else {
            &self.actual
        };
        for record in records {
            deadline.check()?;
            if !sink(record.clone())? {
                break;
            }
        }
        Ok(())
    }
}

#[test]
fn changed_empty_count_duplicate_or_table_fail_before_any_final_emission() {
    let _physical_build_permit = crate::test_load_admission::physical_build_permit();
    for (before, after) in [
        (vec![], vec![record(0)]),
        (vec![record(0)], vec![]),
        (vec![record(0), record(1)], vec![record(0), record(0)]),
        (
            vec![record(0)],
            vec![table_record(RetentionTable::Schedule, 0)],
        ),
    ] {
        let opens = Arc::new(AtomicUsize::new(0));
        let source = profile_external_retention_source(
            RetentionTable::Claim,
            103,
            Arc::new(ChangedSource {
                profiled: before,
                actual: after,
                opens: opens.clone(),
            }),
            Deadline::after(Duration::from_secs(10)),
        )
        .unwrap();
        let mut workspace = MemoryWorkspace::default();
        assert!(build(source, policy(), &mut workspace).is_err());
        assert_eq!(opens.load(Ordering::Relaxed), 2);
        assert!(workspace.finals.is_empty());
        assert!(workspace.scratch.is_empty());
    }
}
