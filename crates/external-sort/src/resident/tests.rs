use std::sync::Arc;
use std::time::Duration;

use cognivium_page_codec::CompressionProbeKey;
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use super::*;
use crate::{
    DuplicatePolicy, ExternalSorter, RunCodecKey, RunCompression, ScratchLimits, ScratchRoot,
    SortPolicy, SourceShape,
};

fn record(key: &str, value: &str) -> SortRecord {
    SortRecord::new(key.as_bytes().to_vec(), value.as_bytes().to_vec()).unwrap()
}
fn plan(records: &[SortRecord], policy: DuplicatePolicy) -> SortPlan {
    SortPlan::build(
        SourceShape {
            records: records.len() as u64,
            key_bytes: records.iter().map(|r| r.key().len() as u64).sum(),
            value_bytes: records.iter().map(|r| r.value().len() as u64).sum(),
            maximum_key_bytes: records
                .iter()
                .map(|r| r.key().len() as u32)
                .max()
                .unwrap_or(0),
            maximum_value_bytes: records
                .iter()
                .map(|r| r.value().len() as u32)
                .max()
                .unwrap_or(0),
        },
        SortPolicy {
            duplicate_policy: policy,
            ..Default::default()
        },
    )
    .unwrap()
}
fn create(plan: SortPlan, memory: &SharedMemoryBudget) -> Result<ResidentSorter> {
    let runtime = PageCodecRuntime::with_builtins(memory.clone())?;
    ResidentSorter::create_with_runtime(
        ExternalSortAdmissionPlan::build(plan, Some(&runtime))?,
        &runtime,
        memory,
        Deadline::unbounded(),
    )
}

#[test]
fn every_duplicate_policy_matches_actual_disk_output_and_source_order() {
    let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let scratch = ScratchRoot::open(
        directory.path(),
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        ScratchLimits::default(),
    )
    .unwrap();
    for (policy, input) in [
        (
            DuplicatePolicy::Reject,
            vec![record("z", "a"), record("a", "z"), record("m", "v")],
        ),
        (
            DuplicatePolicy::Reject,
            vec![record("z", "a"), record("z", "a")],
        ),
        (
            DuplicatePolicy::Identical,
            vec![record("z", "a"), record("a", "z"), record("z", "a")],
        ),
        (
            DuplicatePolicy::Identical,
            vec![record("z", "a"), record("z", "b")],
        ),
        (
            DuplicatePolicy::KeepFirst,
            vec![
                record("z", "1"),
                record("a", "a"),
                record("z", "2"),
                record("z", "3"),
            ],
        ),
        (
            DuplicatePolicy::KeepLast,
            vec![
                record("z", "1"),
                record("a", "a"),
                record("z", "2"),
                record("z", "3"),
            ],
        ),
    ] {
        let plan = plan(&input, policy);
        let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
        let mut resident = create(plan, &memory).unwrap();
        for r in input.iter().cloned() {
            resident.push(r).unwrap();
        }
        let resident = resident.finish();
        // Drop the resident owner after copying this small test oracle only.
        let actual = resident.map(|output| {
            (0..output.len())
                .map(|i| output.get(i).unwrap().clone())
                .collect::<Vec<_>>()
        });
        assert_eq!(memory.usage().used, 0);
        let mut disk = ExternalSorter::create(&scratch, plan, &memory, 0).unwrap();
        for r in input {
            disk.push(r).unwrap();
        }
        let disk = disk.finish().and_then(|output| {
            output
                .into_iter(Deadline::unbounded())?
                .collect::<Result<Vec<_>>>()
        });
        match (actual, disk) {
            (Ok(left), Ok(right)) => assert_eq!(left, right, "{policy:?}"),
            (Err(left), Err(right)) => assert_eq!(left.code, right.code, "{policy:?}"),
            other => panic!("resident/disk disagree: {other:?}"),
        }
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn empty_and_resident_output_hold_parent_until_last_lease_without_io() {
    for input in [vec![], vec![record("b", "2"), record("a", "1")]] {
        let plan = plan(&input, DuplicatePolicy::Reject);
        let parent = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
        let memory = parent.child(plan.maximum_operation_memory_bytes as usize);
        let mut sorter = create(plan, &memory).unwrap();
        let telemetry = sorter.io_telemetry();
        for r in input.iter().cloned() {
            sorter.push(r).unwrap();
        }
        let output = Arc::new(sorter.finish().unwrap());
        assert_eq!(output.len(), input.len());
        assert_eq!(output.is_empty(), input.is_empty());
        assert!(output.get(input.len()).is_none());
        let lease = output.clone();
        drop(output);
        assert_eq!(
            parent.usage().used,
            plan.maximum_operation_memory_bytes as usize
        );
        assert_eq!(telemetry.snapshot().unwrap(), Default::default());
        assert_eq!(lease.get(0).is_some(), !input.is_empty());
        drop(lease);
        assert_eq!(parent.usage().used, 0);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn actual_count_totals_and_maxima_must_reproduce_frozen_shape() {
    let input = vec![record("abc", "1"), record("d", "2")];
    let plan = plan(&input, DuplicatePolicy::Reject);
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let mut sorter = create(plan, &memory).unwrap();
    sorter.push(input[0].clone()).unwrap();
    assert!(sorter.finish().is_err());
    let mut sorter = create(plan, &memory).unwrap();
    sorter.push(record("aa", "1")).unwrap();
    sorter.push(record("bb", "2")).unwrap();
    assert!(sorter.finish().is_err()); // Same totals but wrong maximum key.
    let mut sorter = create(plan, &memory).unwrap();
    for r in input {
        sorter.push(r).unwrap();
    }
    assert!(sorter.push(record("a", "3")).is_err());
    drop(sorter);
    let mut sorter = create(plan, &memory).unwrap();
    assert!(sorter.push(record("abcd", "1")).is_err());
    assert!(sorter.push(record("a", "123")).is_err());
    drop(sorter);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn spare_capacity_cannot_escape_the_original_run_envelope() {
    let plan = plan(&[record("a", "1")], DuplicatePolicy::Reject);
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let mut sorter = create(plan, &memory).unwrap();
    let mut oversized = Vec::with_capacity(1024);
    oversized.push(b'a');
    let error = sorter
        .push(SortRecord {
            key: oversized,
            value: vec![b'1'],
        })
        .unwrap_err();
    assert_eq!(error.code, "EXTERNAL_SORT_LIMIT");
    assert_eq!(sorter.progress.records, 0);
    drop(sorter);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn insufficient_budget_and_multiple_runs_refuse_before_source() {
    let plan = plan(&[record("a", "1")], DuplicatePolicy::Reject);
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize - 1);
    assert!(create(plan, &memory).is_err());
    assert_eq!(memory.usage().used, 0);
    let multiple = SortPlan::build(
        SourceShape {
            records: 2,
            key_bytes: 2,
            value_bytes: 2,
            maximum_key_bytes: 1,
            maximum_value_bytes: 1,
        },
        SortPolicy {
            maximum_records_per_run: 1,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(!ResidentSorter::supports(multiple));
    let memory = SharedMemoryBudget::new(multiple.maximum_operation_memory_bytes as usize);
    assert!(create(multiple, &memory).is_err());
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn expired_create_push_and_finish_never_publish_an_output() {
    let input = vec![record("a", "1")];
    let plan = plan(&input, DuplicatePolicy::Reject);
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let runtime = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    let admission = ExternalSortAdmissionPlan::build(plan, Some(&runtime)).unwrap();
    assert!(
        ResidentSorter::create_with_runtime(
            admission,
            &runtime,
            &memory,
            Deadline::after(Duration::ZERO)
        )
        .is_err()
    );
    let mut sorter = create(plan, &memory).unwrap();
    sorter.deadline = Deadline::after(Duration::ZERO);
    assert!(sorter.push(input[0].clone()).is_err());
    drop(sorter);
    let mut sorter = create(plan, &memory).unwrap();
    sorter.push(input[0].clone()).unwrap();
    sorter.deadline = Deadline::after(Duration::ZERO);
    assert!(sorter.finish().is_err());
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn forged_admission_or_unknown_codec_does_not_bypass_validation() {
    let plan = plan(&[record("a", "1")], DuplicatePolicy::Reject);
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let runtime = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
    let mut admission = ExternalSortAdmissionPlan::build(plan, Some(&runtime)).unwrap();
    admission.main_memory_bytes -= 1;
    assert!(
        ResidentSorter::create_with_runtime(admission, &runtime, &memory, Deadline::unbounded())
            .is_err()
    );
    admission.main_memory_bytes += 1;
    admission.sort.initial_runs = 0;
    assert!(
        ResidentSorter::create_with_runtime(admission, &runtime, &memory, Deadline::unbounded())
            .is_err()
    );
    admission.sort = plan;
    admission.sort.policy.run_compression = RunCompression::Adaptive {
        codec: RunCodecKey::new(60_000, 1),
        probe: CompressionProbeKey::sampled_correlation(),
        minimum_savings_bps: 100,
    };
    assert!(
        ResidentSorter::create_with_runtime(admission, &runtime, &memory, Deadline::unbounded())
            .is_err()
    );
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn registered_adaptive_codecs_still_validate_without_encoding_resident_bytes() {
    for codec in [RunCodecKey::lz4_fast(), RunCodecKey::zstd_level1()] {
        let input = [record("b", "2"), record("a", "1")];
        let original = plan(&input, DuplicatePolicy::Reject);
        let plan = SortPlan::build(
            original.shape,
            SortPolicy {
                run_compression: RunCompression::Adaptive {
                    codec,
                    probe: CompressionProbeKey::sampled_correlation(),
                    minimum_savings_bps: 100,
                },
                ..original.policy
            },
        )
        .unwrap();
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let runtime = PageCodecRuntime::with_builtins(memory.clone()).unwrap();
        let admission = ExternalSortAdmissionPlan::build(plan, Some(&runtime)).unwrap();
        let mut sorter = ResidentSorter::create_with_runtime(
            admission,
            &runtime,
            &memory,
            Deadline::unbounded(),
        )
        .unwrap();
        let telemetry = sorter.io_telemetry();
        for r in input {
            sorter.push(r).unwrap();
        }
        let output = sorter.finish().unwrap();
        assert_eq!(output.get(0).unwrap().key(), b"a");
        assert_eq!(memory.usage().used, admission.main_memory_bytes as usize);
        assert_eq!(telemetry.snapshot().unwrap(), Default::default());
        drop(output);
        assert_eq!(memory.usage().used, 0);
    }
}

#[test]
fn frozen_record_slots_allocate_once_and_never_grow_during_ingestion() {
    let input: Vec<_> = (0..4096)
        .rev()
        .map(|index| record(&format!("{index:04}"), "x"))
        .collect();
    let plan = plan(&input, DuplicatePolicy::Reject);
    let memory = SharedMemoryBudget::new(plan.maximum_operation_memory_bytes as usize);
    let mut sorter = create(plan, &memory).unwrap();
    let pointer = sorter.records.as_ptr();
    let capacity = sorter.records.capacity();
    assert!(capacity >= input.len());
    for r in input {
        sorter.push(r).unwrap();
        assert_eq!(sorter.records.as_ptr(), pointer);
        assert_eq!(sorter.records.capacity(), capacity);
    }
    let output = sorter.finish().unwrap();
    assert_eq!(output.get(0).unwrap().key(), b"0000");
    assert_eq!(output.get(4095).unwrap().key(), b"4095");
    drop(output);
    assert_eq!(memory.usage().used, 0);
}
