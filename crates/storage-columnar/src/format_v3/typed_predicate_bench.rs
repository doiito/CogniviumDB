//! Opt-in persistent-file A/B for typed full-column and statistics-pruned scans.

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::time::Instant;

use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, paired_change_ci95, process_io_counters, report_from_env,
    thread_schedstat_delta, write_report,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::json;

use super::typed_bench_support::{PersistentSource, arm_report, process_delta, set_constant};
use crate::{
    ByteSource, ColumnCodecRegistry, ColumnarLimits, PhysicalRow, ReadCachePool, RowOperation,
    SegmentReader, SortedSegmentEncoder, TypedColumnGroupState, TypedColumnProjector,
    TypedColumnSelection, TypedColumnValue, TypedField, TypedPredicate, TypedPredicateAlgorithmKey,
    TypedPredicateGroupState, TypedPredicateOperator, TypedPredicateScanReceipt,
    TypedPredicateScanRequest, TypedProjectionSchema, TypedProjectionSource, TypedProjectorKey,
    TypedValueKind,
};

const GROUP_ROWS: usize = 64;
const GROUPS: usize = 64;
const MATCHING_GROUPS: usize = 2;
const SAMPLES: usize = 30;
const ITERATIONS: usize = 128;

#[derive(Debug)]
struct BucketProjector;

impl TypedColumnProjector for BucketProjector {
    fn key(&self) -> TypedProjectorKey {
        TypedProjectorKey::new(93, 1)
    }

    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> cognivium_common::Result<()> {
        output.push(Some(TypedColumnValue::UnsignedInteger(u64::from(
            source.payload[0],
        ))));
        Ok(())
    }
}

#[test]
#[ignore = "requires COGNIVIUM_TYPED_PREDICATE_ROOT and a new persistent COGNIVIUM_TYPED_PREDICATE_REPORT"]
fn persistent_statistics_pruning_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_TYPED_PREDICATE_ROOT")
            .expect("persistent predicate root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_TYPED_PREDICATE_REPORT").unwrap();
    environment["data_mount"] = json!(
        command(
            "findmnt",
            &[
                "-T",
                root.to_str().unwrap(),
                "-n",
                "-o",
                "SOURCE,FSTYPE,TARGET"
            ]
        )
        .unwrap()
    );
    environment["cache_state"] = json!(
        "paired alternating warm positioned reads; no cache drop, host exclusivity, or physical-HDD certification"
    );
    environment["crc32"] =
        serde_json::to_value(cognivium_common::checksum::process_kernel().info()).unwrap();

    let directory = tempfile::Builder::new()
        .prefix("typed-predicate-ab-")
        .tempdir_in(&root)
        .unwrap();
    let path = directory.path().join("groups.cvseg");
    let limits = ColumnarLimits {
        row_group_rows: GROUP_ROWS,
        ..ColumnarLimits::default()
    };
    let codecs = codecs();
    let mut encoder =
        SortedSegmentEncoder::new_with_codecs(limits.clone(), codecs.clone()).unwrap();
    for row in rows() {
        encoder.push(row).unwrap();
    }
    let (encoded, _) = encoder.finish().unwrap();
    let mut output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    output.write_all(&encoded).unwrap();
    output.sync_all().unwrap();
    drop(output);

    let baseline_source = Arc::new(PersistentSource::open(&path));
    let pruned_source = Arc::new(PersistentSource::open(&path));
    let baseline_reader = SegmentReader::open_source_region_with_cache_and_codecs(
        baseline_source.clone(),
        0..encoded.len() as u64,
        limits.clone(),
        ReadCachePool::from_limits(&limits).unwrap(),
        codecs.clone(),
    )
    .unwrap();
    let pruned_reader = SegmentReader::open_source_region_with_cache_and_codecs(
        pruned_source.clone(),
        0..encoded.len() as u64,
        limits.clone(),
        ReadCachePool::from_limits(&limits).unwrap(),
        codecs.clone(),
    )
    .unwrap();
    let selection =
        TypedColumnSelection::from_schema(codecs.typed_projections().schema(94, 1).unwrap(), 1)
            .unwrap();
    let predicate = TypedPredicate::compare(
        TypedPredicateAlgorithmKey::scalar_v1(),
        TypedPredicateOperator::GreaterOrEqual,
        TypedColumnValue::UnsignedInteger((GROUPS - MATCHING_GROUPS) as u64),
    )
    .unwrap();
    let request = TypedPredicateScanRequest::new(
        selection.clone(),
        predicate.clone(),
        MATCHING_GROUPS * GROUP_ROWS,
    )
    .unwrap();

    let mut baseline_ns = Vec::with_capacity(SAMPLES);
    let mut pruned_ns = Vec::with_capacity(SAMPLES);
    let mut baseline_cpu_ns = Vec::with_capacity(SAMPLES);
    let mut pruned_cpu_ns = Vec::with_capacity(SAMPLES);
    let mut baseline_process_reads = Vec::with_capacity(SAMPLES);
    let mut pruned_process_reads = Vec::with_capacity(SAMPLES);
    let mut baseline_process_physical = Vec::with_capacity(SAMPLES);
    let mut pruned_process_physical = Vec::with_capacity(SAMPLES);
    let mut baseline_calls = None;
    let mut baseline_bytes = None;
    let mut pruned_calls = None;
    let mut pruned_bytes = None;
    let mut pruning_receipt = None;

    for sample in 0..SAMPLES {
        let order = if sample % 2 == 0 { [0, 1] } else { [1, 0] };
        for mode in order {
            let source: &PersistentSource = if mode == 0 {
                &baseline_source
            } else {
                &pruned_source
            };
            let before_usage = source.usage();
            let before_process = process_io_counters();
            let before_cpu = current_thread_schedstat().unwrap();
            let start = Instant::now();
            if mode == 0 {
                for _ in 0..ITERATIONS {
                    let result = baseline_reader
                        .read_typed_physical_column(&selection)
                        .unwrap();
                    let mut matches = 0usize;
                    for group in &result.groups {
                        let TypedColumnGroupState::Projected(values) = &group.state else {
                            panic!("baseline unexpectedly required fallback")
                        };
                        matches += values
                            .iter()
                            .filter(|value| {
                                codecs
                                    .typed_predicates()
                                    .evaluate(&predicate, value.as_ref())
                                    .unwrap()
                            })
                            .count();
                    }
                    assert_eq!(matches, MATCHING_GROUPS * GROUP_ROWS);
                    std::hint::black_box(result);
                }
            } else {
                for _ in 0..ITERATIONS {
                    let result = pruned_reader
                        .scan_typed_physical_predicate(&request)
                        .unwrap();
                    assert_eq!(
                        result.receipt.rows_matched,
                        (MATCHING_GROUPS * GROUP_ROWS) as u64
                    );
                    assert_eq!(
                        result
                            .groups
                            .iter()
                            .filter(|group| matches!(
                                group.state,
                                TypedPredicateGroupState::PrunedByStatistics
                            ))
                            .count(),
                        GROUPS - MATCHING_GROUPS
                    );
                    set_receipt(&mut pruning_receipt, result.receipt);
                    std::hint::black_box(result);
                }
            }
            let elapsed = start.elapsed().as_nanos() as u64;
            let cpu = thread_schedstat_delta(before_cpu, current_thread_schedstat().unwrap())
                .unwrap()
                .execution_ns;
            let after_usage = source.usage();
            let calls = after_usage.read_calls - before_usage.read_calls;
            let bytes = after_usage.read_bytes - before_usage.read_bytes;
            let (process_calls, physical_bytes) =
                process_delta(before_process, process_io_counters());
            let slots = if mode == 0 {
                (
                    &mut baseline_ns,
                    &mut baseline_cpu_ns,
                    &mut baseline_process_reads,
                    &mut baseline_process_physical,
                    &mut baseline_calls,
                    &mut baseline_bytes,
                )
            } else {
                (
                    &mut pruned_ns,
                    &mut pruned_cpu_ns,
                    &mut pruned_process_reads,
                    &mut pruned_process_physical,
                    &mut pruned_calls,
                    &mut pruned_bytes,
                )
            };
            slots.0.push(elapsed);
            slots.1.push(cpu);
            slots.2.push(process_calls);
            slots.3.push(physical_bytes);
            set_constant(slots.4, calls);
            set_constant(slots.5, bytes);
        }
    }
    let baseline_bytes = baseline_bytes.unwrap();
    let pruned_bytes = pruned_bytes.unwrap();
    assert!(pruned_bytes < baseline_bytes);
    let receipt = pruning_receipt.unwrap();
    write_report(
        report,
        &json!({
            "schema":"cognivium-typed-statistics-pruning-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "rows":GROUPS * GROUP_ROWS,
            "row_groups":GROUPS,
            "rows_per_group":GROUP_ROWS,
            "matching_groups":MATCHING_GROUPS,
            "samples_per_mode":SAMPLES,
            "iterations_per_sample":ITERATIONS,
            "modes":["selected_column_all_groups","statistics_pruned_physical_scan"],
            "timed_scope":"warm persistent positioned reads plus production integrity/decode/predicate evaluation; fixture creation, sync, reader open, metrics extraction and oracle checks excluded",
            "qualification":"persistent ext4 virtual-disk regression only; not exclusive physical HDD or native ARM64 certification",
            "baseline":arm_report(&baseline_ns, &baseline_cpu_ns, &baseline_process_reads, &baseline_process_physical, baseline_calls.unwrap(), baseline_bytes),
            "statistics_pruned":arm_report(&pruned_ns, &pruned_cpu_ns, &pruned_process_reads, &pruned_process_physical, pruned_calls.unwrap(), pruned_bytes),
            "single_scan_receipt":receipt_json(receipt),
            "paired_wall_change_pruned_vs_baseline":paired_change_ci95(&baseline_ns, &pruned_ns),
            "paired_cpu_change_pruned_vs_baseline":optional_paired_change(&baseline_cpu_ns, &pruned_cpu_ns),
            "backend_byte_reduction_fraction":1.0 - pruned_bytes as f64 / baseline_bytes as f64,
            "source_call_reduction_fraction":1.0 - pruned_calls.unwrap() as f64 / baseline_calls.unwrap() as f64,
        }),
    )
    .unwrap();
}

fn codecs() -> Arc<ColumnCodecRegistry> {
    let mut codecs = ColumnCodecRegistry::with_builtins();
    codecs
        .typed_projections_mut()
        .register_projector(Arc::new(BucketProjector))
        .unwrap();
    codecs
        .typed_projections_mut()
        .register_schema(
            TypedProjectionSchema::new(
                94,
                1,
                1,
                TypedProjectorKey::new(93, 1),
                "typed.predicate.bench",
                1,
                1,
                vec![TypedField {
                    field_id: 1,
                    name: "bucket".into(),
                    kind: TypedValueKind::UnsignedInteger,
                    nullable: false,
                    max_value_bytes: 8,
                }],
            )
            .unwrap(),
        )
        .unwrap();
    Arc::new(codecs)
}

fn rows() -> impl Iterator<Item = PhysicalRow> {
    (0..GROUPS * GROUP_ROWS).map(|index| PhysicalRow {
        resource_id: ResourceId::parse(format!("row-{index:08}")).unwrap(),
        commit_seq: CommitSeq(index as u64 + 1),
        type_url: "typed.predicate.bench".into(),
        schema_version: 1,
        operation: RowOperation::Put,
        payload: vec![(index / GROUP_ROWS) as u8; 16],
    })
}

fn set_receipt(slot: &mut Option<TypedPredicateScanReceipt>, value: TypedPredicateScanReceipt) {
    if let Some(previous) = slot {
        assert_eq!(*previous, value);
    } else {
        *slot = Some(value);
    }
}

fn receipt_json(receipt: TypedPredicateScanReceipt) -> serde_json::Value {
    json!({
        "groups_considered":receipt.groups_considered,
        "groups_pruned_by_statistics":receipt.groups_pruned_by_statistics,
        "groups_evaluated":receipt.groups_evaluated,
        "groups_requiring_fallback":receipt.groups_requiring_fallback,
        "rows_tested":receipt.rows_tested,
        "rows_matched":receipt.rows_matched,
        "statistics_read_calls":receipt.statistics_read_calls,
        "statistics_read_bytes":receipt.statistics_read_bytes,
        "value_directory_read_calls":receipt.value.directory_read_calls,
        "value_directory_read_bytes":receipt.value.directory_read_bytes,
        "value_read_calls":receipt.value.value_read_calls,
        "value_read_bytes":receipt.value.value_read_bytes,
        "maximum_statistics_decode_admitted_bytes":receipt.maximum_statistics_decode_admitted_bytes,
        "maximum_value_decode_admitted_bytes":receipt.value.maximum_decode_admitted_bytes,
        "maximum_candidate_admitted_bytes":receipt.maximum_candidate_admitted_bytes,
        "retained_candidate_bytes":receipt.retained_candidate_bytes,
    })
}

fn optional_paired_change(old: &[u64], new: &[u64]) -> serde_json::Value {
    if old.iter().chain(new).all(|value| *value > 0) {
        paired_change_ci95(old, new)
    } else {
        json!({
            "available":false,
            "reason":"at least one thread schedstat delta was zero at counter resolution"
        })
    }
}
