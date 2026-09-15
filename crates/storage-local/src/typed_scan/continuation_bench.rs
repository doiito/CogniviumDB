//! Opt-in persistent-filesystem A/B for bounded typed continuation I/O.
use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use cognivium_common::Result;
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, StorageEngine,
};
use cognivium_storage_columnar::{
    ColumnCodecRegistry, PayloadCompression, TypedColumnProjector, TypedColumnSelection,
    TypedColumnValue, TypedField, TypedPredicate, TypedPredicateAlgorithmKey,
    TypedPredicateOperator, TypedProjectionSchema, TypedProjectionSource, TypedProjectorKey,
    TypedValueKind,
};
use cognivium_testkit::benchmark::{
    command, distribution, paired_change_ci95, process_io_counters, report_from_env, write_report,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::{Value, json};

use super::TypedSnapshotScanRequest;
use crate::{LocalStorage, LocalStorageConfig, StorageResources};

const RECORDS: usize = 4_096;
const PAGE_ROWS: usize = 128;
const PAYLOAD_BYTES: usize = 256;
const SAMPLES: usize = 30;

#[derive(Debug)]
struct FirstByteProjector;

impl TypedColumnProjector for FirstByteProjector {
    fn key(&self) -> TypedProjectorKey {
        TypedProjectorKey::new(910, 1)
    }

    fn scratch_memory_bound(
        &self,
        _: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
    ) -> Result<usize> {
        Ok(0)
    }

    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> Result<()> {
        output.push(Some(TypedColumnValue::UnsignedInteger(
            source.payload.first().copied().unwrap_or_default().into(),
        )));
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum CodecCase {
    Raw,
    Lz4,
    Zstd,
}

impl CodecCase {
    const fn name(self) -> &'static str {
        match self {
            Self::Raw => "raw",
            Self::Lz4 => "adaptive_lz4_fast",
            Self::Zstd => "adaptive_zstd_level_1",
        }
    }

    const fn codec(self) -> PayloadCompression {
        match self {
            Self::Raw => PayloadCompression::Raw,
            Self::Lz4 => PayloadCompression::AdaptiveLz4Fast,
            Self::Zstd => PayloadCompression::AdaptiveZstdLevel1,
        }
    }
}

#[derive(Clone, Copy, Default)]
struct ReadEvidence {
    source_calls: u64,
    source_bytes: u64,
    cursor_skipped_groups: u64,
    cursor_skipped_rows: u64,
    source_early_stops: u64,
}

impl ReadEvidence {
    fn from_receipt(receipt: &super::TypedSnapshotScanReceipt) -> Self {
        Self {
            source_calls: receipt
                .candidate_source
                .source_calls
                .saturating_add(receipt.authority.operation.source_calls),
            source_bytes: receipt
                .candidate_source
                .source_completed_bytes
                .saturating_add(receipt.authority.operation.source_completed_bytes),
            cursor_skipped_groups: receipt.cursor_skipped_file_groups,
            cursor_skipped_rows: receipt.cursor_skipped_file_rows,
            source_early_stops: receipt.candidate_source_early_stops,
        }
    }

    fn add(&mut self, value: Self) {
        self.source_calls = self.source_calls.saturating_add(value.source_calls);
        self.source_bytes = self.source_bytes.saturating_add(value.source_bytes);
        self.cursor_skipped_groups = self
            .cursor_skipped_groups
            .saturating_add(value.cursor_skipped_groups);
        self.cursor_skipped_rows = self
            .cursor_skipped_rows
            .saturating_add(value.cursor_skipped_rows);
        self.source_early_stops = self
            .source_early_stops
            .saturating_add(value.source_early_stops);
    }

    fn json(self) -> Value {
        json!({
            "source_calls":self.source_calls,
            "source_bytes":self.source_bytes,
            "cursor_skipped_groups":self.cursor_skipped_groups,
            "cursor_skipped_rows":self.cursor_skipped_rows,
            "source_early_stops":self.source_early_stops,
        })
    }
}

#[test]
#[ignore = "requires new COGNIVIUM_TYPED_CONTINUATION_REPORT and persistent COGNIVIUM_TYPED_CONTINUATION_ROOT"]
fn persistent_typed_continuation_ab() {
    let root = fs::canonicalize(
        std::env::var_os("COGNIVIUM_TYPED_CONTINUATION_ROOT")
            .expect("persistent typed continuation root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_TYPED_CONTINUATION_REPORT").unwrap();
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
        "paired alternating warm reads; no cache drop, host exclusivity, or physical-HDD claim"
    );
    environment["crc32"] =
        serde_json::to_value(cognivium_common::checksum::process_kernel().info()).unwrap();
    let cases = [CodecCase::Raw, CodecCase::Lz4, CodecCase::Zstd]
        .into_iter()
        .map(|codec| run_case(&root, codec))
        .collect::<Vec<_>>();
    write_report(
        report,
        &json!({
            "schema":"cognivium-typed-continuation-persistent-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "records":RECORDS,
            "row_group_rows":64,
            "page_candidate_rows":PAGE_ROWS,
            "payload_bytes":PAYLOAD_BYTES,
            "samples_per_mode":SAMPLES,
            "alternating_paired_order":true,
            "timed_scope":"production LocalTypedSnapshot full rescan or second continuation page; setup and process counter reads excluded",
            "invariants":"second page equals the same ResourceID slice of the atomic authority oracle; K+1 lookahead; decoded row-group cache bypassed",
            "cases":cases,
        }),
    )
    .unwrap();
}

fn run_case(root: &Path, codec: CodecCase) -> Value {
    let directory = tempfile::Builder::new()
        .prefix(&format!("typed-continuation-{}-", codec.name()))
        .tempdir_in(root)
        .unwrap();
    let codecs = codecs();
    let mut config = LocalStorageConfig::default();
    config.columnar.row_group_rows = 64;
    config.columnar.max_cached_row_groups = 1;
    config.columnar.max_cached_row_group_bytes = 1;
    config.columnar.payload_compression = codec.codec();
    let storage = LocalStorage::open_with_resources(
        directory.path(),
        config.clone(),
        resources(&config, codecs.clone()),
    )
    .unwrap();
    let mutations = (0..RECORDS)
        .map(|index| Mutation {
            resource_id: id(index),
            type_url: "typed.continuation.bench".into(),
            schema_version: 1,
            operation: MutationOperation::Put,
            payload: payload(index),
        })
        .collect();
    let prepared = storage.prepare(&MutationBatch { mutations }).unwrap();
    storage
        .publish(
            prepared,
            CommitReceipt {
                commit_seq: CommitSeq(1),
                durable_lsn: 1,
            },
        )
        .unwrap();
    storage.checkpoint(CommitSeq(1)).unwrap();
    let snapshot = storage.typed_snapshot(CommitSeq(1)).unwrap();
    let atomic_request = request(&codecs, RECORDS, RECORDS, 8 * 1024 * 1024);
    let page_request = request(&codecs, RECORDS, PAGE_ROWS, 512 * 1024);
    let first = snapshot.scan_page(&page_request, None).unwrap();
    let continuation = first.next.clone().unwrap();
    assert_eq!(continuation.after(), &id(PAGE_ROWS - 1));
    drop(first);

    let mut elapsed = [Vec::new(), Vec::new()];
    let mut evidence = [ReadEvidence::default(), ReadEvidence::default()];
    let mut process_calls = [0u64; 2];
    let mut process_physical = [0u64; 2];
    for sample in 0..SAMPLES {
        for mode in [sample % 2, (sample + 1) % 2] {
            let process_before = process_io_counters();
            let started = Instant::now();
            if mode == 0 {
                let result = snapshot.scan(&atomic_request).unwrap();
                assert_eq!(result.rows.len(), RECORDS);
                assert_eq!(result.rows[PAGE_ROWS].resource_id, id(PAGE_ROWS));
                evidence[mode].add(ReadEvidence::from_receipt(&result.receipt));
                black_box(result.rows.len());
            } else {
                let result = snapshot
                    .scan_page(&page_request, Some(&continuation))
                    .unwrap();
                assert_eq!(result.rows.len(), PAGE_ROWS);
                assert_eq!(result.rows.first().unwrap().resource_id, id(PAGE_ROWS));
                assert_eq!(
                    result.rows.last().unwrap().resource_id,
                    id(PAGE_ROWS * 2 - 1)
                );
                assert!(result.receipt.cursor_skipped_file_groups >= 2);
                assert!(result.receipt.candidate_source_early_stops >= 1);
                evidence[mode].add(ReadEvidence::from_receipt(&result.receipt));
                black_box(result.rows.len());
            }
            elapsed[mode].push(u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX));
            if let (Some(before), Some(after)) = (process_before, process_io_counters()) {
                process_calls[mode] = process_calls[mode]
                    .saturating_add(after.read_write_calls[0] - before.read_write_calls[0]);
                process_physical[mode] = process_physical[mode]
                    .saturating_add(after.storage_bytes[0] - before.storage_bytes[0]);
            }
        }
    }
    assert!(evidence[1].source_calls < evidence[0].source_calls);
    assert!(evidence[1].source_bytes < evidence[0].source_bytes);
    let relative = paired_change_ci95(&elapsed[0], &elapsed[1]);
    assert!(relative["upper"].as_f64().unwrap() < 0.0);
    json!({
        "codec":codec.name(),
        "atomic_full_rescan":{
            "latency":distribution(&elapsed[0]),
            "read":evidence[0].json(),
            "process_read_calls":process_calls[0],
            "process_physical_read_bytes":process_physical[0],
        },
        "second_continuation_page":{
            "latency":distribution(&elapsed[1]),
            "read":evidence[1].json(),
            "process_read_calls":process_calls[1],
            "process_physical_read_bytes":process_physical[1],
        },
        "continuation_relative_latency_change_ci95":relative,
    })
}

fn codecs() -> Arc<ColumnCodecRegistry> {
    let mut codecs = ColumnCodecRegistry::with_builtins();
    codecs
        .typed_projections_mut()
        .register_projector(Arc::new(FirstByteProjector))
        .unwrap();
    codecs
        .typed_projections_mut()
        .register_schema(
            TypedProjectionSchema::new(
                911,
                1,
                1,
                TypedProjectorKey::new(910, 1),
                "typed.continuation.bench",
                1,
                1,
                vec![TypedField {
                    field_id: 1,
                    name: "first_byte".into(),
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

fn resources(config: &LocalStorageConfig, codecs: Arc<ColumnCodecRegistry>) -> StorageResources {
    let isolated = StorageResources::isolated(config).unwrap();
    StorageResources::new_with_memory_domains(
        isolated.retained_memory().clone(),
        isolated.columnar_read_memory().clone(),
        isolated.metadata_memory().clone(),
        codecs,
        DeviceIoGovernor::new(Default::default()).unwrap(),
    )
}

fn request(
    codecs: &ColumnCodecRegistry,
    physical: usize,
    unique: usize,
    result_bytes: usize,
) -> TypedSnapshotScanRequest {
    TypedSnapshotScanRequest {
        selection: TypedColumnSelection::from_schema(
            codecs.typed_projections().schema(911, 1).unwrap(),
            1,
        )
        .unwrap(),
        predicate: TypedPredicate::compare(
            TypedPredicateAlgorithmKey::scalar_v1(),
            TypedPredicateOperator::GreaterOrEqual,
            TypedColumnValue::UnsignedInteger(0),
        )
        .unwrap(),
        max_physical_candidates: physical,
        max_candidate_id_bytes: physical.saturating_mul(32),
        max_unique_candidates: unique,
        point_batch_rows: 128,
        max_authority_materialized_bytes: 16 * 1024 * 1024,
        max_projector_memory_bytes: 1_024,
        max_result_rows: unique,
        max_result_bytes: result_bytes,
        deadline: None,
        observer: None,
    }
}

fn id(index: usize) -> ResourceId {
    ResourceId::parse(format!("typed-{index:08}")).unwrap()
}

fn payload(index: usize) -> Vec<u8> {
    let mut value = vec![(index % 251) as u8; PAYLOAD_BYTES];
    value[..8].copy_from_slice(&(index as u64).to_le_bytes());
    value
}
