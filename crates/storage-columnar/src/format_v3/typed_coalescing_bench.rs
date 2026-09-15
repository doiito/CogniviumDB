//! Opt-in same-process persistent A/B for fragmented and coalesced typed-pack reads.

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
    TypedColumnSelection, TypedColumnValue, TypedField, TypedProjectionSchema,
    TypedProjectionSource, TypedProjectorKey, TypedValueKind,
};

const ROWS: usize = 128;
const VALUE_BYTES: usize = 32;
const SAMPLES: usize = 30;
const ITERATIONS: usize = 512;
const FRAGMENTED_MAX_EXTENT_BYTES: usize = 128;

#[derive(Debug)]
struct NarrowProjector;

impl TypedColumnProjector for NarrowProjector {
    fn key(&self) -> TypedProjectorKey {
        TypedProjectorKey::new(93, 1)
    }

    fn project(
        &self,
        source: TypedProjectionSource<'_>,
        _: &TypedProjectionSchema,
        output: &mut Vec<Option<TypedColumnValue>>,
    ) -> cognivium_common::Result<()> {
        output.push(Some(TypedColumnValue::UnsignedInteger(
            source.payload.len() as u64,
        )));
        output.push(Some(TypedColumnValue::Utf8String(
            String::from_utf8(source.payload.to_vec()).unwrap(),
        )));
        Ok(())
    }
}

#[test]
#[ignore = "requires COGNIVIUM_TYPED_COALESCING_ROOT and a new persistent COGNIVIUM_TYPED_COALESCING_REPORT"]
fn persistent_typed_pack_coalescing_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_TYPED_COALESCING_ROOT")
            .expect("persistent benchmark root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let implementation_status = command(
        "git",
        &[
            "status",
            "--short",
            "--",
            "Cargo.toml",
            "Cargo.lock",
            "crates/common",
            "crates/storage-columnar",
            "crates/testkit",
        ],
    )
    .unwrap();
    assert!(
        implementation_status.is_empty(),
        "relevant implementation tree must be clean"
    );
    let (report, mut environment) = report_from_env("COGNIVIUM_TYPED_COALESCING_REPORT").unwrap();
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
        .prefix("typed-coalescing-ab-")
        .tempdir_in(&root)
        .unwrap();
    let path = directory.path().join("narrow.cvseg");
    let coalesced_limits = ColumnarLimits {
        row_group_rows: ROWS,
        ..ColumnarLimits::default()
    };
    let mut fragmented_limits = coalesced_limits.clone();
    fragmented_limits.payload_page_bytes = FRAGMENTED_MAX_EXTENT_BYTES;
    fragmented_limits.max_read_extent_bytes = FRAGMENTED_MAX_EXTENT_BYTES;
    fragmented_limits.validate().unwrap();
    let codecs = codecs();
    let mut encoder =
        SortedSegmentEncoder::new_with_codecs(coalesced_limits.clone(), codecs.clone()).unwrap();
    for row in rows() {
        encoder.push(row).unwrap();
    }
    let (encoded, _) = encoder.finish().unwrap();
    let pack_bytes = typed_pack_bytes(&encoded);
    assert!(pack_bytes > FRAGMENTED_MAX_EXTENT_BYTES);
    assert!(pack_bytes <= crate::typed::MAX_COALESCED_TYPED_PACK_BYTES);
    let mut output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    output.write_all(&encoded).unwrap();
    output.sync_all().unwrap();
    drop(output);

    let fragmented_source = Arc::new(PersistentSource::open(&path));
    let coalesced_source = Arc::new(PersistentSource::open(&path));
    let fragmented = reader(
        fragmented_source.clone(),
        encoded.len(),
        fragmented_limits,
        codecs.clone(),
    );
    let coalesced = reader(
        coalesced_source.clone(),
        encoded.len(),
        coalesced_limits,
        codecs.clone(),
    );
    fragmented.verify().unwrap();
    coalesced.verify().unwrap();
    let selection =
        TypedColumnSelection::from_schema(codecs.typed_projections().schema(94, 1).unwrap(), 1)
            .unwrap();
    let fragmented_oracle = fragmented.read_typed_physical_column(&selection).unwrap();
    let coalesced_oracle = coalesced.read_typed_physical_column(&selection).unwrap();
    assert_eq!(fragmented_oracle.groups, coalesced_oracle.groups);
    assert_eq!(fragmented_oracle.receipt.fragmented_pack_groups, 1);
    assert_eq!(fragmented_oracle.receipt.pack_read_calls, 3);
    assert_eq!(coalesced_oracle.receipt.coalesced_pack_groups, 1);
    assert_eq!(coalesced_oracle.receipt.pack_read_calls, 1);
    drop(fragmented_oracle);
    drop(coalesced_oracle);

    let mut fragmented_samples = Samples::new();
    let mut coalesced_samples = Samples::new();
    for sample in 0..SAMPLES {
        let order = if sample % 2 == 0 { [0, 1] } else { [1, 0] };
        for mode in order {
            let (reader, source, samples) = if mode == 0 {
                (&fragmented, &fragmented_source, &mut fragmented_samples)
            } else {
                (&coalesced, &coalesced_source, &mut coalesced_samples)
            };
            samples.measure(reader, source, &selection);
        }
    }
    assert_eq!(
        fragmented_samples.source_calls.unwrap(),
        (ITERATIONS * 3) as u64
    );
    assert_eq!(coalesced_samples.source_calls.unwrap(), ITERATIONS as u64);
    assert_eq!(fragmented.cache_usage().unwrap().lazy_decode_memory.used, 0);
    assert_eq!(coalesced.cache_usage().unwrap().lazy_decode_memory.used, 0);

    write_report(
        report,
        &json!({
            "schema":"cognivium-typed-pack-coalescing-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "implementation_status":implementation_status,
            "environment":environment,
            "rows":ROWS,
            "pack_bytes":pack_bytes,
            "samples_per_arm":SAMPLES,
            "iterations_per_sample":ITERATIONS,
            "fragmented_max_extent_bytes":FRAGMENTED_MAX_EXTENT_BYTES,
            "coalesced_max_extent_bytes":crate::typed::MAX_COALESCED_TYPED_PACK_BYTES,
            "timed_scope":"warm persistent production typed-column reads only; fixture creation, sync, open, verify, receipt extraction and oracle checks excluded",
            "qualification":"persistent ext4 virtual-disk causal regression only; not exclusive physical HDD or native architecture certification",
            "fragmented":fragmented_samples.report(),
            "coalesced":coalesced_samples.report(),
            "paired_wall_change_coalesced_vs_fragmented":paired_change_ci95(&fragmented_samples.wall, &coalesced_samples.wall),
            "paired_cpu_change_coalesced_vs_fragmented":paired_change_ci95(&fragmented_samples.cpu, &coalesced_samples.cpu),
            "source_call_reduction_fraction":1.0 - coalesced_samples.source_calls.unwrap() as f64 / fragmented_samples.source_calls.unwrap() as f64,
            "source_byte_change_fraction":coalesced_samples.source_bytes.unwrap() as f64 / fragmented_samples.source_bytes.unwrap() as f64 - 1.0,
        }),
    )
    .unwrap();
}

struct Samples {
    wall: Vec<u64>,
    cpu: Vec<u64>,
    process_calls: Vec<u64>,
    physical_bytes: Vec<u64>,
    source_calls: Option<u64>,
    source_bytes: Option<u64>,
}

impl Samples {
    fn new() -> Self {
        Self {
            wall: Vec::with_capacity(SAMPLES),
            cpu: Vec::with_capacity(SAMPLES),
            process_calls: Vec::with_capacity(SAMPLES),
            physical_bytes: Vec::with_capacity(SAMPLES),
            source_calls: None,
            source_bytes: None,
        }
    }

    fn measure(
        &mut self,
        reader: &SegmentReader,
        source: &PersistentSource,
        selection: &TypedColumnSelection,
    ) {
        let before_process = process_io_counters();
        let before_cpu = current_thread_schedstat().unwrap();
        let before_usage = source.usage();
        let start = Instant::now();
        for _ in 0..ITERATIONS {
            let result = reader.read_typed_physical_column(selection).unwrap();
            let TypedColumnGroupState::Projected(values) = &result.groups[0].state else {
                panic!("typed projection unexpectedly required fallback")
            };
            std::hint::black_box(values);
        }
        let elapsed = start.elapsed().as_nanos() as u64;
        let cpu = thread_schedstat_delta(before_cpu, current_thread_schedstat().unwrap())
            .unwrap()
            .execution_ns;
        let usage = source.usage();
        let (process_calls, physical_bytes) = process_delta(before_process, process_io_counters());
        self.wall.push(elapsed);
        self.cpu.push(cpu);
        self.process_calls.push(process_calls);
        self.physical_bytes.push(physical_bytes);
        set_constant(
            &mut self.source_calls,
            usage.read_calls - before_usage.read_calls,
        );
        set_constant(
            &mut self.source_bytes,
            usage.read_bytes - before_usage.read_bytes,
        );
    }

    fn report(&self) -> serde_json::Value {
        arm_report(
            &self.wall,
            &self.cpu,
            &self.process_calls,
            &self.physical_bytes,
            self.source_calls.unwrap(),
            self.source_bytes.unwrap(),
        )
    }
}

fn reader(
    source: Arc<PersistentSource>,
    bytes: usize,
    limits: ColumnarLimits,
    codecs: Arc<ColumnCodecRegistry>,
) -> SegmentReader {
    SegmentReader::open_source_region_with_cache_and_codecs(
        source,
        0..bytes as u64,
        limits.clone(),
        ReadCachePool::from_limits(&limits).unwrap(),
        codecs,
    )
    .unwrap()
}

fn codecs() -> Arc<ColumnCodecRegistry> {
    let mut codecs = ColumnCodecRegistry::with_builtins();
    codecs
        .typed_projections_mut()
        .register_projector(Arc::new(NarrowProjector))
        .unwrap();
    codecs
        .typed_projections_mut()
        .register_schema(
            TypedProjectionSchema::new(
                94,
                1,
                1,
                TypedProjectorKey::new(93, 1),
                "typed.coalescing.bench",
                1,
                1,
                vec![
                    TypedField {
                        field_id: 1,
                        name: "payload_bytes".into(),
                        kind: TypedValueKind::UnsignedInteger,
                        nullable: false,
                        max_value_bytes: 8,
                    },
                    TypedField {
                        field_id: 2,
                        name: "payload".into(),
                        kind: TypedValueKind::Utf8String,
                        nullable: false,
                        max_value_bytes: VALUE_BYTES,
                    },
                ],
            )
            .unwrap(),
        )
        .unwrap();
    Arc::new(codecs)
}

fn rows() -> Vec<PhysicalRow> {
    (0..ROWS)
        .map(|index| PhysicalRow {
            resource_id: ResourceId::parse(format!("row-{index:06}")).unwrap(),
            commit_seq: CommitSeq(index as u64 + 1),
            type_url: "typed.coalescing.bench".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![b'a' + (index % 26) as u8; VALUE_BYTES],
        })
        .collect()
}

fn typed_pack_bytes(bytes: &[u8]) -> usize {
    let start = bytes
        .windows(8)
        .position(|window| window == b"CVTPPK01")
        .unwrap();
    let count = u32::from_le_bytes(bytes[start + 16..start + 20].try_into().unwrap()) as usize;
    let entry = start + 64 + (count - 1) * 96;
    let offset = u64::from_le_bytes(bytes[entry + 56..entry + 64].try_into().unwrap()) as usize;
    let length = u64::from_le_bytes(bytes[entry + 64..entry + 72].try_into().unwrap()) as usize;
    offset + length + 44
}
