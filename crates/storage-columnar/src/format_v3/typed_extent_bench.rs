//! Opt-in persistent-file A/B for typed whole-pack and selected-extent reads.

use std::fs::{File, OpenOptions};
use std::io::{Error, ErrorKind, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use cognivium_testkit::benchmark::{
    command, current_thread_schedstat, distribution, paired_change_ci95, process_io_counters,
    report_from_env, thread_schedstat_delta, write_report,
};
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::{Value, json};

use crate::typed::decode_projection_pack;
use crate::{
    ByteSource, ByteSourceUsage, ColumnCodecRegistry, ColumnarLimits, PhysicalRow, ReadCachePool,
    RowOperation, SegmentReader, SortedSegmentEncoder, TypedColumnGroupState, TypedColumnProjector,
    TypedColumnSelection, TypedColumnValue, TypedField, TypedProjectionSchema,
    TypedProjectionSource, TypedProjectorKey, TypedValueKind,
};

const ROWS: usize = 256;
const STRING_FIELDS: usize = 8;
const STRING_BYTES: usize = 512;
const SAMPLES: usize = 30;
const ITERATIONS: usize = 16;

#[derive(Debug)]
struct PersistentSource {
    file: File,
    length: u64,
    calls: AtomicU64,
    bytes: AtomicU64,
}

impl PersistentSource {
    fn open(path: &Path) -> Self {
        let file = OpenOptions::new().read(true).open(path).unwrap();
        let length = file.metadata().unwrap().len();
        Self {
            file,
            length,
            calls: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }
}

impl ByteSource for PersistentSource {
    fn len(&self) -> u64 {
        self.length
    }

    fn read_exact_at(&self, offset: u64, mut output: &mut [u8]) -> std::io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let requested = output.len() as u64;
        if offset
            .checked_add(requested)
            .is_none_or(|end| end > self.length)
        {
            return Err(Error::new(ErrorKind::UnexpectedEof, "source range"));
        }
        let mut position = offset;
        while !output.is_empty() {
            match self.file.read_at(output, position) {
                Ok(0) => return Err(Error::new(ErrorKind::UnexpectedEof, "short read")),
                Ok(read) => {
                    self.bytes.fetch_add(read as u64, Ordering::Relaxed);
                    position += read as u64;
                    output = &mut output[read..];
                }
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn backend_name(&self) -> &'static str {
        "persistent-typed-extent-benchmark"
    }

    fn usage(&self) -> ByteSourceUsage {
        ByteSourceUsage {
            read_calls: self.calls.load(Ordering::Relaxed),
            read_bytes: self.bytes.load(Ordering::Relaxed),
            ..ByteSourceUsage::default()
        }
    }
}

#[derive(Debug)]
struct WideProjector;

impl TypedColumnProjector for WideProjector {
    fn key(&self) -> TypedProjectorKey {
        TypedProjectorKey::new(91, 1)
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
        for chunk in source
            .payload
            .chunks_exact(STRING_BYTES)
            .take(STRING_FIELDS)
        {
            output.push(Some(TypedColumnValue::Utf8String(
                String::from_utf8(chunk.to_vec()).unwrap(),
            )));
        }
        Ok(())
    }
}

#[test]
#[ignore = "requires COGNIVIUM_TYPED_EXTENT_ROOT and a new persistent COGNIVIUM_TYPED_EXTENT_REPORT"]
fn persistent_typed_extent_ab() {
    let root = std::fs::canonicalize(
        std::env::var_os("COGNIVIUM_TYPED_EXTENT_ROOT").expect("persistent root required"),
    )
    .unwrap();
    assert!(!root.starts_with("/tmp") && !root.starts_with("/dev/shm"));
    let filesystem = command("stat", &["-f", "--format=%T", root.to_str().unwrap()]).unwrap();
    assert!(filesystem != "tmpfs" && filesystem != "ramfs");
    let (report, mut environment) = report_from_env("COGNIVIUM_TYPED_EXTENT_REPORT").unwrap();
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
        .prefix("typed-extent-ab-")
        .tempdir_in(&root)
        .unwrap();
    let path = directory.path().join("wide.cvseg");
    let limits = ColumnarLimits {
        row_group_rows: ROWS,
        ..ColumnarLimits::default()
    };
    let codecs = codecs();
    let mut encoder =
        SortedSegmentEncoder::new_with_codecs(limits.clone(), codecs.clone()).unwrap();
    for row in rows() {
        encoder.push(row).unwrap();
    }
    let (encoded, stats) = encoder.finish().unwrap();
    let (pack_offset, pack_length) = typed_pack_range(&encoded);
    assert_eq!(stats.typed_projection_encoded_bytes, pack_length);
    let mut output = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&path)
        .unwrap();
    output.write_all(&encoded).unwrap();
    output.sync_all().unwrap();
    drop(output);

    let full_source = PersistentSource::open(&path);
    let selective_source = Arc::new(PersistentSource::open(&path));
    let reader = SegmentReader::open_source_region_with_cache_and_codecs(
        selective_source.clone(),
        0..encoded.len() as u64,
        limits.clone(),
        ReadCachePool::from_limits(&limits).unwrap(),
        codecs.clone(),
    )
    .unwrap();
    let selection =
        TypedColumnSelection::from_schema(codecs.typed_projections().schema(92, 1).unwrap(), 1)
            .unwrap();
    let mut full_ns = Vec::with_capacity(SAMPLES);
    let mut selective_ns = Vec::with_capacity(SAMPLES);
    let mut full_cpu_ns = Vec::with_capacity(SAMPLES);
    let mut selective_cpu_ns = Vec::with_capacity(SAMPLES);
    let mut full_process_reads = Vec::with_capacity(SAMPLES);
    let mut selective_process_reads = Vec::with_capacity(SAMPLES);
    let mut full_process_physical = Vec::with_capacity(SAMPLES);
    let mut selective_process_physical = Vec::with_capacity(SAMPLES);
    let mut full_calls = None;
    let mut full_bytes = None;
    let mut selective_calls = None;
    let mut selective_bytes = None;
    for sample in 0..SAMPLES {
        let order = if sample % 2 == 0 { [0, 1] } else { [1, 0] };
        for mode in order {
            let before_process = process_io_counters();
            let before_cpu = current_thread_schedstat().unwrap();
            let before_usage = if mode == 0 {
                full_source.usage()
            } else {
                selective_source.usage()
            };
            let start = Instant::now();
            if mode == 0 {
                for _ in 0..ITERATIONS {
                    let mut pack = vec![0_u8; pack_length];
                    full_source
                        .read_exact_at(pack_offset as u64, &mut pack)
                        .unwrap();
                    let decoded = decode_projection_pack(
                        &pack,
                        ROWS,
                        crate::typed::MAX_TYPED_FIELDS,
                        limits.max_column_bytes,
                    )
                    .unwrap();
                    assert_eq!(decoded.columns[0].values.len(), ROWS);
                    std::hint::black_box(decoded);
                }
            } else {
                for _ in 0..ITERATIONS {
                    let result = reader.read_typed_physical_column(&selection).unwrap();
                    assert_eq!(result.groups.len(), 1);
                    let TypedColumnGroupState::Projected(values) = &result.groups[0].state else {
                        panic!("selected field unexpectedly required fallback")
                    };
                    assert_eq!(values.len(), ROWS);
                    assert_eq!(values[0], Some(TypedColumnValue::UnsignedInteger(4096)));
                    std::hint::black_box(result);
                }
            }
            let elapsed = start.elapsed().as_nanos() as u64;
            let cpu = thread_schedstat_delta(before_cpu, current_thread_schedstat().unwrap())
                .unwrap()
                .execution_ns;
            let after_usage = if mode == 0 {
                full_source.usage()
            } else {
                selective_source.usage()
            };
            let calls = after_usage.read_calls - before_usage.read_calls;
            let bytes = after_usage.read_bytes - before_usage.read_bytes;
            let after_process = process_io_counters();
            let (process_calls, physical_bytes) = process_delta(before_process, after_process);
            let slots = if mode == 0 {
                (
                    &mut full_ns,
                    &mut full_cpu_ns,
                    &mut full_process_reads,
                    &mut full_process_physical,
                    &mut full_calls,
                    &mut full_bytes,
                )
            } else {
                (
                    &mut selective_ns,
                    &mut selective_cpu_ns,
                    &mut selective_process_reads,
                    &mut selective_process_physical,
                    &mut selective_calls,
                    &mut selective_bytes,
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
    let full_bytes = full_bytes.unwrap();
    let selective_bytes = selective_bytes.unwrap();
    assert_eq!(full_bytes, (pack_length * ITERATIONS) as u64);
    assert!(selective_bytes < full_bytes / 8);
    write_report(
        report,
        &json!({
            "schema":"cognivium-typed-selective-extent-ab-v1",
            "implementation_revision":command("git", &["rev-parse", "HEAD"]).unwrap(),
            "environment":environment,
            "rows":ROWS,
            "typed_fields":STRING_FIELDS + 1,
            "string_bytes_per_field":STRING_BYTES,
            "pack_bytes":pack_length,
            "segment_bytes":encoded.len(),
            "samples_per_mode":SAMPLES,
            "iterations_per_sample":ITERATIONS,
            "modes":["whole_pack_full_decode","v2_selected_extent"],
            "timed_scope":"warm persistent positioned reads plus production integrity/decode; fixture creation, sync, reader open, metrics extraction and oracle checks excluded",
            "qualification":"persistent ext4 virtual-disk regression only; not exclusive physical HDD or native ARM64 certification",
            "whole_pack":arm_report(&full_ns, &full_cpu_ns, &full_process_reads, &full_process_physical, full_calls.unwrap(), full_bytes),
            "selected_extent":arm_report(&selective_ns, &selective_cpu_ns, &selective_process_reads, &selective_process_physical, selective_calls.unwrap(), selective_bytes),
            "paired_wall_change_selected_vs_full":paired_change_ci95(&full_ns, &selective_ns),
            "paired_cpu_change_selected_vs_full":paired_change_ci95(&full_cpu_ns, &selective_cpu_ns),
            "backend_byte_reduction_fraction":1.0 - selective_bytes as f64 / full_bytes as f64,
        }),
    )
    .unwrap();
}

fn codecs() -> Arc<ColumnCodecRegistry> {
    let mut codecs = ColumnCodecRegistry::with_builtins();
    codecs
        .typed_projections_mut()
        .register_projector(Arc::new(WideProjector))
        .unwrap();
    let mut fields = vec![TypedField {
        field_id: 1,
        name: "payload_bytes".into(),
        kind: TypedValueKind::UnsignedInteger,
        nullable: false,
        max_value_bytes: 8,
    }];
    for index in 0..STRING_FIELDS {
        fields.push(TypedField {
            field_id: index as u32 + 2,
            name: format!("wide_{index}"),
            kind: TypedValueKind::Utf8String,
            nullable: false,
            max_value_bytes: STRING_BYTES,
        });
    }
    codecs
        .typed_projections_mut()
        .register_schema(
            TypedProjectionSchema::new(
                92,
                1,
                1,
                TypedProjectorKey::new(91, 1),
                "typed.extent.bench",
                1,
                1,
                fields,
            )
            .unwrap(),
        )
        .unwrap();
    Arc::new(codecs)
}

fn rows() -> Vec<PhysicalRow> {
    (0..ROWS)
        .map(|index| {
            let byte = b'a' + (index % 26) as u8;
            PhysicalRow {
                resource_id: ResourceId::parse(format!("row-{index:06}")).unwrap(),
                commit_seq: CommitSeq(index as u64 + 1),
                type_url: "typed.extent.bench".into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![byte; STRING_FIELDS * STRING_BYTES],
            }
        })
        .collect()
}

fn typed_pack_range(bytes: &[u8]) -> (usize, usize) {
    let start = bytes
        .windows(8)
        .position(|window| window == b"CVTPPK01")
        .unwrap();
    let count = u32::from_le_bytes(bytes[start + 16..start + 20].try_into().unwrap()) as usize;
    let entry = start + 64 + (count - 1) * 96;
    let offset = u64::from_le_bytes(bytes[entry + 56..entry + 64].try_into().unwrap()) as usize;
    let length = u64::from_le_bytes(bytes[entry + 64..entry + 72].try_into().unwrap()) as usize;
    (start, offset + length + 44)
}

fn process_delta(
    before: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
    after: Option<cognivium_testkit::benchmark::ProcessIoCounters>,
) -> (u64, u64) {
    before
        .zip(after)
        .map(|(before, after)| {
            (
                after.read_write_calls[0] - before.read_write_calls[0],
                after.storage_bytes[0] - before.storage_bytes[0],
            )
        })
        .unwrap_or_default()
}

fn set_constant(slot: &mut Option<u64>, value: u64) {
    if let Some(previous) = slot {
        assert_eq!(*previous, value);
    } else {
        *slot = Some(value);
    }
}

fn arm_report(
    wall: &[u64],
    cpu: &[u64],
    process_calls: &[u64],
    physical_bytes: &[u64],
    source_calls: u64,
    source_bytes: u64,
) -> Value {
    json!({
        "wall":distribution(wall),
        "thread_cpu":distribution(cpu),
        "process_read_calls":process_calls,
        "process_physical_read_bytes":physical_bytes,
        "source_calls_per_sample":source_calls,
        "source_bytes_per_sample":source_bytes,
    })
}
