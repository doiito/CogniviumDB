use std::{
    fs,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use cognivium_common::{Deadline, Digest, Result, SharedMemoryBudget, StableError};
use cognivium_page_codec::{CompressionProbeKey, PageCodecRuntime};
use cognivium_replication_api::{
    LineageId, REPLICATION_FORMAT_VERSION, ReplicationBatch, ReplicationCodec, ReplicationPage,
    SourceId,
};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use crate::{
    LocalPackageStore, LocalReplicationConfig, PackageExportSink, PackageExportSinkFactory,
    PackageExportSinkLimits, RawExportPlan, RawExportReceipt, RawPackageExporter,
    ReplicationExportEncoding,
};

#[derive(Debug, Clone)]
struct PlainFormatCase {
    first: u64,
    encoding: ReplicationExportEncoding,
    package_digest: &'static str,
    payload_digest: &'static str,
    payload_bytes: u64,
    manifest_digest: &'static str,
    manifest_bytes: usize,
    pages: [ReplicationPage; 2],
}

#[test]
fn plain_export_sink_refactor_preserves_exact_package_bytes() {
    let cases = [
        PlainFormatCase {
            first: 501,
            encoding: ReplicationExportEncoding::raw(),
            package_digest: "96ac779d642d82fa2ceab092b705a0c6990a1c79a644d76b27d650731c601598",
            payload_digest: "adfeb1748d7ec82f26c931999c294950b2b516eca86ea8d1a5e484776ac65b6d",
            payload_bytes: 16_416,
            manifest_digest: "6359687081c18d62fe56387f03fd81bf31653dfa7569ea5aee3296553f72b6f7",
            manifest_bytes: 1_236,
            pages: [
                expected_page(0, 501, 0, 8_208, ReplicationCodec::Raw, 1_476_768_549),
                expected_page(1, 502, 8_208, 8_208, ReplicationCodec::Raw, 2_684_304_530),
            ],
        },
        PlainFormatCase {
            first: 601,
            encoding: ReplicationExportEncoding::adaptive_lz4_fast(),
            package_digest: "b54c2cb07a7f3509b747c2b9eeab9797961bbad6694de56424db7fb39ea47011",
            payload_digest: "5db127d0d36b8235c8c4cfcdb1090b83f65d7d364ff5c0c3f7faa0da1b79d767",
            payload_bytes: 116,
            manifest_digest: "4163196dc8c8e20f1badd72b63c900569ea93eee78ea59076e93402bdd170b35",
            manifest_bytes: 1_256,
            pages: [
                expected_page(
                    0,
                    601,
                    0,
                    58,
                    ReplicationCodec::AdaptiveLz4Fast,
                    2_116_643_423,
                ),
                expected_page(
                    1,
                    602,
                    58,
                    58,
                    ReplicationCodec::AdaptiveLz4Fast,
                    3_117_671_912,
                ),
            ],
        },
        PlainFormatCase {
            first: 701,
            encoding: ReplicationExportEncoding::adaptive_zstd_level1(),
            package_digest: "0c296b6cecbcef4b3db01eb4e514d93c193ca3fdd7b1af4dd2fc2eddda62c02c",
            payload_digest: "ceb7709a9ba11e5b49cf46be029cf9822771a6cd5313da96f7071ca89ab4240a",
            payload_bytes: 62,
            manifest_digest: "54b5c6baf5ba037fe09259c30c67b29554841876ac164fcf0929ef1eb3beb87d",
            manifest_bytes: 1_260,
            pages: [
                expected_page(
                    0,
                    701,
                    0,
                    31,
                    ReplicationCodec::AdaptiveZstdLevel1,
                    3_986_467_840,
                ),
                expected_page(
                    1,
                    702,
                    31,
                    31,
                    ReplicationCodec::AdaptiveZstdLevel1,
                    711_336_887,
                ),
            ],
        },
    ];

    for case in cases {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = open_store(root.path());
        let plan = export_plan(case.first, case.first + 1);
        let required = export_memory(&plan, case.encoding, store.limits());
        let memory = SharedMemoryBudget::new(required);
        let mut exporter = store
            .begin_export(plan.clone(), case.encoding, &memory, test_deadline())
            .unwrap();
        exporter.push(case.first, &[0x11; 8_192]).unwrap();
        exporter.push(case.first + 1, &[0x22; 8_192]).unwrap();
        let actual = exporter
            .finish(RawExportReceipt::new(case.first, case.first + 1, 2).unwrap())
            .unwrap();

        let expected = ReplicationBatch {
            format_version: REPLICATION_FORMAT_VERSION,
            lineage_id: plan.lineage_id,
            source_id: plan.source_id,
            term: plan.term,
            seed_digest: plan.seed_digest,
            first_commit_seq: case.first,
            last_commit_seq: case.first + 1,
            record_count: 2,
            previous_package_digest: plan.previous_package_digest,
            payload_bytes: case.payload_bytes,
            payload_digest: blake3_digest(case.payload_digest),
            pages: case.pages.to_vec(),
            package_digest: blake3_digest(case.package_digest),
        };
        assert_eq!(actual, expected);
        assert_eq!(memory.usage().used, 0);

        let package = root
            .path()
            .join("packages")
            .join(format!("p-{}", case.package_digest));
        let manifest = fs::read(package.join("MANIFEST.json")).unwrap();
        let payload = fs::read(package.join("PAYLOAD.bin")).unwrap();
        assert_eq!(manifest.len(), case.manifest_bytes);
        assert_eq!(
            Digest::blake3(&manifest),
            blake3_digest(case.manifest_digest)
        );
        assert_eq!(payload.len() as u64, case.payload_bytes);
        assert_eq!(Digest::blake3(&payload), blake3_digest(case.payload_digest));
        let mut members = fs::read_dir(package)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect::<Vec<_>>();
        members.sort();
        assert_eq!(members, ["MANIFEST.json", "PAYLOAD.bin"]);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecordingFault {
    None,
    BeginError,
    BeginPanic,
    WriteError,
    WritePanic,
    PublishError,
    PublishPanic,
}

#[derive(Debug, Default)]
struct RecordingState {
    begin_plans: Vec<RawExportPlan>,
    created_sinks: usize,
    dropped_sinks: usize,
    pages: Vec<(ReplicationPage, Vec<u8>)>,
    published: Vec<ReplicationBatch>,
}

#[derive(Debug, Clone)]
struct RecordingFactory {
    limits: PackageExportSinkLimits,
    fault: RecordingFault,
    state: Arc<Mutex<RecordingState>>,
}

impl RecordingFactory {
    fn new(fault: RecordingFault) -> Self {
        Self {
            limits: PackageExportSinkLimits::new(8 * 1024 * 1024, 64 * 1024 * 1024 * 1024).unwrap(),
            fault,
            state: Arc::new(Mutex::new(RecordingState::default())),
        }
    }

    fn state(&self) -> MutexGuard<'_, RecordingState> {
        self.state.lock().unwrap_or_else(|value| value.into_inner())
    }
}

impl PackageExportSinkFactory for RecordingFactory {
    fn limits(&self) -> PackageExportSinkLimits {
        self.limits
    }

    fn begin_export_sink(&self, plan: &RawExportPlan) -> Result<Box<dyn PackageExportSink>> {
        self.state().begin_plans.push(plan.clone());
        match self.fault {
            RecordingFault::BeginError => return Err(sink_error("factory begin failed")),
            RecordingFault::BeginPanic => panic!("injected export factory panic"),
            _ => {}
        }
        self.state().created_sinks += 1;
        Ok(Box::new(RecordingSink {
            fault: self.fault,
            state: Arc::clone(&self.state),
        }))
    }
}

#[derive(Debug)]
struct RecordingSink {
    fault: RecordingFault,
    state: Arc<Mutex<RecordingState>>,
}

impl RecordingSink {
    fn state(&self) -> MutexGuard<'_, RecordingState> {
        self.state.lock().unwrap_or_else(|value| value.into_inner())
    }
}

impl PackageExportSink for RecordingSink {
    fn write_page(&mut self, page: &ReplicationPage, encoded: &[u8]) -> Result<()> {
        match self.fault {
            RecordingFault::WriteError => return Err(sink_error("page write failed")),
            RecordingFault::WritePanic => panic!("injected export page panic"),
            _ => {}
        }
        self.state().pages.push((page.clone(), encoded.to_vec()));
        Ok(())
    }

    fn publish(self: Box<Self>, batch: &ReplicationBatch) -> Result<()> {
        match self.fault {
            RecordingFault::PublishError => return Err(sink_error("publish failed")),
            RecordingFault::PublishPanic => panic!("injected export publish panic"),
            _ => {}
        }
        self.state().published.push(batch.clone());
        Ok(())
    }
}

impl Drop for RecordingSink {
    fn drop(&mut self) {
        self.state().dropped_sinks += 1;
    }
}

#[test]
fn generic_exporter_owns_descriptors_payload_proof_and_final_batch() {
    let factory = RecordingFactory::new(RecordingFault::None);
    let plan = export_plan(801, 802);
    let memory = SharedMemoryBudget::new(export_memory(
        &plan,
        ReplicationExportEncoding::raw(),
        factory.limits(),
    ));
    let mut exporter = RawPackageExporter::begin_with_sink_factory(
        plan.clone(),
        ReplicationExportEncoding::raw(),
        &factory,
        &memory,
        test_deadline(),
    )
    .unwrap();
    exporter.push(801, &[0x31; 8_192]).unwrap();
    exporter.push(802, &[0x32; 8_192]).unwrap();
    let batch = exporter
        .finish(RawExportReceipt::new(801, 802, 2).unwrap())
        .unwrap();
    assert_eq!(memory.usage().used, 0);

    let state = factory.state();
    assert_eq!(state.begin_plans, [plan]);
    assert_eq!(state.created_sinks, 1);
    assert_eq!(state.dropped_sinks, 1);
    assert_eq!(state.published, std::slice::from_ref(&batch));
    assert_eq!(state.pages.len(), batch.pages.len());
    let mut payload = Vec::new();
    for ((actual_page, encoded), expected_page) in state.pages.iter().zip(&batch.pages) {
        assert_eq!(actual_page, expected_page);
        assert_eq!(actual_page.encoded_offset, payload.len() as u64);
        assert_eq!(actual_page.encoded_bytes as usize, encoded.len());
        payload.extend_from_slice(encoded);
    }
    assert_eq!(batch.payload_bytes, payload.len() as u64);
    assert_eq!(batch.payload_digest, Digest::blake3(&payload));
    assert_eq!(batch.package_digest, batch.canonical_digest());
}

#[test]
fn common_admission_finishes_before_factory_begin_and_releases_memory() {
    assert_eq!(
        PackageExportSinkLimits::new(0, 1).unwrap_err().code,
        "REPLICATION_EXPORT_PLAN"
    );
    assert_eq!(
        PackageExportSinkLimits::new(1, 0).unwrap_err().code,
        "REPLICATION_EXPORT_PLAN"
    );
    let factory = RecordingFactory::new(RecordingFault::None);
    let plan = export_plan(811, 811);
    let required = export_memory(&plan, ReplicationExportEncoding::raw(), factory.limits());
    let short = SharedMemoryBudget::new(required - 1);
    assert_eq!(
        RawPackageExporter::begin_with_sink_factory(
            plan.clone(),
            ReplicationExportEncoding::raw(),
            &factory,
            &short,
            test_deadline(),
        )
        .unwrap_err()
        .code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(short.usage().used, 0);

    let memory = SharedMemoryBudget::new(required);
    assert!(
        RawPackageExporter::begin_with_sink_factory(
            plan.clone(),
            ReplicationExportEncoding::raw(),
            &factory,
            &memory,
            Deadline::after(Duration::ZERO),
        )
        .is_err()
    );
    let mut invalid = plan.clone();
    invalid.target_page_bytes = 1;
    assert_eq!(
        RawPackageExporter::begin_with_sink_factory(
            invalid,
            ReplicationExportEncoding::raw(),
            &factory,
            &memory,
            test_deadline(),
        )
        .unwrap_err()
        .code,
        "REPLICATION_EXPORT_PLAN"
    );
    let invalid_codec = ReplicationExportEncoding {
        codec: ReplicationCodec::AdaptiveLz4Fast,
        compression_probe: CompressionProbeKey::new(9_999, 9_999),
        minimum_savings_basis_points: 500,
    };
    assert_eq!(
        RawPackageExporter::begin_with_sink_factory(
            plan.clone(),
            invalid_codec,
            &factory,
            &memory,
            test_deadline(),
        )
        .unwrap_err()
        .code,
        "REPLICATION_EXPORT_PLAN"
    );
    assert!(factory.state().begin_plans.is_empty());
    assert_eq!(memory.usage().used, 0);

    let failing = RecordingFactory::new(RecordingFault::BeginError);
    assert_eq!(
        RawPackageExporter::begin_with_sink_factory(
            plan,
            ReplicationExportEncoding::raw(),
            &failing,
            &memory,
            test_deadline(),
        )
        .unwrap_err()
        .code,
        "TEST_EXPORT_SINK"
    );
    assert_eq!(memory.usage().used, 0);
    let state = failing.state();
    assert_eq!(state.begin_plans.len(), 1);
    assert_eq!(state.created_sinks, 0);
    assert_eq!(state.dropped_sinks, 0);
}

#[test]
fn sink_errors_poison_or_consume_exporter_without_visibility_or_leaks() {
    let write_factory = RecordingFactory::new(RecordingFault::WriteError);
    let write_plan = export_plan(821, 821);
    let write_encoding = ReplicationExportEncoding::adaptive_lz4_fast();
    let write_memory = SharedMemoryBudget::new(export_memory(
        &write_plan,
        write_encoding,
        write_factory.limits(),
    ));
    let mut exporter = RawPackageExporter::begin_with_sink_factory(
        write_plan,
        write_encoding,
        &write_factory,
        &write_memory,
        test_deadline(),
    )
    .unwrap();
    assert_eq!(
        exporter.push(821, &[0x41; 32 * 1024]).unwrap_err().code,
        "TEST_EXPORT_SINK"
    );
    assert_eq!(exporter.codec_stats(), Default::default());
    assert_eq!(
        exporter.push(821, b"retry").unwrap_err().code,
        "REPLICATION_EXPORT_POISONED"
    );
    drop(exporter);
    assert_eq!(write_memory.usage().used, 0);
    assert_failed_sink(&write_factory, 1, 0);

    let publish_factory = RecordingFactory::new(RecordingFault::PublishError);
    let publish_plan = export_plan(831, 831);
    let publish_memory = SharedMemoryBudget::new(export_memory(
        &publish_plan,
        ReplicationExportEncoding::raw(),
        publish_factory.limits(),
    ));
    let mut exporter = RawPackageExporter::begin_with_sink_factory(
        publish_plan,
        ReplicationExportEncoding::raw(),
        &publish_factory,
        &publish_memory,
        test_deadline(),
    )
    .unwrap();
    exporter.push(831, b"publish-error").unwrap();
    assert_eq!(
        exporter
            .finish(RawExportReceipt::new(831, 831, 1).unwrap())
            .unwrap_err()
            .code,
        "TEST_EXPORT_SINK"
    );
    assert_eq!(publish_memory.usage().used, 0);
    assert_failed_sink(&publish_factory, 1, 1);

    let dropped_factory = RecordingFactory::new(RecordingFault::None);
    let dropped_plan = export_plan(841, 841);
    let dropped_memory = SharedMemoryBudget::new(export_memory(
        &dropped_plan,
        ReplicationExportEncoding::raw(),
        dropped_factory.limits(),
    ));
    let exporter = RawPackageExporter::begin_with_sink_factory(
        dropped_plan,
        ReplicationExportEncoding::raw(),
        &dropped_factory,
        &dropped_memory,
        test_deadline(),
    )
    .unwrap();
    drop(exporter);
    assert_eq!(dropped_memory.usage().used, 0);
    assert_failed_sink(&dropped_factory, 1, 0);
}

#[test]
fn factory_sink_and_publish_panics_unwind_all_common_owners() {
    for (offset, fault) in [
        (0, RecordingFault::BeginPanic),
        (1, RecordingFault::WritePanic),
        (2, RecordingFault::PublishPanic),
    ] {
        let first = 851 + offset;
        let factory = RecordingFactory::new(fault);
        let plan = export_plan(first, first);
        let memory = SharedMemoryBudget::new(export_memory(
            &plan,
            ReplicationExportEncoding::raw(),
            factory.limits(),
        ));
        let result = catch_unwind(AssertUnwindSafe(|| {
            let mut exporter = RawPackageExporter::begin_with_sink_factory(
                plan,
                ReplicationExportEncoding::raw(),
                &factory,
                &memory,
                test_deadline(),
            )
            .unwrap();
            let payload: &[u8] = if fault == RecordingFault::WritePanic {
                &[0x51; 32 * 1024]
            } else {
                b"panic"
            };
            exporter.push(first, payload).unwrap();
            exporter
                .finish(RawExportReceipt::new(first, first, 1).unwrap())
                .unwrap();
        }));
        assert!(result.is_err());
        assert_eq!(memory.usage().used, 0);
        let state = factory.state();
        assert_eq!(state.begin_plans.len(), 1);
        assert!(state.published.is_empty());
        if fault == RecordingFault::BeginPanic {
            assert_eq!((state.created_sinks, state.dropped_sinks), (0, 0));
        } else {
            assert_eq!((state.created_sinks, state.dropped_sinks), (1, 1));
        }
    }
}

const fn expected_page(
    ordinal: u32,
    commit_seq: u64,
    encoded_offset: u64,
    encoded_bytes: u32,
    codec: ReplicationCodec,
    decoded_crc32: u32,
) -> ReplicationPage {
    ReplicationPage {
        ordinal,
        first_commit_seq: commit_seq,
        last_commit_seq: commit_seq,
        encoded_offset,
        encoded_bytes,
        decoded_bytes: 8_208,
        codec,
        decoded_crc32,
    }
}

fn export_plan(first: u64, last: u64) -> RawExportPlan {
    RawExportPlan {
        lineage_id: LineageId::parse("lineage-export").unwrap(),
        source_id: SourceId::parse("source-export").unwrap(),
        term: 3,
        seed_digest: Digest::blake3(b"export-seed"),
        first_commit_seq: first,
        last_commit_seq: last,
        previous_package_digest: Digest::blake3(b"export-previous"),
        target_page_bytes: 16 * 1024,
        maximum_pages: 4,
        maximum_payload_bytes: 128 * 1024,
    }
}

fn export_memory(
    plan: &RawExportPlan,
    encoding: ReplicationExportEncoding,
    limits: PackageExportSinkLimits,
) -> usize {
    plan.memory_upper_bound_with_encoding(
        limits.maximum_manifest_bytes(),
        encoding,
        &PageCodecRuntime::isolated_with_builtins(),
    )
    .unwrap()
}

fn open_store(root: impl AsRef<std::path::Path>) -> LocalPackageStore {
    LocalPackageStore::open(
        root,
        DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap(),
        LocalReplicationConfig {
            capacity_emergency_reserve_bytes: 0,
            ..LocalReplicationConfig::default()
        },
    )
    .unwrap()
}

fn blake3_digest(value: &str) -> Digest {
    Digest {
        algorithm: "blake3".into(),
        value: value.into(),
    }
}

fn sink_error(message: &str) -> StableError {
    StableError::new("TEST_EXPORT_SINK", message)
}

fn assert_failed_sink(factory: &RecordingFactory, drops: usize, pages: usize) {
    let state = factory.state();
    assert_eq!(state.begin_plans.len(), 1);
    assert_eq!(state.created_sinks, 1);
    assert_eq!(state.dropped_sinks, drops);
    assert_eq!(state.pages.len(), pages);
    assert!(state.published.is_empty());
}

fn test_deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}
