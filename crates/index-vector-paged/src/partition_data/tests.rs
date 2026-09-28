use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_external_sort::{DuplicatePolicy, SortPolicy};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
    ArtifactManifestSeed, ArtifactRangeFile, ArtifactSeekableFileEmitter, ArtifactStore,
    ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan, ArtifactWorkspaceProducer,
    ArtifactWorkspaceVerification, FormatVersion, IndexWatermark, ScratchArtifact, ScratchId,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_page_codec::{
    PageCodecDecoderPool, PageCodecEncoderPool, PageCodecKey, PageCodecRegistry, PageCodecRuntime,
};
use cognivium_types::{Generation, IndexId, ProviderId};

use super::*;

const PAGE_OFFSET: u64 = 8_192;
const FIRST_ORDINAL: u64 = 37;

fn fp32_identity() -> PartitionDataPageIdentity {
    PartitionDataPageIdentity {
        representation: PartitionDataRepresentation::Fp32Authority,
        dimension: 4,
        representation_bytes: 16,
        partition_count: 8,
        maximum_decoded_payload_bytes: 64 * 1024,
        maximum_page_bytes: 80 * 1024,
        maximum_expansion_ratio: 512,
    }
}

fn quantized_identity(representation_bytes: u32) -> PartitionDataPageIdentity {
    PartitionDataPageIdentity {
        representation: PartitionDataRepresentation::QuantizedCandidate,
        dimension: 384,
        representation_bytes,
        partition_count: 8,
        maximum_decoded_payload_bytes: 64 * 1024,
        maximum_page_bytes: 80 * 1024,
        maximum_expansion_ratio: 512,
    }
}

fn position() -> PartitionDataPagePosition {
    PartitionDataPagePosition {
        page_offset: PAGE_OFFSET,
        first_record_ordinal: FIRST_ORDINAL,
    }
}

fn key(sequence: u8, resource: &str) -> PartitionDataKey {
    let mut locality = [0_u8; LocalityKey::BYTES];
    locality[0] = sequence;
    locality[15] = sequence.wrapping_mul(17);
    PartitionDataKey::new(
        TenantId::parse("tenant-北").unwrap(),
        3,
        LocalityKey(locality),
        ResourceId::parse(resource).unwrap(),
    )
}

fn fp32_records() -> Vec<PartitionDataRecord> {
    [
        (1, "resource-a", [0.0, -0.0, 1.5, -2.25]),
        (2, "resource-中", [3.25, 4.5, -5.75, 6.0]),
        (3, "resource-z", [f32::MIN_POSITIVE, f32::MAX, -1.0, 2.0]),
    ]
    .into_iter()
    .enumerate()
    .map(|(ordinal, (sequence, id, vector))| {
        PartitionDataRecord::from_fp32(
            key(sequence, id),
            CommitSeq(100 + ordinal as u64),
            &vector,
            fp32_identity(),
        )
        .unwrap()
    })
    .collect()
}

fn quantized_records(count: u8, representation_bytes: usize) -> Vec<PartitionDataRecord> {
    (0..count)
        .map(|sequence| PartitionDataRecord {
            key: key(sequence, &format!("resource-{sequence:03}")),
            source_commit: CommitSeq(1_000 + u64::from(sequence)),
            representation: vec![sequence % 2; representation_bytes],
        })
        .collect()
}

fn pools() -> (PageCodecEncoderPool, PageCodecDecoderPool) {
    let runtime = PageCodecRuntime::isolated_with_builtins();
    (
        PageCodecEncoderPool::with_runtime(runtime.clone()),
        PageCodecDecoderPool::with_runtime(runtime),
    )
}

#[derive(Debug)]
struct VecRecordFactory {
    records: Vec<PartitionDataRecord>,
    opens: AtomicUsize,
    drift_after_first_open: bool,
}

impl VecRecordFactory {
    fn new(records: Vec<PartitionDataRecord>) -> Self {
        Self {
            records,
            opens: AtomicUsize::new(0),
            drift_after_first_open: false,
        }
    }

    fn drifting(records: Vec<PartitionDataRecord>) -> Self {
        Self {
            records,
            opens: AtomicUsize::new(0),
            drift_after_first_open: true,
        }
    }
}

impl PartitionDataRecordFactory for VecRecordFactory {
    fn open(&self) -> Result<Box<dyn PartitionDataRecordSource + '_>> {
        let open = self.opens.fetch_add(1, Ordering::Relaxed);
        let mut records = self.records.clone();
        if self.drift_after_first_open && open != 0 {
            records.last_mut().unwrap().representation[0] ^= 1;
        }
        Ok(Box::new(VecRecordSource {
            records: records.into_iter(),
        }))
    }
}

#[derive(Debug)]
struct VecRecordSource {
    records: std::vec::IntoIter<PartitionDataRecord>,
}

impl PartitionDataRecordSource for VecRecordSource {
    fn next_record(&mut self) -> Result<Option<PartitionDataRecord>> {
        Ok(self.records.next())
    }
}

#[derive(Debug)]
struct BytesSource(Vec<u8>);

impl ArtifactByteSource for BytesSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
        let source = self
            .0
            .get(start..end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?;
        output.copy_from_slice(source);
        Ok(())
    }
}

#[derive(Debug)]
struct CountingBytesSource {
    bytes: Vec<u8>,
    reads: Arc<AtomicUsize>,
}

impl ArtifactByteSource for CountingBytesSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range"))?;
        let source = self
            .bytes
            .get(start..end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?;
        output.copy_from_slice(source);
        Ok(())
    }
}

#[derive(Debug, Default)]
struct RecordingObserver {
    pages: Vec<(PartitionDataPageSummary, Vec<PartitionDataKey>)>,
    finished: Option<PartitionDataObservationSummary>,
    fail_page: Option<usize>,
    fail_finish: bool,
}

impl PartitionDataPageObserver for RecordingObserver {
    fn observe_page(&mut self, observation: PartitionDataPageObservation<'_>) -> Result<()> {
        let observation = observation.validate()?;
        if self.fail_page == Some(self.pages.len()) {
            return Err(StableError::new("TEST_OBSERVER", "injected page failure"));
        }
        self.pages.push((
            observation.summary,
            observation
                .records
                .iter()
                .map(|record| record.key.clone())
                .collect(),
        ));
        Ok(())
    }

    fn finish(&mut self, summary: PartitionDataObservationSummary) -> Result<()> {
        if self.fail_finish {
            return Err(StableError::new("TEST_OBSERVER", "injected finish failure"));
        }
        if self.finished.replace(summary).is_some() {
            return Err(StableError::new("TEST_OBSERVER", "duplicate finish"));
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct RecordingPointRouteSink {
    records: Vec<crate::point_route::PointRouteRecord>,
    finished: Option<crate::point_route::PointRoutePipelineShape>,
}

impl PointRouteDerivationSink for RecordingPointRouteSink {
    fn push(&mut self, record: crate::point_route::PointRouteRecord) -> Result<()> {
        self.records.push(record);
        Ok(())
    }

    fn finish(&mut self, shape: crate::point_route::PointRoutePipelineShape) -> Result<()> {
        if self.finished.replace(shape).is_some() {
            return Err(StableError::new("TEST_SINK", "duplicate finish"));
        }
        Ok(())
    }
}

fn file_records() -> Vec<PartitionDataRecord> {
    let identity = quantized_identity(512);
    let mut records = Vec::new();
    for (tenant, partition, count) in [
        ("tenant-a", 0_u32, 40_u16),
        ("tenant-a", 1_u32, 20_u16),
        ("tenant-b", 0_u32, 33_u16),
    ] {
        for sequence in 0..count {
            let mut locality = [0_u8; LocalityKey::BYTES];
            locality[..2].copy_from_slice(&sequence.to_be_bytes());
            locality[15] = (sequence as u8).wrapping_mul(29);
            records.push(PartitionDataRecord {
                key: PartitionDataKey::new(
                    TenantId::parse(tenant).unwrap(),
                    partition,
                    LocalityKey(locality),
                    ResourceId::parse(format!("resource-{sequence:05}")).unwrap(),
                ),
                source_commit: CommitSeq(10_000 + u64::from(sequence)),
                representation: vec![(sequence as u8) & 3; identity.representation_bytes as usize],
            });
        }
    }
    records
}

fn file_config(codec: PageCodecKey) -> PartitionDataBuildConfig {
    PartitionDataBuildConfig {
        page: quantized_identity(512),
        target_decoded_payload_bytes: 16 * 1024,
        requested_codec: codec,
        partition_model_digest: [0x31; 32],
        representation_model_digest: [0x72; 32],
    }
}

fn fp32_file_records() -> Vec<PartitionDataRecord> {
    file_records()
        .into_iter()
        .enumerate()
        .map(|(ordinal, record)| {
            PartitionDataRecord::from_fp32(
                record.key,
                record.source_commit,
                &[
                    ordinal as f32,
                    ordinal as f32 + 0.25,
                    -(ordinal as f32),
                    1.0,
                ],
                fp32_identity(),
            )
            .unwrap()
        })
        .collect()
}

fn fp32_file_config(codec: PageCodecKey) -> PartitionDataBuildConfig {
    PartitionDataBuildConfig {
        page: fp32_identity(),
        target_decoded_payload_bytes: 16 * 1024,
        requested_codec: codec,
        partition_model_digest: [0x31; 32],
        representation_model_digest: [0x72; 32],
    }
}

fn roundtrip(
    records: &[PartitionDataRecord],
    identity: PartitionDataPageIdentity,
    codec: PageCodecKey,
) -> (Vec<u8>, PartitionDataDecodedPage) {
    let (mut encoders, mut decoders) = pools();
    let (page, encoded_summary) =
        encode_partition_data_page(records, identity, position(), codec, &mut encoders).unwrap();
    let decoded = decode_partition_data_page(&page, identity, position(), &mut decoders).unwrap();
    assert_eq!(decoded.records, records);
    assert_eq!(decoded.summary, encoded_summary);
    assert_eq!(decoded.summary.page_bytes as usize, page.len());
    assert_eq!(
        decoded.summary.next_page_offset,
        PAGE_OFFSET + page.len() as u64
    );
    (page, decoded)
}

fn repair_header_crc(page: &mut [u8]) {
    let header_bytes = u32::from_le_bytes(page[12..16].try_into().unwrap()) as usize;
    page[88..92].fill(0);
    let crc = cognivium_common::checksum::hash(&page[..header_bytes]);
    page[88..92].copy_from_slice(&crc.to_le_bytes());
}

#[test]
fn raw_fp32_page_roundtrips_exact_bits_and_positions() {
    let records = fp32_records();
    let (_, decoded) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    assert_eq!(decoded.summary.codec, PageCodecKey::raw());
    assert_eq!(decoded.summary.first_record_ordinal, FIRST_ORDINAL);
    for (actual, expected) in decoded.records.iter().zip(records.iter()) {
        let actual = actual.fp32_vector(fp32_identity()).unwrap();
        let expected = expected.fp32_vector(fp32_identity()).unwrap();
        assert_eq!(
            actual
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn built_in_codecs_roundtrip_compressible_quantized_pages() {
    let identity = quantized_identity(512);
    let records = quantized_records(96, identity.representation_bytes as usize);
    for codec in [PageCodecKey::lz4_fast(), PageCodecKey::zstd_level1()] {
        let (_, decoded) = roundtrip(&records, identity, codec);
        assert_eq!(decoded.summary.codec, codec);
        assert!(decoded.summary.encoded_payload_bytes < decoded.summary.decoded_payload_bytes);
    }
}

#[test]
fn non_beneficial_compression_has_canonical_raw_fallback() {
    let identity = quantized_identity(64);
    let mut locality = [0_u8; LocalityKey::BYTES];
    for (index, byte) in locality.iter_mut().enumerate() {
        *byte = (index as u8).wrapping_mul(73).wrapping_add(41);
    }
    let records = vec![PartitionDataRecord {
        key: PartitionDataKey::new(
            TenantId::parse("tenant-random").unwrap(),
            3,
            LocalityKey(locality),
            ResourceId::parse("p7qJv9Wm2Xa8Ls4Df6Gh1Kz5").unwrap(),
        ),
        source_commit: CommitSeq(0x9f37_4ac2_018d_ee51),
        representation: (0_u8..64)
            .map(|value| value.wrapping_mul(149).wrapping_add(83))
            .collect(),
    }];
    let (_, decoded) = roundtrip(&records, identity, PageCodecKey::lz4_fast());
    assert_eq!(decoded.summary.codec, PageCodecKey::raw());
    assert_eq!(
        decoded.summary.encoded_payload_bytes,
        decoded.summary.decoded_payload_bytes
    );
}

#[test]
fn every_raw_page_bit_position_is_covered_by_integrity_checks() {
    let records = fp32_records();
    let (page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    for index in 0..page.len() {
        for bit in 0..8 {
            let mut corrupt_page = page.clone();
            corrupt_page[index] ^= 1 << bit;
            let (_, mut decoders) = pools();
            assert!(
                decode_partition_data_page(
                    &corrupt_page,
                    fp32_identity(),
                    position(),
                    &mut decoders
                )
                .is_err(),
                "byte {index}, bit {bit} escaped integrity validation"
            );
        }
    }
}

#[test]
fn decoder_rejects_wrong_identity_position_and_framing() {
    let records = fp32_records();
    let (page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    let mut wrong_identity = fp32_identity();
    wrong_identity.dimension = 3;
    wrong_identity.representation_bytes = 12;
    for (candidate, identity, expected) in [
        (&page[..page.len() - 1], fp32_identity(), position()),
        (
            &[page.as_slice(), &[0]].concat(),
            fp32_identity(),
            position(),
        ),
        (page.as_slice(), wrong_identity, position()),
        (
            page.as_slice(),
            fp32_identity(),
            PartitionDataPagePosition {
                page_offset: PAGE_OFFSET + 1,
                first_record_ordinal: FIRST_ORDINAL,
            },
        ),
        (
            page.as_slice(),
            fp32_identity(),
            PartitionDataPagePosition {
                page_offset: PAGE_OFFSET,
                first_record_ordinal: FIRST_ORDINAL + 1,
            },
        ),
    ] {
        let (_, mut decoders) = pools();
        assert!(decode_partition_data_page(candidate, identity, expected, &mut decoders).is_err());
    }
}

#[test]
fn forged_record_count_is_rejected_before_payload_allocation() {
    let records = fp32_records();
    let (mut page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    page[40..44].copy_from_slice(&u32::MAX.to_le_bytes());
    repair_header_crc(&mut page);
    let (_, mut decoders) = pools();
    let error =
        decode_partition_data_page(&page, fp32_identity(), position(), &mut decoders).unwrap_err();
    assert_eq!(error.code, "PAGED_VECTOR_PARTITION_DATA_CORRUPT");
}

#[test]
fn decoded_checksum_and_payload_fence_are_independent_integrity_layers() {
    let records = fp32_records();
    let (page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    let header_bytes = u32::from_le_bytes(page[12..16].try_into().unwrap()) as usize;

    let mut forged_payload = page.clone();
    forged_payload[header_bytes + 20] ^= 0x80;
    let encoded_crc = cognivium_common::checksum::hash(&forged_payload[header_bytes..]);
    forged_payload[84..88].copy_from_slice(&encoded_crc.to_le_bytes());
    repair_header_crc(&mut forged_payload);
    let (_, mut decoders) = pools();
    assert!(
        decode_partition_data_page(&forged_payload, fp32_identity(), position(), &mut decoders)
            .is_err()
    );

    let mut forged_fence = page;
    let tenant_bytes = u32::from_le_bytes(forged_fence[44..48].try_into().unwrap()) as usize;
    forged_fence[PARTITION_DATA_PAGE_FIXED_HEADER_BYTES + tenant_bytes] ^= 1;
    repair_header_crc(&mut forged_fence);
    let (_, mut decoders) = pools();
    assert!(
        decode_partition_data_page(&forged_fence, fp32_identity(), position(), &mut decoders)
            .is_err()
    );
}

#[test]
fn encoder_rejects_invalid_records_and_boundaries() {
    let identity = fp32_identity();
    let records = fp32_records();
    let (mut encoders, _) = pools();
    assert!(
        encode_partition_data_page(
            &[],
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut duplicate = records.clone();
    duplicate[1].key = duplicate[0].key.clone();
    assert!(
        encode_partition_data_page(
            &duplicate,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut cross_tenant = records.clone();
    cross_tenant[1].key.tenant = TenantId::parse("other").unwrap();
    assert!(
        encode_partition_data_page(
            &cross_tenant,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut cross_partition = records.clone();
    cross_partition[1].key.partition_ordinal = 4;
    assert!(
        encode_partition_data_page(
            &cross_partition,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut wrong_width = records.clone();
    wrong_width[0].representation.pop();
    assert!(
        encode_partition_data_page(
            &wrong_width,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );

    let mut non_finite = records.clone();
    non_finite[0].representation[..4].copy_from_slice(&f32::NAN.to_bits().to_le_bytes());
    assert!(
        encode_partition_data_page(
            &non_finite,
            identity,
            position(),
            PageCodecKey::raw(),
            &mut encoders
        )
        .is_err()
    );
}

#[test]
fn identity_and_fp32_constructor_enforce_bounds() {
    let mut identity = fp32_identity();
    identity.maximum_expansion_ratio = 0;
    assert!(identity.validate().is_err());
    identity = fp32_identity();
    identity.maximum_expansion_ratio = 4_097;
    assert!(identity.validate().is_err());
    identity = fp32_identity();
    identity.representation_bytes -= 4;
    assert!(identity.validate().is_err());
    assert!(
        PartitionDataRecord::from_fp32(
            key(1, "bad"),
            CommitSeq(1),
            &[0.0, 1.0, f32::INFINITY, 3.0],
            fp32_identity()
        )
        .is_err()
    );
}

#[test]
fn page_wire_has_a_cross_architecture_golden_digest() {
    let records = fp32_records();
    let (page, _) = roundtrip(&records, fp32_identity(), PageCodecKey::raw());
    assert_eq!(
        blake3::hash(&page).to_hex().as_str(),
        "0d83a3925fd36c47d18a6cfe2dd0c4833bbd8aa9f92aa77c1b22698cccf330a0"
    );
}

#[test]
fn exact_file_plan_emits_and_semantically_reopens_multiple_partitions() {
    let factory = VecRecordFactory::new(file_records());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan =
        plan_partition_data_build(&factory, file_config(PageCodecKey::zstd_level1()), &runtime)
            .unwrap();
    assert_eq!(plan.shape.record_count, 93);
    assert_eq!(plan.shape.page_count, 5);
    assert_eq!(plan.shape.tenant_count, 2);
    assert_eq!(plan.shape.nonempty_partition_count, 3);
    assert_eq!(plan.final_bytes, plan.summary.file_bytes);
    assert!(plan.memory.peak_bytes > u64::from(plan.config.page.maximum_page_bytes));

    let mut emitter =
        PartitionDataFileEmitter::new(&factory, plan.clone(), runtime.clone()).unwrap();
    let mut file = Vec::new();
    emitter.emit(&mut file).unwrap();
    assert_eq!(file.len() as u64, plan.final_bytes);
    assert_eq!(factory.opens.load(Ordering::Relaxed), 2);
    let read_plan =
        PartitionDataReadPlan::open(Arc::new(BytesSource(file.clone())), &runtime).unwrap();
    assert_eq!(read_plan.identity, plan.identity);
    assert_eq!(read_plan.summary, plan.summary);
    assert_eq!(read_plan.final_bytes, plan.final_bytes);
    assert!(read_plan.memory.peak_bytes > u64::from(plan.config.page.maximum_page_bytes));
    assert!(
        PartitionDataReadPlan::open(
            Arc::new(BytesSource(file[..file.len() - 1].to_vec())),
            &runtime,
        )
        .is_err()
    );
    assert!(
        PartitionDataReadPlan::open(
            Arc::new(BytesSource(file.clone())),
            &PageCodecRuntime::isolated(Arc::new(PageCodecRegistry::default())),
        )
        .is_err()
    );
    let report = verify_partition_data_source(&BytesSource(file.clone()), &plan, &runtime).unwrap();
    assert_eq!(report.checked_bytes, file.len() as u64);
    assert_eq!(report.checked_pages, 5);
    assert_eq!(report.checked_records, 93);
    assert_eq!(report.file_digest, *blake3::hash(&file).as_bytes());
    assert!(emitter.emit(&mut Vec::new()).is_err());
}

#[test]
fn query_extent_scan_is_sequential_bounded_and_preflights_complete_budgets() {
    let records = file_records();
    let factory = VecRecordFactory::new(records.clone());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan =
        plan_partition_data_build(&factory, file_config(PageCodecKey::zstd_level1()), &runtime)
            .unwrap();
    let mut observer = RecordingObserver::default();
    let mut emitter = PartitionDataFileEmitter::new_observed(
        &factory,
        plan.clone(),
        runtime.clone(),
        &mut observer,
    )
    .unwrap();
    let mut file = Vec::new();
    emitter.emit(&mut file).unwrap();
    drop(emitter);

    let selected = observer
        .pages
        .iter()
        .filter(|(_, keys)| {
            keys.first()
                .is_some_and(|key| key.tenant.as_str() == "tenant-a" && key.partition_ordinal == 0)
        })
        .collect::<Vec<_>>();
    assert!(!selected.is_empty());
    let first = selected.first().unwrap().0;
    let last = selected.last().unwrap().0;
    let extent = PartitionDataQueryExtent {
        record_count: selected
            .iter()
            .map(|(summary, _)| u64::from(summary.record_count))
            .sum(),
        data_offset: first.page_offset,
        data_bytes: last.next_page_offset - first.page_offset,
        page_count: selected.len() as u32,
        first_page_crc32: first.header_crc32,
    };
    let reads = Arc::new(AtomicUsize::new(0));
    let source = Arc::new(CountingBytesSource {
        bytes: file,
        reads: reads.clone(),
    });
    let reader = PartitionDataExtentReader::open(source, plan, runtime).unwrap();
    assert!(reader.scan_memory().unwrap().peak_bytes >= extent.data_bytes);
    let tenant = TenantId::parse("tenant-a").unwrap();

    let payload_reads_before = reads.load(Ordering::Relaxed);
    let mut budget = ResourceBudget::new(
        extent.record_count as usize,
        extent.data_bytes,
        Deadline::after(Duration::from_secs(30)),
    );
    let mut actual = Vec::new();
    let report = reader
        .scan(&tenant, 0, extent, &mut budget, |record, _| {
            actual.push(record.key.clone());
            Ok(())
        })
        .unwrap();
    assert_eq!(report.checked_bytes, extent.data_bytes);
    assert_eq!(report.checked_pages, extent.page_count);
    assert_eq!(report.checked_records, extent.record_count);
    assert_eq!(budget.remaining_io_bytes(), 0);
    assert_eq!(budget.remaining_candidates(), 0);
    assert_eq!(
        actual,
        records
            .iter()
            .filter(|record| { record.key.tenant == tenant && record.key.partition_ordinal == 0 })
            .map(|record| record.key.clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        reads.load(Ordering::Relaxed) - payload_reads_before,
        extent.page_count as usize * 2
    );

    for (candidate_bytes, io_bytes) in [
        (extent.record_count as usize - 1, extent.data_bytes),
        (extent.record_count as usize, extent.data_bytes - 1),
    ] {
        let before = reads.load(Ordering::Relaxed);
        let mut budget = ResourceBudget::new(
            candidate_bytes,
            io_bytes,
            Deadline::after(Duration::from_secs(30)),
        );
        assert_eq!(
            reader
                .scan(&tenant, 0, extent, &mut budget, |_, _| Ok(()))
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        assert_eq!(reads.load(Ordering::Relaxed), before);
    }

    let mut wrong_crc = extent;
    wrong_crc.first_page_crc32 ^= 1;
    let mut budget = ResourceBudget::new(
        extent.record_count as usize,
        extent.data_bytes,
        Deadline::after(Duration::from_secs(30)),
    );
    assert!(
        reader
            .scan(&tenant, 0, wrong_crc, &mut budget, |_, _| Ok(()))
            .is_err()
    );
}

#[test]
fn final_page_observer_matches_the_verified_file_layout() {
    let records = file_records();
    let factory = VecRecordFactory::new(records.clone());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan =
        plan_partition_data_build(&factory, file_config(PageCodecKey::zstd_level1()), &runtime)
            .unwrap();
    let mut observer = RecordingObserver::default();
    let mut emitter = PartitionDataFileEmitter::new_observed(
        &factory,
        plan.clone(),
        runtime.clone(),
        &mut observer,
    )
    .unwrap();
    let mut file = Vec::new();
    emitter.emit(&mut file).unwrap();
    drop(emitter);

    assert_eq!(observer.pages.len() as u64, plan.shape.page_count);
    assert_eq!(
        observer
            .pages
            .iter()
            .flat_map(|(_, keys)| keys)
            .cloned()
            .collect::<Vec<_>>(),
        records
            .iter()
            .map(|record| record.key.clone())
            .collect::<Vec<_>>()
    );
    let finished = observer.finished.unwrap();
    assert_eq!(finished.record_count, plan.shape.record_count);
    assert_eq!(finished.page_count, plan.shape.page_count);
    assert_eq!(finished.tenant_count, plan.shape.tenant_count);
    assert_eq!(
        finished.nonempty_partition_count,
        plan.shape.nonempty_partition_count
    );
    assert_eq!(finished.page_region_bytes, plan.shape.page_region_bytes);
    assert_eq!(
        finished.locality_layout_digest,
        plan.identity.locality_layout_digest
    );
    assert_eq!(finished.pages_digest, plan.summary.pages_digest);
    let mut decoders = PageCodecDecoderPool::with_runtime(runtime.clone());
    for (summary, keys) in &observer.pages {
        let start = summary.page_offset as usize;
        let end = start + summary.page_bytes as usize;
        let decoded = decode_partition_data_page(
            &file[start..end],
            plan.config.page,
            PartitionDataPagePosition {
                page_offset: summary.page_offset,
                first_record_ordinal: summary.first_record_ordinal,
            },
            &mut decoders,
        )
        .unwrap();
        assert_eq!(decoded.summary, *summary);
        assert_eq!(
            decoded
                .records
                .iter()
                .map(|record| record.key.clone())
                .collect::<Vec<_>>(),
            *keys
        );
    }
    verify_partition_data_source(&BytesSource(file), &plan, &runtime).unwrap();
}

#[test]
fn page_observer_failure_prevents_a_completed_emission() {
    let factory = VecRecordFactory::new(file_records());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan =
        plan_partition_data_build(&factory, file_config(PageCodecKey::zstd_level1()), &runtime)
            .unwrap();
    for mut observer in [
        RecordingObserver {
            fail_page: Some(1),
            ..RecordingObserver::default()
        },
        RecordingObserver {
            fail_finish: true,
            ..RecordingObserver::default()
        },
    ] {
        let mut emitter = PartitionDataFileEmitter::new_observed(
            &factory,
            plan.clone(),
            runtime.clone(),
            &mut observer,
        )
        .unwrap();
        assert!(emitter.emit(&mut Vec::new()).is_err());
        assert!(emitter.emitted_digest().is_none());
        assert!(emitter.emit(&mut Vec::new()).is_err());
    }
}

#[test]
fn fp32_observer_derives_exact_point_locators_without_retaining_vectors() {
    let records = fp32_file_records();
    let factory = VecRecordFactory::new(records.clone());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan = plan_partition_data_build(
        &factory,
        fp32_file_config(PageCodecKey::lz4_fast()),
        &runtime,
    )
    .unwrap();
    let mut sink = RecordingPointRouteSink::default();
    let mut file = Vec::new();
    {
        let mut observer = Fp32PointRouteObserver::new(&mut sink, plan.clone()).unwrap();
        let mut emitter = PartitionDataFileEmitter::new_observed(
            &factory,
            plan.clone(),
            runtime.clone(),
            &mut observer,
        )
        .unwrap();
        emitter.emit(&mut file).unwrap();
    }

    let shape = sink.finished.unwrap();
    assert_eq!(shape.record_count, records.len() as u64);
    assert_eq!(sink.records.len(), records.len());
    let mut decoders = PageCodecDecoderPool::with_runtime(runtime);
    for (derived, expected) in sink.records.iter().zip(&records) {
        assert_eq!(derived.key.tenant, expected.key.tenant);
        assert_eq!(derived.key.resource_id, expected.key.resource_id);
        assert_eq!(
            derived.locator.partition_ordinal,
            expected.key.partition_ordinal
        );
        let start = derived.locator.fp32_page_offset as usize;
        let end = start + derived.locator.fp32_page_bytes as usize;
        let first_record_ordinal =
            u64::from_le_bytes(file[start + 56..start + 64].try_into().unwrap());
        let page = decode_partition_data_page(
            &file[start..end],
            plan.config.page,
            PartitionDataPagePosition {
                page_offset: derived.locator.fp32_page_offset,
                first_record_ordinal,
            },
            &mut decoders,
        )
        .unwrap();
        assert_eq!(page.summary.header_crc32, derived.locator.page_header_crc32);
        let routed = &page.records[derived.locator.record_ordinal as usize];
        assert_eq!(routed.key, expected.key);
        assert_eq!(routed.source_commit, expected.source_commit);
    }
}

#[test]
fn point_route_spool_streams_reopens_and_detects_damage() {
    use crate::point_route::{PointRouteFileIdentity, PointRouteRecordSource};

    let records = fp32_file_records();
    let factory = VecRecordFactory::new(records);
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan = plan_partition_data_build(
        &factory,
        fp32_file_config(PageCodecKey::lz4_fast()),
        &runtime,
    )
    .unwrap();
    let mut sink = RecordingPointRouteSink::default();
    let mut fp32_file = Vec::new();
    {
        let mut observer = Fp32PointRouteObserver::new(&mut sink, plan.clone()).unwrap();
        let mut emitter = PartitionDataFileEmitter::new_observed(
            &factory,
            plan.clone(),
            runtime.clone(),
            &mut observer,
        )
        .unwrap();
        emitter.emit(&mut fp32_file).unwrap();
    }
    let identity = PointRouteFileIdentity {
        fp32_data_file_bytes: plan.final_bytes,
        partition_model_digest: plan.config.partition_model_digest,
        locality_layout_digest: plan.identity.locality_layout_digest,
    };
    let route_shape = sink.finished.unwrap();
    let composite = plan_fp32_route_composite(plan.clone(), route_shape, identity).unwrap();
    composite.validate().unwrap();
    assert_eq!(composite.block_count, plan.shape.page_count);
    assert_eq!(
        composite.composite_bytes,
        FP32_ROUTE_COMPOSITE_HEADER_BYTES
            + PARTITION_DATA_FILE_HEADER_BYTES as u64
            + composite.block_count * FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES
            + plan.shape.page_region_bytes
            + composite.route_body_bytes
            + FP32_ROUTE_COMPOSITE_FOOTER_BYTES
    );
    assert!(composite.memory.peak_bytes > plan.memory.peak_bytes);
    let mut forged = composite.clone();
    forged.route_body_bytes += 1;
    assert!(forged.validate().is_err());
    let fp32_digest = *blake3::hash(&fp32_file).as_bytes();
    let mut body = Vec::new();
    let summary = {
        let mut writer = PointRouteSpoolBodyWriter::new(&mut body, identity);
        for record in &sink.records {
            writer.push(record).unwrap();
        }
        writer.finish().unwrap()
    };
    assert_eq!(summary.record_count, sink.records.len() as u64);
    assert_eq!(summary.body_bytes, body.len() as u64);
    let mut composite_emitter =
        Fp32RouteCompositeEmitter::new(&factory, composite.clone(), runtime).unwrap();
    let mut composite_file = Vec::new();
    composite_emitter.emit(&mut composite_file).unwrap();
    assert_eq!(composite_file.len() as u64, composite.composite_bytes);
    assert_eq!(
        blake3::hash(&composite_file[..FP32_ROUTE_COMPOSITE_HEADER_BYTES as usize])
            .to_hex()
            .as_str(),
        "abb24370e697872d6a2afa7a4929f19c4a137bd17bcb30773f5edaaa276b1cbb"
    );
    let composite_summary = composite_emitter.summary().unwrap();
    assert_eq!(composite_summary.fp32_file_digest, fp32_digest);
    assert_eq!(composite_summary.route, summary);
    assert_eq!(composite_summary.block_count, plan.shape.page_count);
    let report = verify_fp32_route_composite_source(
        &BytesSource(composite_file.clone()),
        &composite,
        &PageCodecRuntime::isolated_with_builtins(),
    )
    .unwrap();
    assert_eq!(report.checked_bytes, composite.composite_bytes);
    assert_eq!(report.checked_blocks, composite.block_count);
    assert_eq!(report.checked_records, composite.route_shape.record_count);
    let composite_source: Arc<dyn ArtifactByteSource> =
        Arc::new(BytesSource(composite_file.clone()));
    let mut extractor =
        Fp32RouteCompositeDataEmitter::new(composite_source.clone(), composite.clone()).unwrap();
    let mut extracted_fp32 = Vec::new();
    extractor.emit(&mut extracted_fp32).unwrap();
    assert_eq!(extracted_fp32, fp32_file);
    assert!(extractor.emit(&mut Vec::new()).is_err());
    let mut route_cursor = Fp32RouteCompositeRouteCursor::open(
        composite_source,
        composite.clone(),
        PageCodecRuntime::isolated_with_builtins(),
    )
    .unwrap();
    let mut streamed_routes = Vec::new();
    while let Some(route) = route_cursor.next_record().unwrap() {
        streamed_routes.push(route);
    }
    assert_eq!(streamed_routes, sink.records);
    assert!(route_cursor.next_record().unwrap().is_none());
    let first_block =
        (FP32_ROUTE_COMPOSITE_HEADER_BYTES + PARTITION_DATA_FILE_HEADER_BYTES as u64) as usize;
    let first_page = first_block + FP32_ROUTE_COMPOSITE_BLOCK_HEADER_BYTES as usize;
    let first_page_bytes = u32::from_le_bytes(
        composite_file[first_block + 12..first_block + 16]
            .try_into()
            .unwrap(),
    ) as usize;
    let first_route = first_page + first_page_bytes;
    for offset in [
        0,
        FP32_ROUTE_COMPOSITE_HEADER_BYTES as usize,
        first_block,
        first_page,
        first_route,
        composite_file.len() - 1,
    ] {
        let mut damaged = composite_file.clone();
        damaged[offset] ^= 1;
        assert!(
            verify_fp32_route_composite_source(
                &BytesSource(damaged),
                &composite,
                &PageCodecRuntime::isolated_with_builtins(),
            )
            .is_err()
        );
    }
    let mut damaged_page = composite_file.clone();
    damaged_page[first_page] ^= 1;
    let mut damaged_extractor =
        Fp32RouteCompositeDataEmitter::new(Arc::new(BytesSource(damaged_page)), composite.clone())
            .unwrap();
    assert!(damaged_extractor.emit(&mut Vec::new()).is_err());
    let mut damaged_route = composite_file.clone();
    damaged_route[first_route] ^= 1;
    let mut damaged_cursor = Fp32RouteCompositeRouteCursor::open(
        Arc::new(BytesSource(damaged_route)),
        composite.clone(),
        PageCodecRuntime::isolated_with_builtins(),
    )
    .unwrap();
    let mut rejected = false;
    loop {
        match damaged_cursor.next_record() {
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(_) => {
                rejected = true;
                break;
            }
        }
    }
    assert!(rejected);
    assert!(composite_emitter.emit(&mut Vec::new()).is_err());
    let header = encode_point_route_spool_header(identity, fp32_digest, summary).unwrap();
    assert_eq!(
        blake3::hash(&header).to_hex().as_str(),
        "5175fb92dec3c0d44feb5ac3102abd4c894dad89f7b7d0ae089b296697aa9040"
    );
    assert_eq!(
        inspect_point_route_spool_header(&header, identity, fp32_digest).unwrap(),
        summary
    );
    let mut spool = header.to_vec();
    spool.extend_from_slice(&body);
    let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(spool.clone()));
    let mut cursor =
        PointRouteSpoolCursor::open(source, 0, spool.len() as u64, identity, fp32_digest).unwrap();
    assert_eq!(cursor.summary(), summary);
    let mut reopened = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        reopened.push(record);
    }
    assert_eq!(reopened, sink.records);
    assert!(cursor.next_record().unwrap().is_none());

    for byte in 0..header.len() {
        for bit in 0..8 {
            let mut damaged = header;
            damaged[byte] ^= 1 << bit;
            assert!(inspect_point_route_spool_header(&damaged, identity, fp32_digest).is_err());
        }
    }

    for offset in [
        0,
        56,
        88,
        120,
        POINT_ROUTE_SPOOL_HEADER_BYTES + 20,
        spool.len() - 1,
    ] {
        let mut damaged = spool.clone();
        damaged[offset] ^= 1;
        let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(damaged));
        if let Ok(mut cursor) =
            PointRouteSpoolCursor::open(source, 0, spool.len() as u64, identity, fp32_digest)
        {
            while cursor.next_record().is_ok_and(|record| record.is_some()) {}
            assert!(cursor.next_record().is_err());
        }
    }
    assert!(
        PointRouteSpoolCursor::open(
            Arc::new(BytesSource(spool)),
            0,
            summary.file_bytes,
            identity,
            [0x99; 32],
        )
        .is_err()
    );

    let mut empty_body = Vec::new();
    let empty_summary = PointRouteSpoolBodyWriter::new(&mut empty_body, identity)
        .finish()
        .unwrap();
    assert!(empty_body.is_empty());
    let empty_header =
        encode_point_route_spool_header(identity, fp32_digest, empty_summary).unwrap();
    let mut empty_cursor = PointRouteSpoolCursor::open(
        Arc::new(BytesSource(empty_header.to_vec())),
        0,
        POINT_ROUTE_SPOOL_HEADER_BYTES as u64,
        identity,
        fp32_digest,
    )
    .unwrap();
    assert!(empty_cursor.next_record().unwrap().is_none());
}

#[test]
fn empty_fp32_route_composite_is_canonical_and_verifiable() {
    use crate::point_route::{
        PointRouteFileIdentity, PointRoutePipelineShape, PointRouteRecordSource,
    };

    let factory = VecRecordFactory::new(Vec::new());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let fp32 = plan_partition_data_build(&factory, fp32_file_config(PageCodecKey::raw()), &runtime)
        .unwrap();
    let identity = PointRouteFileIdentity {
        fp32_data_file_bytes: fp32.final_bytes,
        partition_model_digest: fp32.config.partition_model_digest,
        locality_layout_digest: fp32.identity.locality_layout_digest,
    };
    let plan =
        plan_fp32_route_composite(fp32, PointRoutePipelineShape::default(), identity).unwrap();
    assert_eq!(
        plan.composite_bytes,
        FP32_ROUTE_COMPOSITE_HEADER_BYTES
            + PARTITION_DATA_FILE_HEADER_BYTES as u64
            + FP32_ROUTE_COMPOSITE_FOOTER_BYTES
    );
    let mut emitter =
        Fp32RouteCompositeEmitter::new(&factory, plan.clone(), runtime.clone()).unwrap();
    let mut file = Vec::new();
    emitter.emit(&mut file).unwrap();
    let report =
        verify_fp32_route_composite_source(&BytesSource(file.clone()), &plan, &runtime).unwrap();
    assert_eq!(report.checked_blocks, 0);
    assert_eq!(report.checked_records, 0);
    assert_eq!(
        report.summary.route.body_digest,
        *blake3::hash(&[]).as_bytes()
    );
    let source: Arc<dyn ArtifactByteSource> = Arc::new(BytesSource(file));
    let mut extractor = Fp32RouteCompositeDataEmitter::new(source.clone(), plan.clone()).unwrap();
    let mut fp32 = Vec::new();
    extractor.emit(&mut fp32).unwrap();
    assert_eq!(fp32.len() as u64, plan.fp32.final_bytes);
    let mut cursor = Fp32RouteCompositeRouteCursor::open(source, plan, runtime).unwrap();
    assert!(cursor.next_record().unwrap().is_none());
}

#[test]
fn empty_file_observer_finishes_without_a_page() {
    let factory = VecRecordFactory::new(Vec::new());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan =
        plan_partition_data_build(&factory, file_config(PageCodecKey::raw()), &runtime).unwrap();
    let mut observer = RecordingObserver::default();
    let mut emitter =
        PartitionDataFileEmitter::new_observed(&factory, plan, runtime, &mut observer).unwrap();
    emitter.emit(&mut Vec::new()).unwrap();
    drop(emitter);
    assert!(observer.pages.is_empty());
    assert_eq!(observer.finished.unwrap().record_count, 0);
}

#[test]
fn empty_file_plan_and_header_are_canonical() {
    let factory = VecRecordFactory::new(Vec::new());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan =
        plan_partition_data_build(&factory, file_config(PageCodecKey::raw()), &runtime).unwrap();
    assert_eq!(plan.shape, PartitionDataBuildShape::default());
    assert_eq!(plan.final_bytes, PARTITION_DATA_FILE_HEADER_BYTES as u64);
    assert_eq!(
        plan.identity.locality_layout_digest,
        *blake3::hash(&[]).as_bytes()
    );
    assert_eq!(plan.summary.pages_digest, *blake3::hash(&[]).as_bytes());
    let mut emitter =
        PartitionDataFileEmitter::new(&factory, plan.clone(), runtime.clone()).unwrap();
    let mut file = Vec::new();
    emitter.emit(&mut file).unwrap();
    let report = verify_partition_data_source(&BytesSource(file), &plan, &runtime).unwrap();
    assert_eq!(report.checked_pages, 0);
    assert_eq!(report.checked_records, 0);
}

#[test]
fn file_header_detects_every_single_bit_change_and_has_frozen_bytes() {
    let factory = VecRecordFactory::new(file_records());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan = plan_partition_data_build(&factory, file_config(PageCodecKey::lz4_fast()), &runtime)
        .unwrap();
    let header = encode_partition_data_file_header(plan.identity, plan.summary).unwrap();
    assert_eq!(
        blake3::hash(&header).to_hex().as_str(),
        "7b83941e9b3f46e95876c2f8dabd8941c759597b2c235c602ab349a98bd42bc8"
    );
    assert_eq!(
        inspect_partition_data_file_header(&header, plan.identity).unwrap(),
        plan.summary
    );
    for index in 0..header.len() {
        for bit in 0..8 {
            let mut damaged = header;
            damaged[index] ^= 1 << bit;
            assert!(inspect_partition_data_file_header(&damaged, plan.identity).is_err());
        }
    }
}

#[test]
fn replay_drift_and_forged_plan_fail_closed() {
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let drifting = VecRecordFactory::drifting(file_records());
    let plan = plan_partition_data_build(
        &drifting,
        file_config(PageCodecKey::zstd_level1()),
        &runtime,
    )
    .unwrap();
    let mut emitter =
        PartitionDataFileEmitter::new(&drifting, plan.clone(), runtime.clone()).unwrap();
    assert!(emitter.emit(&mut Vec::new()).is_err());

    let stable = VecRecordFactory::new(file_records());
    let mut forged = plan;
    forged.memory.peak_bytes -= 1;
    let opens = stable.opens.load(Ordering::Relaxed);
    assert!(PartitionDataFileEmitter::new(&stable, forged, runtime).is_err());
    assert_eq!(stable.opens.load(Ordering::Relaxed), opens);
}

#[test]
fn semantic_readback_rejects_damage_outside_the_header() {
    let factory = VecRecordFactory::new(file_records());
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan =
        plan_partition_data_build(&factory, file_config(PageCodecKey::zstd_level1()), &runtime)
            .unwrap();
    let mut emitter =
        PartitionDataFileEmitter::new(&factory, plan.clone(), runtime.clone()).unwrap();
    let mut file = Vec::new();
    emitter.emit(&mut file).unwrap();
    file[PARTITION_DATA_FILE_HEADER_BYTES + 7] ^= 1;
    assert!(verify_partition_data_source(&BytesSource(file), &plan, &runtime).is_err());
}

#[derive(Debug)]
struct DataFileProducer {
    plan: PartitionDataBuildPlan,
    workspace_plan: ArtifactWorkspacePlan,
    records: Vec<PartitionDataRecord>,
    runtime: PageCodecRuntime,
}

impl DataFileProducer {
    fn new() -> Self {
        let records = file_records();
        let factory = VecRecordFactory::new(records.clone());
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let plan =
            plan_partition_data_build(&factory, file_config(PageCodecKey::zstd_level1()), &runtime)
                .unwrap();
        let workspace_plan = partition_data_workspace_plan(&plan, &runtime).unwrap();
        Self {
            plan,
            workspace_plan,
            records,
            runtime,
        }
    }
}

impl ArtifactWorkspaceProducer for DataFileProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        self.workspace_plan
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let factory = VecRecordFactory::new(self.records);
        let mut emitter =
            PartitionDataFileEmitter::new(&factory, self.plan.clone(), self.runtime.clone())?;
        let receipt = write_partition_data_final(
            workspace,
            PARTITION_QUANTIZED_DATA_FILE_NAME,
            &mut emitter,
        )?;
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: 1,
                checked_entries: self.plan.shape.record_count,
                checked_pages: self.plan.shape.page_count,
                checked_bytes: receipt.checked_bytes,
                full_artifact: true,
                verification_digest: receipt.file.digest.clone(),
            },
            receipt,
        ))
    }
}

#[test]
fn persistent_workspace_writes_reopens_and_atomically_publishes_data_file() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(
            ArtifactManifestSeed {
                format: FormatVersion { major: 1, minor: 3 },
                key: cognivium_index_api::ArtifactKey {
                    index_id: IndexId::parse("partition-data-workspace").unwrap(),
                    generation: Generation(1),
                },
                provider: ProviderId::parse("builtin.vector.paged").unwrap(),
                descriptor_digest: cognivium_common::Digest::blake3(b"descriptor"),
                config_digest: cognivium_common::Digest::blake3(b"config"),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(10),
                    delta_seq: CommitSeq(10),
                    schema_generation: Generation(1),
                    policy_generation: Generation(1),
                },
            },
            Box::new(DataFileProducer::new()),
        )
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 1);
    assert_eq!(published.workspace.final_write_calls, 1);
    assert_eq!(published.workspace.final_open_calls, 1);
    assert!(published.workspace.final_read_calls > 1);
    assert_eq!(published.workspace.scratch_write_calls, 0);
    let receipt = published
        .output
        .into_receipt::<PartitionDataFinalReceipt>()
        .unwrap();
    assert_eq!(receipt.checked_bytes, receipt.file.bytes);
}

#[derive(Debug)]
struct CompositePipelineProducer {
    records: Vec<PartitionDataRecord>,
    plan: Fp32RoutePipelinePlan,
    runtime: PageCodecRuntime,
}

impl CompositePipelineProducer {
    fn new() -> Self {
        let records = fp32_file_records()
            .into_iter()
            .map(|mut record| {
                record.key.resource_id = ResourceId::parse(format!(
                    "partition-{}-{}",
                    record.key.partition_ordinal,
                    record.key.resource_id.as_str()
                ))
                .unwrap();
                record
            })
            .collect::<Vec<_>>();
        let factory = VecRecordFactory::new(records.clone());
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let fp32 = plan_partition_data_build(
            &factory,
            fp32_file_config(PageCodecKey::lz4_fast()),
            &runtime,
        )
        .unwrap();
        let mut route_shape = crate::point_route::PointRoutePipelineShape::default();
        for record in &records {
            route_shape
                .observe_key(&crate::point_route::PointRouteKey::new(
                    record.key.tenant.clone(),
                    record.key.resource_id.clone(),
                ))
                .unwrap();
        }
        let identity = crate::point_route::PointRouteFileIdentity {
            fp32_data_file_bytes: fp32.final_bytes,
            partition_model_digest: fp32.config.partition_model_digest,
            locality_layout_digest: fp32.identity.locality_layout_digest,
        };
        let composite = plan_fp32_route_composite(fp32, route_shape, identity).unwrap();
        let point_route = crate::point_route::plan_point_route_pipeline(
            route_shape,
            SortPolicy {
                run_memory_bytes: 64 * 1024,
                maximum_records_per_run: 17,
                fan_in: 3,
                duplicate_policy: DuplicatePolicy::Reject,
                ..SortPolicy::default()
            },
            16 * 1024,
        )
        .unwrap();
        let plan = plan_fp32_route_pipeline(composite, point_route).unwrap();
        Self {
            records,
            plan,
            runtime,
        }
    }

    fn produce_in(
        self,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let factory = VecRecordFactory::new(self.records);
        let deadline = Deadline::after(Duration::from_secs(30));
        let mut scratch_budget = ResourceBudget::new(1_000_000, 1 << 30, deadline);
        let mut final_budget = ResourceBudget::new(1_000_000, 1 << 30, deadline);
        let receipt = build_fp32_route_finals(
            &factory,
            workspace,
            self.plan,
            self.runtime,
            Fp32RouteFinalNames {
                fp32: PARTITION_FP32_DATA_FILE_NAME,
                point_route: PARTITION_POINT_ROUTE_FILE_NAME,
            },
            Fp32RouteScrubBudgets {
                scratch: &mut scratch_budget,
                final_file: &mut final_budget,
            },
        )?;
        let mut verification_hasher = blake3::Hasher::new();
        verification_hasher.update(receipt.fp32_file.digest.value.as_bytes());
        verification_hasher.update(receipt.point_route_file.digest.value.as_bytes());
        let verification_digest =
            Digest::from_blake3_bytes(*verification_hasher.finalize().as_bytes());
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: 2,
                checked_entries: receipt.fp32_verification.checked_records,
                checked_pages: receipt
                    .fp32_verification
                    .checked_pages
                    .checked_add(receipt.point_route_final_scrub.node_count)
                    .ok_or_else(|| StableError::new("TEST_COMPOSITE", "page count overflow"))?,
                checked_bytes: receipt
                    .fp32_file
                    .bytes
                    .checked_add(receipt.point_route_file.bytes)
                    .ok_or_else(|| StableError::new("TEST_COMPOSITE", "byte count overflow"))?,
                full_artifact: true,
                verification_digest,
            },
            receipt,
        ))
    }
}

impl ArtifactWorkspaceProducer for CompositePipelineProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        self.plan.workspace
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        (*self).produce_in(workspace)
    }
}

fn composite_seed(generation: u64) -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 3 },
        key: cognivium_index_api::ArtifactKey {
            index_id: IndexId::parse("partition-composite-workspace").unwrap(),
            generation: Generation(generation),
        },
        provider: ProviderId::parse("builtin.vector.paged").unwrap(),
        descriptor_digest: Digest::blake3(b"composite-descriptor"),
        config_digest: Digest::blake3(b"composite-config"),
        watermark: IndexWatermark {
            base_seq: CommitSeq(10),
            delta_seq: CommitSeq(10),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    }
}

#[test]
fn persistent_composite_pipeline_publishes_two_verified_finals_and_cleans_scratch() {
    let producer = CompositePipelineProducer::new();
    let plan = producer.plan.clone();
    assert_eq!(plan.workspace.final_file_count, 2);
    assert!(
        plan.workspace.maximum_scratch_bytes
            >= plan
                .composite
                .composite_bytes
                .checked_add(plan.point_route.maximum_scratch_bytes)
                .unwrap()
    );
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(composite_seed(1), Box::new(producer))
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 2);
    assert_eq!(published.workspace.final_write_calls, 2);
    assert_eq!(published.workspace.final_open_calls, 2);
    assert!(published.workspace.scratch_write_calls > 2);
    assert_eq!(
        published.workspace.scratch_write_calls,
        published.workspace.scratch_remove_calls
    );
    let receipt = published
        .output
        .into_receipt::<Fp32RoutePipelineReceipt>()
        .unwrap();
    assert_eq!(
        receipt.fp32_verification.checked_records,
        plan.composite.route_shape.record_count
    );
    assert_eq!(
        receipt.point_route_final_scrub.entry_count,
        plan.composite.route_shape.record_count
    );
    assert!(receipt.scratch_peak_bytes <= plan.workspace.maximum_scratch_bytes);
    assert!(receipt.scratch_peak_entries <= plan.workspace.maximum_scratch_entries);
}

#[derive(Debug, Clone, Copy)]
enum CompositeFaultAction {
    Error,
    Panic,
    Exit,
}

struct CompositeFaultWorkspace<'a> {
    inner: &'a mut dyn ArtifactBuildWorkspace,
    calls: std::cell::Cell<u64>,
    fail_at: u64,
    action: CompositeFaultAction,
}

impl CompositeFaultWorkspace<'_> {
    fn trip(&self) -> Result<()> {
        let call = self
            .calls
            .get()
            .checked_add(1)
            .ok_or_else(|| StableError::new("TEST_COMPOSITE_FAULT", "call count overflow"))?;
        self.calls.set(call);
        if call != self.fail_at {
            return Ok(());
        }
        match self.action {
            CompositeFaultAction::Error => Err(StableError::new(
                "TEST_COMPOSITE_FAULT",
                "injected composite workspace failure",
            )),
            CompositeFaultAction::Panic => panic!("injected composite workspace panic"),
            CompositeFaultAction::Exit => std::process::exit(86),
        }
    }
}

impl ArtifactBuildWorkspace for CompositeFaultWorkspace<'_> {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        self.trip()?;
        self.inner.write_scratch(emitter)
    }

    fn write_seekable_scratch(
        &mut self,
        emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ScratchArtifact> {
        self.trip()?;
        self.inner.write_seekable_scratch(emitter)
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        self.trip()?;
        self.inner.open_scratch(id)
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.trip()?;
        self.inner.remove_scratch(id)
    }

    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        self.trip()?;
        self.inner.write_final(name, emitter)
    }

    fn open_final(&self, name: &str) -> Result<ArtifactRangeFile> {
        self.trip()?;
        self.inner.open_final(name)
    }
}

#[derive(Debug)]
struct CompositeFaultProducer {
    inner: CompositePipelineProducer,
    fail_at: u64,
    action: CompositeFaultAction,
}

#[derive(Debug)]
struct CompositeFaultReceipt {
    pipeline: Fp32RoutePipelineReceipt,
    workspace_calls: u64,
}

impl CompositeFaultProducer {
    fn new(fail_at: u64, action: CompositeFaultAction) -> Self {
        Self {
            inner: CompositePipelineProducer::new(),
            fail_at,
            action,
        }
    }
}

impl ArtifactWorkspaceProducer for CompositeFaultProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        self.inner.plan.workspace
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let mut faulting = CompositeFaultWorkspace {
            inner: workspace,
            calls: std::cell::Cell::new(0),
            fail_at: self.fail_at,
            action: self.action,
        };
        let output = self.inner.produce_in(&mut faulting)?;
        let verification = output.verification.clone();
        let pipeline = output.into_receipt::<Fp32RoutePipelineReceipt>()?;
        Ok(ArtifactWorkspaceBuildOutput::new(
            verification,
            CompositeFaultReceipt {
                pipeline,
                workspace_calls: faulting.calls.get(),
            },
        ))
    }
}

fn composite_workspace_call_count() -> u64 {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(
            composite_seed(800),
            Box::new(CompositeFaultProducer::new(
                u64::MAX,
                CompositeFaultAction::Error,
            )),
        )
        .unwrap();
    let receipt = published
        .output
        .into_receipt::<CompositeFaultReceipt>()
        .unwrap();
    assert_eq!(
        receipt.pipeline.fp32_verification.checked_records,
        receipt.pipeline.point_route_final_scrub.entry_count
    );
    receipt.workspace_calls
}

fn retry_composite_generation(root: &std::path::Path, generation: u64) {
    let store = LocalArtifactStore::open(root).unwrap();
    let seed = composite_seed(generation);
    assert!(!store.contains(&seed.key).unwrap());
    store
        .publish_workspace(seed, Box::new(CompositePipelineProducer::new()))
        .unwrap();
}

#[test]
fn composite_pipeline_every_workspace_call_error_is_invisible_and_retryable() {
    let calls = composite_workspace_call_count();
    assert!(calls > 10);
    for fail_at in 1..=calls {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let seed = composite_seed(900 + fail_at);
        let error = store
            .publish_workspace(
                seed.clone(),
                Box::new(CompositeFaultProducer::new(
                    fail_at,
                    CompositeFaultAction::Error,
                )),
            )
            .unwrap_err();
        assert_eq!(error.code, "TEST_COMPOSITE_FAULT", "call {fail_at}");
        assert!(!store.contains(&seed.key).unwrap(), "call {fail_at}");
        drop(store);
        retry_composite_generation(root.path(), seed.key.generation.0);
    }
}

#[test]
fn composite_pipeline_every_workspace_call_panic_is_invisible_and_retryable() {
    let calls = composite_workspace_call_count();
    for fail_at in 1..=calls {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let seed = composite_seed(1_000 + fail_at);
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = store.publish_workspace(
                seed.clone(),
                Box::new(CompositeFaultProducer::new(
                    fail_at,
                    CompositeFaultAction::Panic,
                )),
            );
        }));
        assert!(unwind.is_err(), "call {fail_at}");
        assert!(!store.contains(&seed.key).unwrap(), "call {fail_at}");
        drop(store);
        retry_composite_generation(root.path(), seed.key.generation.0);
    }
}

#[test]
fn composite_pipeline_every_workspace_call_process_exit_recovers_and_retries() {
    let calls = composite_workspace_call_count();
    for fail_at in 1..=calls {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let generation = 1_100 + fail_at;
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("partition_data::tests::composite_pipeline_process_exit_probe")
            .arg("--nocapture")
            .env("COGNIVIUM_COMPOSITE_EXIT_ROOT", root.path())
            .env("COGNIVIUM_COMPOSITE_EXIT_CALL", fail_at.to_string())
            .env(
                "COGNIVIUM_COMPOSITE_EXIT_GENERATION",
                generation.to_string(),
            )
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86), "call {fail_at}");
        retry_composite_generation(root.path(), generation);
    }
}

#[test]
fn composite_pipeline_process_exit_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_COMPOSITE_EXIT_ROOT") else {
        return;
    };
    let fail_at = std::env::var("COGNIVIUM_COMPOSITE_EXIT_CALL")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let generation = std::env::var("COGNIVIUM_COMPOSITE_EXIT_GENERATION")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let store = LocalArtifactStore::open(root).unwrap();
    let _ = store.publish_workspace(
        composite_seed(generation),
        Box::new(CompositeFaultProducer::new(
            fail_at,
            CompositeFaultAction::Exit,
        )),
    );
    panic!("composite process-exit call {fail_at} was not reached");
}
