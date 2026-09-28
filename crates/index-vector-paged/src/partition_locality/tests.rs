use std::collections::BTreeMap;
use std::io;
use std::io::Cursor;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result, StableError};
use cognivium_external_sort::{
    DuplicatePolicy, RunCompression, RunWriter, SortPlan, SortPolicy, SortRecord,
};
use cognivium_index_api::VectorMetric;
use cognivium_index_api::partitioning::{VectorPartitioner, VectorPartitioningSpec};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFile, ArtifactFileEmitter, ArtifactRangeFile,
    ArtifactReadWriteSeek, ArtifactSeekableFileEmitter, ScratchArtifact, ScratchId,
};
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;

use super::*;

fn identity() -> PartitionLocalityIdentity {
    PartitionLocalityIdentity {
        dimension: 4,
        partition_count: 256,
    }
}

fn record(
    tenant: &str,
    partition: u32,
    locality: [u8; 16],
    resource: &str,
    seed: f32,
) -> PartitionLocalityRecord {
    PartitionLocalityRecord {
        key: PartitionLocalityKey::new(
            TenantId::parse(tenant).unwrap(),
            partition,
            LocalityKey(locality),
            ResourceId::parse(resource).unwrap(),
        ),
        source_commit: CommitSeq(seed.to_bits() as u64),
        vector: vec![seed, -seed, seed + 0.5, seed * 2.0],
    }
}

#[test]
fn wire_key_order_is_exactly_typed_tuple_order() {
    let mut records = [
        record("a", 10, [0; 16], "z", 1.0),
        record("a", 2, [255; 16], "a", 2.0),
        record("a", 2, [0; 16], "z", 3.0),
        record("a", 2, [0; 16], "a", 4.0),
        record("aa", 0, [0; 16], "a", 5.0),
        record("租户", 0, [0; 16], "资源", 6.0),
    ];
    records.sort_by(|left, right| left.key.cmp(&right.key));
    let typed = records
        .iter()
        .map(|record| record.key.clone())
        .collect::<Vec<_>>();
    let mut encoded = records
        .iter()
        .map(|record| {
            encode_partition_locality_record(record, identity())
                .unwrap()
                .0
        })
        .collect::<Vec<_>>();
    encoded.sort();
    let decoded = encoded
        .iter()
        .map(|key| decode_key(key).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(decoded, typed);
}

#[test]
fn record_round_trip_preserves_every_fp32_bit_and_binds_key_to_value() {
    let original = record("租户-a", 17, [0x5a; 16], "资源-1", 1.25);
    let (key, value) = encode_partition_locality_record(&original, identity()).unwrap();
    let decoded = decode_partition_locality_record(&key, &value, identity()).unwrap();
    assert_eq!(decoded.key, original.key);
    assert_eq!(decoded.source_commit, original.source_commit);
    assert_eq!(
        decoded
            .vector
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>(),
        original
            .vector
            .iter()
            .map(|v| v.to_bits())
            .collect::<Vec<_>>()
    );
    assert_eq!(decoded.assignment(), original.assignment());

    let other = record("租户-a", 18, [0x5a; 16], "资源-1", 1.25);
    let other_key = encode_partition_locality_record(&other, identity())
        .unwrap()
        .0;
    assert_eq!(
        decode_partition_locality_record(&other_key, &value, identity())
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_LOCALITY_CORRUPT"
    );
}

#[test]
fn every_wire_byte_is_protected_and_nonfinite_values_fail_closed() {
    let original = record("tenant", 7, [0x33; 16], "resource", 2.5);
    let (key, value) = encode_partition_locality_record(&original, identity()).unwrap();
    for offset in 0..key.len() {
        let mut damaged = key.clone();
        damaged[offset] ^= 1;
        assert!(
            decode_partition_locality_record(&damaged, &value, identity()).is_err(),
            "key byte {offset} was not protected"
        );
    }
    for offset in 0..value.len() {
        let mut damaged = value.clone();
        damaged[offset] ^= 1;
        assert!(
            decode_partition_locality_record(&key, &damaged, identity()).is_err(),
            "value byte {offset} was not protected"
        );
    }
    let mut invalid = original;
    invalid.vector[2] = f32::NAN;
    assert!(encode_partition_locality_record(&invalid, identity()).is_err());
}

#[test]
fn exact_shape_uses_same_record_tuple_max_and_reproduces_sort_shape() {
    let long_tenant = "t".repeat(100);
    let long_resource = "r".repeat(80);
    let records = vec![
        record(&long_tenant, 0, [0; 16], "r", 1.0),
        record("t", 1, [1; 16], &long_resource, 2.0),
    ];
    let shape = PartitionLocalityShape::from_records(&records, identity()).unwrap();
    assert_eq!(shape.record_count, 2);
    assert_eq!(shape.tenant_bytes, 101);
    assert_eq!(shape.resource_id_bytes, 81);
    assert_eq!(shape.maximum_tuple_bytes, 101);
    let sort = shape.sort_source_shape().unwrap();
    let encoded = records
        .iter()
        .map(|record| encode_partition_locality_record(record, identity()).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        sort.key_bytes,
        encoded.iter().map(|(key, _)| key.len() as u64).sum::<u64>()
    );
    assert_eq!(
        sort.value_bytes,
        encoded
            .iter()
            .map(|(_, value)| value.len() as u64)
            .sum::<u64>()
    );
    assert_eq!(
        sort.maximum_key_bytes,
        encoded
            .iter()
            .map(|(key, _)| key.len() as u32)
            .max()
            .unwrap()
    );
}

fn plan(shape: PartitionLocalityShape) -> SortPlan {
    plan_with(shape, SortPolicy::default())
}

fn plan_with(shape: PartitionLocalityShape, policy: SortPolicy) -> SortPlan {
    SortPlan::build(
        shape.sort_source_shape().unwrap(),
        SortPolicy {
            duplicate_policy: DuplicatePolicy::Reject,
            run_compression: RunCompression::Raw,
            ..policy
        },
    )
    .unwrap()
}

#[derive(Debug)]
struct MemorySource(Vec<u8>);

impl ArtifactByteSource for MemorySource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = offset as usize;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflow"))?;
        let source = self
            .0
            .get(start..end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short source"))?;
        output.copy_from_slice(source);
        Ok(())
    }
}

#[derive(Debug)]
struct VecRecordSource(std::vec::IntoIter<PartitionLocalityRecord>);

impl PartitionLocalityRecordSource for VecRecordSource {
    fn next_record(&mut self) -> Result<Option<PartitionLocalityRecord>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct VecAuthoritySource(std::vec::IntoIter<PartitionLocalityAuthorityRecord>);

impl PartitionLocalityAuthoritySource for VecAuthoritySource {
    fn next_authority(&mut self) -> Result<Option<PartitionLocalityAuthorityRecord>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct VecAuthorityFactory(Vec<PartitionLocalityAuthorityRecord>);

impl PartitionLocalityAuthorityFactory for VecAuthorityFactory {
    fn open(&self) -> Result<Box<dyn PartitionLocalityAuthoritySource + '_>> {
        Ok(Box::new(VecAuthoritySource(self.0.clone().into_iter())))
    }
}

#[derive(Debug, Default)]
struct MemoryWorkspace {
    next: u64,
    scratch: BTreeMap<ScratchId, Vec<u8>>,
}

impl MemoryWorkspace {
    fn insert(&mut self, bytes: Vec<u8>) -> ScratchArtifact {
        self.next += 1;
        let id = ScratchId::from_workspace(self.next);
        let artifact = ScratchArtifact {
            id,
            bytes: bytes.len() as u64,
            digest: Digest::blake3(&bytes),
            source: Arc::new(MemorySource(bytes.clone())),
        };
        self.scratch.insert(id, bytes);
        artifact
    }
}

impl ArtifactBuildWorkspace for MemoryWorkspace {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes)?;
        Ok(self.insert(bytes))
    }

    fn write_seekable_scratch(
        &mut self,
        emitter: &mut dyn ArtifactSeekableFileEmitter,
    ) -> Result<ScratchArtifact> {
        let mut output = Cursor::new(Vec::new());
        emitter.emit(&mut output as &mut dyn ArtifactReadWriteSeek)?;
        Ok(self.insert(output.into_inner()))
    }

    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        let bytes = self
            .scratch
            .get(&id)
            .ok_or_else(|| StableError::new("TEST_WORKSPACE", "missing scratch"))?;
        Ok(ScratchArtifact {
            id,
            bytes: bytes.len() as u64,
            digest: Digest::blake3(bytes),
            source: Arc::new(MemorySource(bytes.clone())),
        })
    }

    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.scratch
            .remove(&id)
            .ok_or_else(|| StableError::new("TEST_WORKSPACE", "missing scratch"))?;
        Ok(())
    }

    fn write_final(&mut self, _: &str, _: &mut dyn ArtifactFileEmitter) -> Result<ArtifactFile> {
        Err(StableError::new("TEST_WORKSPACE", "final unsupported"))
    }

    fn open_final(&self, _: &str) -> Result<ArtifactRangeFile> {
        Err(StableError::new("TEST_WORKSPACE", "final unsupported"))
    }
}

#[test]
fn verified_external_run_cursor_round_trips_sorted_typed_records() {
    let mut records = vec![
        record("b", 1, [2; 16], "2", 4.0),
        record("a", 2, [1; 16], "1", 3.0),
        record("a", 1, [9; 16], "9", 2.0),
    ];
    records.sort_by(|left, right| left.key.cmp(&right.key));
    let shape = PartitionLocalityShape::from_records(&records, identity()).unwrap();
    let plan = plan(shape);
    let encoded = records
        .iter()
        .map(|record| {
            let (key, value) = encode_partition_locality_record(record, identity()).unwrap();
            SortRecord::new(key, value).unwrap()
        })
        .collect::<Vec<_>>();
    let body_bytes = encoded
        .iter()
        .map(|record| record.encoded_bytes().unwrap())
        .sum();
    let mut bytes = Vec::new();
    let mut writer = RunWriter::new(
        &mut bytes,
        plan,
        encoded.len() as u64,
        body_bytes,
        encoded.first().unwrap().key(),
        encoded.last().unwrap().key(),
    )
    .unwrap();
    for record in &encoded {
        writer.push(record).unwrap();
    }
    writer.finish().unwrap();

    let mut cursor = PartitionLocalityExternalRunCursor::open(
        Arc::new(MemorySource(bytes)),
        plan,
        shape,
        identity(),
    )
    .unwrap();
    assert_eq!(cursor.record_count(), records.len() as u64);
    let mut decoded = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        decoded.push(record);
    }
    assert_eq!(decoded, records);
}

#[test]
fn verified_locality_run_is_a_replayable_fp32_partition_data_source() {
    use crate::partition_data::{
        PartitionDataBuildConfig, PartitionDataFileEmitter, PartitionDataPageIdentity,
        PartitionDataRecordFactory, PartitionDataRepresentation, PartitionLocalityFp32DataFactory,
        PartitionLocalityQuantizedDataFactory, plan_partition_data_build,
        verify_partition_data_source,
    };
    use cognivium_index_api::quantization::{VectorQuantizationInput, VectorQuantizationSpec};
    use cognivium_index_api::segmented_quantization::{
        ReplayableVectorSource, SegmentedVectorQuantizer,
    };
    use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};
    use cognivium_vector_rabitq::SegmentedRaBitQ4;

    let mut records = vec![
        record("b", 1, [2; 16], "2", 4.0),
        record("a", 2, [1; 16], "1", 3.0),
        record("a", 1, [9; 16], "9", 2.0),
    ];
    let data_identity = PartitionLocalityIdentity {
        dimension: 64,
        partition_count: identity().partition_count,
    };
    for record in &mut records {
        let seed = record.vector[0];
        record.vector = (0..data_identity.dimension)
            .map(|index| seed + index as f32 * 0.03125)
            .collect();
    }
    let expected = {
        records.sort_by(|left, right| left.key.cmp(&right.key));
        records.clone()
    };
    records.reverse();
    let shape = PartitionLocalityShape::from_records(&records, data_identity).unwrap();
    let sort_plan = plan(shape);
    let mut source = VecRecordSource(records.into_iter());
    let mut workspace = MemoryWorkspace::default();
    let output = sort_partition_locality_records(
        &mut source,
        &mut workspace,
        sort_plan,
        shape,
        data_identity,
    )
    .unwrap();
    let run = output.run.as_ref().unwrap();
    let page = PartitionDataPageIdentity {
        representation: PartitionDataRepresentation::Fp32Authority,
        dimension: data_identity.dimension,
        representation_bytes: data_identity.dimension * 4,
        partition_count: data_identity.partition_count,
        maximum_decoded_payload_bytes: 64 * 1024,
        maximum_page_bytes: 80 * 1024,
        maximum_expansion_ratio: 512,
    };
    let factory = PartitionLocalityFp32DataFactory::new(Some(run), page).unwrap();
    assert_eq!(factory.record_count(), expected.len() as u64);
    for _ in 0..2 {
        let mut replay = factory.open().unwrap();
        for expected in &expected {
            let actual = replay.next_record().unwrap().unwrap();
            assert_eq!(actual.key.tenant, expected.key.tenant);
            assert_eq!(actual.key.partition_ordinal, expected.key.partition_ordinal);
            assert_eq!(actual.key.locality_key, expected.key.locality_key);
            assert_eq!(actual.key.resource_id, expected.key.resource_id);
            assert_eq!(actual.source_commit, expected.source_commit);
            assert_eq!(
                actual
                    .fp32_vector(page)
                    .unwrap()
                    .into_iter()
                    .map(f32::to_bits)
                    .collect::<Vec<_>>(),
                expected
                    .vector
                    .iter()
                    .copied()
                    .map(f32::to_bits)
                    .collect::<Vec<_>>()
            );
        }
        assert!(replay.next_record().unwrap().is_none());
        assert!(replay.next_record().unwrap().is_none());
    }
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let data_plan = plan_partition_data_build(
        &factory,
        PartitionDataBuildConfig {
            page,
            target_decoded_payload_bytes: 16 * 1024,
            requested_codec: PageCodecKey::raw(),
            partition_model_digest: [0x41; 32],
            representation_model_digest: [0x82; 32],
        },
        &runtime,
    )
    .unwrap();
    assert_eq!(data_plan.shape.record_count, expected.len() as u64);
    assert_eq!(data_plan.shape.nonempty_partition_count, 3);

    #[derive(Debug)]
    struct TrainingVectors(Vec<Vec<f32>>);

    impl ReplayableVectorSource for TrainingVectors {
        fn shape(&self) -> VectorQuantizationInput {
            VectorQuantizationInput {
                vector_count: self.0.len() as u64,
                vector_elements: self.0.len() as u64
                    * self.0.first().map_or(0, |vector| vector.len()) as u64,
            }
        }

        fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
            for (ordinal, vector) in self.0.iter().enumerate() {
                visitor(ordinal as u64, vector)?;
            }
            Ok(())
        }
    }

    let quantizer = SegmentedRaBitQ4::new();
    let quant_spec = VectorQuantizationSpec {
        dimension: data_identity.dimension,
        metric: VectorMetric::L2,
        curvature_bits: 1.0_f64.to_bits(),
        build_seed: 19,
    };
    let mut training = TrainingVectors(
        expected
            .iter()
            .map(|record| record.vector.clone())
            .collect(),
    );
    let model_artifact = quantizer.train_model(quant_spec, &mut training).unwrap();
    let model = quantizer.open_model(quant_spec, &model_artifact).unwrap();
    let codes = model.fixed_width_codes().unwrap();
    let code_shape = codes.code_shape().unwrap().validate(quant_spec).unwrap();
    let quant_page = PartitionDataPageIdentity {
        representation: PartitionDataRepresentation::QuantizedCandidate,
        dimension: data_identity.dimension,
        representation_bytes: code_shape.code_bytes_per_vector,
        partition_count: data_identity.partition_count,
        maximum_decoded_payload_bytes: 64 * 1024,
        maximum_page_bytes: 80 * 1024,
        maximum_expansion_ratio: 512,
    };
    let quant_factory =
        PartitionLocalityQuantizedDataFactory::new(Some(run), codes, quant_page).unwrap();
    assert_eq!(quant_factory.record_count(), expected.len() as u64);
    let quant_plan = plan_partition_data_build(
        &quant_factory,
        PartitionDataBuildConfig {
            page: quant_page,
            target_decoded_payload_bytes: 16 * 1024,
            requested_codec: PageCodecKey::raw(),
            partition_model_digest: [0x41; 32],
            representation_model_digest: quant_factory.representation_model_digest(),
        },
        &runtime,
    )
    .unwrap();
    assert_eq!(
        quant_plan.identity.locality_layout_digest,
        data_plan.identity.locality_layout_digest
    );
    assert_eq!(quant_plan.shape.record_count, data_plan.shape.record_count);
    assert_eq!(quant_plan.shape.tenant_count, data_plan.shape.tenant_count);
    assert_eq!(
        quant_plan.shape.nonempty_partition_count,
        data_plan.shape.nonempty_partition_count
    );
    assert!(quant_plan.source_memory.peak_bytes > 0);
    let mut emitter =
        PartitionDataFileEmitter::new(&quant_factory, quant_plan.clone(), runtime.clone()).unwrap();
    let mut quant_file = Vec::new();
    emitter.emit(&mut quant_file).unwrap();
    let report =
        verify_partition_data_source(&MemorySource(quant_file), &quant_plan, &runtime).unwrap();
    assert_eq!(report.checked_records, expected.len() as u64);

    let empty = PartitionLocalityFp32DataFactory::new(None, page).unwrap();
    assert_eq!(empty.record_count(), 0);
    assert!(empty.open().unwrap().next_record().unwrap().is_none());
    let empty_quant = PartitionLocalityQuantizedDataFactory::new(None, codes, quant_page).unwrap();
    assert_eq!(empty_quant.record_count(), 0);
    assert!(empty_quant.open().unwrap().next_record().unwrap().is_none());
}

#[test]
fn shared_kernel_sorts_multi_run_multi_pass_locality_records() {
    let canonical = (0..1_000_u32)
        .map(|index| {
            let mut locality = [0_u8; 16];
            locality[..4].copy_from_slice(&index.rotate_left(7).to_be_bytes());
            record(
                &format!("tenant-{:02}", index % 11),
                index % identity().partition_count,
                locality,
                &format!("resource-{index:08}"),
                index as f32 + 0.25,
            )
        })
        .collect::<Vec<_>>();
    let input = (0..1_000_usize)
        .map(|position| canonical[(position * 997) % canonical.len()].clone())
        .collect::<Vec<_>>();
    let shape = PartitionLocalityShape::from_records(&input, identity()).unwrap();
    let plan = plan_with(
        shape,
        SortPolicy {
            run_memory_bytes: 64 * 1024,
            maximum_records_per_run: 7,
            fan_in: 3,
            ..SortPolicy::default()
        },
    );
    assert!(plan.initial_runs > 1);
    assert!(plan.merge_passes > 1);
    let mut source = VecRecordSource(input.into_iter());
    let mut workspace = MemoryWorkspace::default();
    let output =
        sort_partition_locality_records(&mut source, &mut workspace, plan, shape, identity())
            .unwrap();
    assert_eq!(output.receipt.source_records, 1_000);
    assert_eq!(output.receipt.initial_runs, plan.initial_runs);
    assert_eq!(output.receipt.merge_passes, plan.merge_passes);
    assert!(output.receipt.scratch_peak_entries > 1);
    let run = output.run.unwrap();
    assert_eq!(run.artifact().bytes, output.receipt.final_run_bytes);
    assert_eq!(workspace.scratch.len(), 1);
    let run_id = run.scratch_id();
    let mut cursor = run.cursor().unwrap();
    let mut actual = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        actual.push(record);
    }
    let mut expected = canonical;
    expected.sort_by(|left, right| left.key.cmp(&right.key));
    assert_eq!(actual, expected);
    drop(cursor);
    drop(run);
    workspace.remove_scratch(run_id).unwrap();
    assert!(workspace.scratch.is_empty());
}

#[test]
fn locality_sort_rejects_cross_run_duplicates_shape_drift_and_wrong_identity() {
    let duplicated = vec![
        record("tenant", 0, [0; 16], "resource-0", 1.0),
        record("tenant", 0, [1; 16], "resource-1", 2.0),
        record("tenant", 0, [0; 16], "resource-0", 1.0),
    ];
    let duplicate_shape = PartitionLocalityShape::from_records(&duplicated, identity()).unwrap();
    let duplicate_plan = plan_with(
        duplicate_shape,
        SortPolicy {
            maximum_records_per_run: 1,
            ..SortPolicy::default()
        },
    );
    let mut source = VecRecordSource(duplicated.into_iter());
    let mut workspace = MemoryWorkspace::default();
    assert_eq!(
        sort_partition_locality_records(
            &mut source,
            &mut workspace,
            duplicate_plan,
            duplicate_shape,
            identity(),
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_PARTITION_LOCALITY_CORRUPT"
    );

    let declared = vec![
        record("tenant", 0, [0; 16], "resource-0", 1.0),
        record("tenant", 0, [1; 16], "resource-1", 2.0),
    ];
    let shape = PartitionLocalityShape::from_records(&declared, identity()).unwrap();
    let mut short = VecRecordSource(vec![declared[0].clone()].into_iter());
    let mut short_workspace = MemoryWorkspace::default();
    assert_eq!(
        sort_partition_locality_records(
            &mut short,
            &mut short_workspace,
            plan(shape),
            shape,
            identity(),
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_PARTITION_LOCALITY_SORT_CONTRACT"
    );

    let wrong_identity = PartitionLocalityIdentity {
        dimension: 5,
        ..identity()
    };
    let mut untouched = VecRecordSource(declared.into_iter());
    let mut untouched_workspace = MemoryWorkspace::default();
    assert!(
        sort_partition_locality_records(
            &mut untouched,
            &mut untouched_workspace,
            plan(shape),
            shape,
            wrong_identity,
        )
        .is_err()
    );
    assert!(untouched_workspace.scratch.is_empty());
}

#[test]
fn empty_locality_sort_has_no_run_and_no_scratch() {
    let shape = PartitionLocalityShape {
        dimension: identity().dimension,
        ..PartitionLocalityShape::default()
    };
    let mut source = VecRecordSource(Vec::new().into_iter());
    let mut workspace = MemoryWorkspace::default();
    let output = sort_partition_locality_records(
        &mut source,
        &mut workspace,
        plan(shape),
        shape,
        identity(),
    )
    .unwrap();
    assert!(output.run.is_none());
    assert_eq!(output.receipt, PartitionLocalitySortReceipt::default());
    assert!(workspace.scratch.is_empty());
}

#[test]
fn replayed_authority_profiles_assigns_and_sorts_without_collecting_assigned_records() {
    let identity = PartitionLocalityIdentity {
        dimension: 4,
        partition_count: 2,
    };
    let authority = vec![
        PartitionLocalityAuthorityRecord {
            tenant: TenantId::parse("a").unwrap(),
            resource_id: ResourceId::parse("1").unwrap(),
            source_commit: CommitSeq(1),
            vector: vec![0.0, 0.0, 0.0, 0.0],
        },
        PartitionLocalityAuthorityRecord {
            tenant: TenantId::parse("a").unwrap(),
            resource_id: ResourceId::parse("2").unwrap(),
            source_commit: CommitSeq(2),
            vector: vec![1.0, 1.0, 1.0, 1.0],
        },
        PartitionLocalityAuthorityRecord {
            tenant: TenantId::parse("b").unwrap(),
            resource_id: ResourceId::parse("1").unwrap(),
            source_commit: CommitSeq(3),
            vector: vec![10.0, 10.0, 10.0, 10.0],
        },
    ];
    let factory = VecAuthorityFactory(authority);
    let shape = profile_partition_locality_factory(&factory, identity).unwrap();
    assert_eq!(shape.record_count, 3);

    let partitioner = PortableCentroidPartitioner::new();
    let spec = VectorPartitioningSpec {
        dimension: 4,
        metric: VectorMetric::L2,
        curvature_bits: 1.0_f64.to_bits(),
        build_seed: 7,
        partition_count: 2,
        max_training_vectors: 3,
        training_iterations: 3,
    };
    let training_plan = plan_partition_model_training(&partitioner, spec.clone(), 3).unwrap();
    assert!(training_plan.memory.peak_bytes >= training_plan.memory.retained_bytes);
    let trained =
        train_partition_model_from_authority(&factory, &partitioner, &training_plan).unwrap();
    let model = partitioner.open_model(&spec, &trained.artifact).unwrap();
    let mut budget = ResourceBudget::new(
        3 * spec.partition_count as usize,
        0,
        Deadline::after(Duration::from_secs(5)),
    );
    let mut workspace = MemoryWorkspace::default();
    let output = assign_and_sort_partition_locality(
        &factory,
        model.as_ref(),
        &mut budget,
        &mut workspace,
        SortPolicy {
            maximum_records_per_run: 1,
            fan_in: 2,
            ..SortPolicy::default()
        },
    )
    .unwrap();
    assert_eq!(output.shape, shape);
    assert_eq!(output.sort.receipt.source_records, 3);
    let mut cursor = output.sort.run.as_ref().unwrap().cursor().unwrap();
    let mut keys = Vec::new();
    while let Some(record) = cursor.next_record().unwrap() {
        keys.push(record.key);
    }
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));

    let mut forged = training_plan;
    forged.memory.peak_bytes += 1;
    assert_eq!(
        train_partition_model_from_authority(&factory, &partitioner, &forged)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_LOCALITY_CONTRACT"
    );
}

#[test]
fn authority_profile_rejects_order_drift_and_shape_accumulator_matches_batch() {
    let records = vec![
        record("a", 0, [0; 16], "1", 1.0),
        record("b", 1, [1; 16], "1", 2.0),
    ];
    let mut accumulator = PartitionLocalityShapeAccumulator::new(identity()).unwrap();
    for record in &records {
        accumulator.push(record).unwrap();
    }
    assert_eq!(
        accumulator.finish().unwrap(),
        PartitionLocalityShape::from_records(&records, identity()).unwrap()
    );

    let unordered = records
        .iter()
        .rev()
        .map(|record| PartitionLocalityAuthorityRecord {
            tenant: record.key.tenant.clone(),
            resource_id: record.key.resource_id.clone(),
            source_commit: record.source_commit,
            vector: record.vector.clone(),
        })
        .collect::<Vec<_>>();
    let mut source = VecAuthoritySource(unordered.into_iter());
    assert_eq!(
        profile_partition_locality_authority(&mut source, identity())
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_LOCALITY_CORRUPT"
    );
}

#[test]
fn plan_identity_bounds_and_cross_architecture_golden_are_frozen() {
    let original = record("tenant", 7, [0x33; 16], "resource", 2.5);
    let shape =
        PartitionLocalityShape::from_records(std::slice::from_ref(&original), identity()).unwrap();
    let plan = plan(shape);
    assert_eq!(
        validate_partition_locality_sort_plan(plan, shape, false).unwrap(),
        plan
    );
    let mut wrong_policy = plan.policy;
    wrong_policy.duplicate_policy = DuplicatePolicy::KeepLast;
    let wrong = SortPlan::build(plan.shape, wrong_policy).unwrap();
    assert!(validate_partition_locality_sort_plan(wrong, shape, false).is_err());
    let (key, value) = encode_partition_locality_record(&original, identity()).unwrap();
    assert_eq!(
        blake3::hash(&key).to_hex().as_str(),
        "f1aba52cc66f5a160defbcec3816cac198fa9a87145ee1d5b0439fd77078109b"
    );
    assert_eq!(
        blake3::hash(&value).to_hex().as_str(),
        "d87f3de06e884a2d3d12551fd69551f3a471f16ddd980de7928cc754d36409eb"
    );
}

#[test]
fn identity_assignment_and_forged_shape_bounds_fail_closed() {
    for invalid in [
        PartitionLocalityIdentity {
            dimension: 0,
            ..identity()
        },
        PartitionLocalityIdentity {
            partition_count: 0,
            ..identity()
        },
        PartitionLocalityIdentity {
            partition_count: 1_048_577,
            ..identity()
        },
    ] {
        assert!(invalid.validate().is_err());
    }
    let invalid_assignment = record("tenant", 256, [0; 16], "resource", 1.0);
    assert!(encode_partition_locality_record(&invalid_assignment, identity()).is_err());
    assert!(
        PartitionLocalityShape {
            record_count: 1,
            tenant_bytes: 1,
            resource_id_bytes: (crate::config::MAX_STRING_BYTES + 1) as u64,
            maximum_tuple_bytes: (crate::config::MAX_STRING_BYTES + 2) as u32,
            dimension: 4,
        }
        .validate()
        .is_err()
    );
}
