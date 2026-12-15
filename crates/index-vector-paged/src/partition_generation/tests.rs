use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result};
use cognivium_external_sort::{DuplicatePolicy, SortPolicy};
use cognivium_index_api::partitioning::{LocalityKey, VectorPartitioner};
use cognivium_index_api::partitioning::{
    VectorPartitionModelShape, VectorPartitionerIdentity, VectorPartitioningSpec,
};
use cognivium_index_api::quantization::{VectorQuantizationInput, VectorQuantizationSpec};
use cognivium_index_api::segmented_quantization::{
    ReplayableVectorSource, SegmentedVectorQuantizer,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactByteSource, ArtifactFile, ArtifactFileEmitter,
    ArtifactManifestSeed, ArtifactRangeFile, ArtifactRangeSnapshot, ArtifactSeekableFileEmitter,
    ArtifactStore, ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan, ArtifactWorkspaceProducer,
    ArtifactWorkspaceVerification, DeltaOperation, FormatVersion, IndexDelta, IndexDescriptor,
    IndexProvider, IndexQuery, IndexWatermark, QueryCapability, ScratchArtifact, ScratchId,
    VectorMetric, VectorMetricSpec, descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;
use cognivium_vector_rabitq::SegmentedRaBitQ4;

use crate::partition_data::{
    PARTITION_DATA_FILE_HEADER_BYTES, PARTITION_FP32_DATA_FILE_NAME,
    PARTITION_POINT_ROUTE_FILE_NAME, PARTITION_QUANTIZED_DATA_FILE_NAME, PartitionDataBuildConfig,
    PartitionDataExtentReader, PartitionDataKey, PartitionDataPageIdentity, PartitionDataRecord,
    PartitionDataRecordFactory, PartitionDataRecordSource, PartitionDataRepresentation,
    plan_fp32_route_composite, plan_fp32_route_pipeline, plan_partition_data_build,
};
use crate::partition_directory::{PartitionDirectoryIndex, PartitionDirectoryMetrics};
use crate::partition_model::{
    PARTITION_MODEL_FILE_NAME, PartitionModelFileEmitter, PartitionModelFilePlan,
};
use crate::partition_quantization_model::{
    PARTITION_QUANTIZATION_MODEL_FILE_NAME, PartitionQuantizationModelFileEmitter,
    PartitionQuantizationModelFilePlan,
};
use crate::partition_query::{PartitionBaseQueryKernel, PartitionOverlayChange};
use crate::point_route::{
    PointRouteFileIdentity, PointRouteIndex, PointRouteKey, PointRouteMetrics,
    PointRoutePipelineShape, plan_point_route_pipeline,
};
use crate::{
    PagedVectorCandidateQuantization, PagedVectorCompression, PagedVectorConfig,
    PagedVectorIndexProvider, PagedVectorPartitioning, PagedVectorResources,
};

use super::*;

const QUANT_CODE_BYTES: u32 = 140;

#[derive(Debug)]
struct TestBytesSource(Vec<u8>);

impl ArtifactByteSource for TestBytesSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = usize::try_from(offset)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset exceeds usize"))?;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflows"))?;
        let source = self
            .0
            .get(start..end)
            .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range exceeds source"))?;
        output.copy_from_slice(source);
        Ok(())
    }
}

#[derive(Debug)]
struct TestFactory {
    records: Vec<PartitionDataRecord>,
}

impl TestFactory {
    fn new(records: Vec<PartitionDataRecord>) -> Self {
        Self { records }
    }
}

impl PartitionDataRecordFactory for TestFactory {
    fn open(&self) -> Result<Box<dyn PartitionDataRecordSource + '_>> {
        Ok(Box::new(TestSource {
            records: self.records.clone().into_iter(),
        }))
    }
}

#[derive(Debug)]
struct TestSource {
    records: std::vec::IntoIter<PartitionDataRecord>,
}

impl PartitionDataRecordSource for TestSource {
    fn next_record(&mut self) -> Result<Option<PartitionDataRecord>> {
        Ok(self.records.next())
    }
}

fn page_identity(representation: PartitionDataRepresentation) -> PartitionDataPageIdentity {
    PartitionDataPageIdentity {
        representation,
        dimension: 256,
        representation_bytes: match representation {
            PartitionDataRepresentation::Fp32Authority => 256 * 4,
            PartitionDataRepresentation::QuantizedCandidate => QUANT_CODE_BYTES,
        },
        partition_count: 8,
        maximum_decoded_payload_bytes: 64 * 1024,
        maximum_page_bytes: 80 * 1024,
        maximum_expansion_ratio: 512,
    }
}

fn config(
    representation: PartitionDataRepresentation,
    codec: PageCodecKey,
    partition_model_digest: [u8; 32],
    quantization_model_digest: [u8; 32],
) -> PartitionDataBuildConfig {
    PartitionDataBuildConfig {
        page: page_identity(representation),
        target_decoded_payload_bytes: 16 * 1024,
        requested_codec: codec,
        partition_model_digest,
        representation_model_digest: match representation {
            PartitionDataRepresentation::Fp32Authority => [0; 32],
            PartitionDataRepresentation::QuantizedCandidate => quantization_model_digest,
        },
    }
}

#[derive(Debug, Clone)]
struct TestQuantizationModel {
    spec: VectorQuantizationSpec,
    artifact: Arc<Vec<u8>>,
}

impl TestQuantizationModel {
    fn new() -> Self {
        let spec = VectorQuantizationSpec {
            dimension: 256,
            metric: VectorMetric::L2,
            curvature_bits: 1.0_f64.to_bits(),
            build_seed: 0x1020_3040_5060_7080,
        };
        let quantizer = SegmentedRaBitQ4::new();
        let mut source = ModelTrainingSource(
            (0..32)
                .map(|row| test_vector(row + 700, spec.dimension as usize))
                .collect(),
        );
        let artifact = Arc::new(quantizer.train_model(spec, &mut source).unwrap());
        let model = Self { spec, artifact };
        assert_eq!(
            model.plan().code_shape.code_bytes_per_vector,
            QUANT_CODE_BYTES
        );
        model
    }

    fn emitter(&self) -> PartitionQuantizationModelFileEmitter {
        PartitionQuantizationModelFileEmitter::new(
            &SegmentedRaBitQ4::new(),
            self.spec,
            self.artifact.clone(),
            16 * 1024 * 1024,
        )
        .unwrap()
    }

    fn plan(&self) -> PartitionQuantizationModelFilePlan {
        self.emitter().plan()
    }
}

#[derive(Debug, Clone)]
struct TestModel {
    identity: VectorPartitionerIdentity,
    spec: VectorPartitioningSpec,
    shape: VectorPartitionModelShape,
    artifact: Arc<Vec<u8>>,
}

impl TestModel {
    fn new() -> Self {
        let spec = VectorPartitioningSpec {
            dimension: 256,
            metric: VectorMetric::L2,
            curvature_bits: 1.0_f64.to_bits(),
            build_seed: 0x0102_0304_0506_0708,
            partition_count: 8,
            max_training_vectors: 32,
            training_iterations: 4,
        };
        let partitioner = PortableCentroidPartitioner::new();
        let mut source = ModelTrainingSource(
            (0..32)
                .map(|row| test_vector(row, spec.dimension as usize))
                .collect(),
        );
        let artifact = Arc::new(partitioner.train_model(&spec, &mut source).unwrap());
        let shape = partitioner
            .inspect_model(&spec, artifact.as_slice())
            .unwrap();
        Self {
            identity: partitioner.identity().clone(),
            shape,
            spec,
            artifact,
        }
    }

    fn emitter(&self) -> PartitionModelFileEmitter {
        PartitionModelFileEmitter::new(
            self.identity.clone(),
            self.spec.clone(),
            self.shape.clone(),
            self.artifact.clone(),
        )
        .unwrap()
    }

    fn plan(&self) -> PartitionModelFilePlan {
        self.emitter().plan().unwrap()
    }
}

#[derive(Debug)]
struct ModelTrainingSource(Vec<Vec<f32>>);

impl ReplayableVectorSource for ModelTrainingSource {
    fn shape(&self) -> VectorQuantizationInput {
        VectorQuantizationInput {
            vector_count: self.0.len() as u64,
            vector_elements: self.0.iter().map(Vec::len).sum::<usize>() as u64,
        }
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        for (ordinal, vector) in self.0.iter().enumerate() {
            visitor(ordinal as u64, vector)?;
        }
        Ok(())
    }
}

fn test_vector(row: usize, dimension: usize) -> Vec<f32> {
    (0..dimension)
        .map(|column| ((row * 37 + column * 17 + 11) % 251) as f32 / 250.0)
        .collect()
}

fn records() -> (Vec<PartitionDataRecord>, Vec<PartitionDataRecord>) {
    let fp32_page = page_identity(PartitionDataRepresentation::Fp32Authority);
    let mut fp32 = Vec::new();
    let mut quantized = Vec::new();
    for (tenant, partition) in [
        ("tenant-a", 0_u32),
        ("tenant-a", 3_u32),
        ("tenant-b", 1_u32),
        ("tenant-b", 6_u32),
    ] {
        for ordinal in 0..32_u16 {
            let mut locality = [0_u8; LocalityKey::BYTES];
            locality[..2].copy_from_slice(&ordinal.to_be_bytes());
            locality[15] = (partition as u8).wrapping_mul(31);
            let key = crate::partition_data::PartitionDataKey::new(
                TenantId::parse(tenant).unwrap(),
                partition,
                LocalityKey(locality),
                ResourceId::parse(format!(
                    "resource-{partition:02}-{ordinal:05}-long-stable-identifier"
                ))
                .unwrap(),
            );
            let source_commit = CommitSeq(10_000 + u64::from(partition) * 100 + u64::from(ordinal));
            let vector = (0..256)
                .map(|dimension| f32::from(ordinal) * 0.25 + dimension as f32 * 0.000_976_562_5)
                .collect::<Vec<_>>();
            fp32.push(
                PartitionDataRecord::from_fp32(key.clone(), source_commit, &vector, fp32_page)
                    .unwrap(),
            );
            quantized.push(PartitionDataRecord {
                key,
                source_commit,
                representation: vec![
                    (ordinal as u8) ^ (partition as u8);
                    QUANT_CODE_BYTES as usize
                ],
            });
        }
    }
    (fp32, quantized)
}

fn assigned_records(model: &TestModel) -> (Vec<PartitionDataRecord>, Vec<PartitionDataRecord>) {
    let partitioner = PortableCentroidPartitioner::new();
    let opened = partitioner
        .open_model(&model.spec, model.artifact.as_slice())
        .unwrap();
    let fp32_page = page_identity(PartitionDataRepresentation::Fp32Authority);
    let mut budget = ResourceBudget::new(10_000, 0, Deadline::after(Duration::from_secs(30)));
    let mut fp32 = Vec::new();
    for ordinal in 0..96_usize {
        let vector = test_vector(ordinal + 100, fp32_page.dimension as usize);
        let assignment = opened.assign(&vector, &mut budget).unwrap();
        let key = PartitionDataKey::new(
            TenantId::parse(format!("tenant-{}", ordinal % 3)).unwrap(),
            assignment.partition_ordinal,
            assignment.locality_key,
            ResourceId::parse(format!("resource-{ordinal:05}")).unwrap(),
        );
        fp32.push(
            PartitionDataRecord::from_fp32(key, CommitSeq(ordinal as u64 + 1), &vector, fp32_page)
                .unwrap(),
        );
    }
    fp32.sort_by(|left, right| left.key.cmp(&right.key));
    let quantization = TestQuantizationModel::new();
    let quantizer = SegmentedRaBitQ4::new();
    let opened_quantization = quantizer
        .open_model(quantization.spec, quantization.artifact.as_slice())
        .unwrap();
    let codes = opened_quantization.fixed_width_codes().unwrap();
    let quantized = fp32
        .iter()
        .map(|record| {
            let vector = record.fp32_vector(fp32_page).unwrap();
            let mut representation = vec![0_u8; QUANT_CODE_BYTES as usize];
            codes.encode_code(&vector, &mut representation).unwrap();
            PartitionDataRecord {
                key: record.key.clone(),
                source_commit: record.source_commit,
                representation,
            }
        })
        .collect();
    (fp32, quantized)
}

fn generation_plan(
    model: PartitionModelFilePlan,
    quantization_model: PartitionQuantizationModelFilePlan,
    fp32_records: &[PartitionDataRecord],
    quantized_records: &[PartitionDataRecord],
    runtime: &PageCodecRuntime,
) -> PartitionedGenerationPlan {
    let fp32_factory = TestFactory::new(fp32_records.to_vec());
    let quantized_factory = TestFactory::new(quantized_records.to_vec());
    let partition_model_digest = model.summary.file_digest;
    let fp32 = plan_partition_data_build(
        &fp32_factory,
        config(
            PartitionDataRepresentation::Fp32Authority,
            PageCodecKey::lz4_fast(),
            partition_model_digest,
            [0; 32],
        ),
        runtime,
    )
    .unwrap();
    let quantized = plan_partition_data_build(
        &quantized_factory,
        config(
            PartitionDataRepresentation::QuantizedCandidate,
            PageCodecKey::zstd_level1(),
            partition_model_digest,
            digest_bytes(&quantization_model.file.digest),
        ),
        runtime,
    )
    .unwrap();
    let mut route_shape = PointRoutePipelineShape::default();
    for record in fp32_records {
        route_shape
            .observe_key(&PointRouteKey::new(
                record.key.tenant.clone(),
                record.key.resource_id.clone(),
            ))
            .unwrap();
    }
    let route_identity = PointRouteFileIdentity {
        fp32_data_file_bytes: fp32.final_bytes,
        partition_model_digest: fp32.config.partition_model_digest,
        locality_layout_digest: fp32.identity.locality_layout_digest,
    };
    let composite = plan_fp32_route_composite(fp32, route_shape, route_identity).unwrap();
    let point_route = plan_point_route_pipeline(
        route_shape,
        SortPolicy {
            run_memory_bytes: 64 * 1024,
            maximum_records_per_run: 19,
            fan_in: 3,
            duplicate_policy: DuplicatePolicy::Reject,
            ..SortPolicy::default()
        },
        16 * 1024,
    )
    .unwrap();
    let fp32_route = plan_fp32_route_pipeline(composite, point_route).unwrap();
    plan_partitioned_generation(
        model,
        quantization_model,
        fp32_route,
        quantized,
        16 * 1024,
        runtime,
    )
    .unwrap()
}

#[derive(Debug)]
struct GenerationProducer {
    model: TestModel,
    quantization_model: TestQuantizationModel,
    fp32: Vec<PartitionDataRecord>,
    quantized: Vec<PartitionDataRecord>,
    plan: PartitionedGenerationPlan,
    runtime: PageCodecRuntime,
}

impl GenerationProducer {
    fn new(fp32: Vec<PartitionDataRecord>, quantized: Vec<PartitionDataRecord>) -> Self {
        Self::with_model(TestModel::new(), fp32, quantized)
    }

    fn with_model(
        model: TestModel,
        fp32: Vec<PartitionDataRecord>,
        quantized: Vec<PartitionDataRecord>,
    ) -> Self {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let quantization_model = TestQuantizationModel::new();
        let plan = generation_plan(
            model.plan(),
            quantization_model.plan(),
            &fp32,
            &quantized,
            &runtime,
        );
        Self {
            model,
            quantization_model,
            fp32,
            quantized,
            plan,
            runtime,
        }
    }

    fn produce_in(
        self,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let fp32 = TestFactory::new(self.fp32);
        let quantized = TestFactory::new(self.quantized);
        let mut model_emitter = self.model.emitter();
        let mut quantization_model_emitter = self.quantization_model.emitter();
        let deadline = Deadline::after(Duration::from_secs(30));
        let mut point_scratch = ResourceBudget::new(10_000_000, 1 << 30, deadline);
        let mut point_final = ResourceBudget::new(10_000_000, 1 << 30, deadline);
        let mut directory_scratch = ResourceBudget::new(10_000_000, 1 << 30, deadline);
        let mut directory_final = ResourceBudget::new(10_000_000, 1 << 30, deadline);
        let receipt = build_partitioned_generation_finals(
            PartitionedGenerationInputs {
                model: &mut model_emitter,
                quantization_model: &mut quantization_model_emitter,
                fp32: &fp32,
                quantized: &quantized,
            },
            workspace,
            self.plan,
            self.runtime,
            PartitionedGenerationFinalNames {
                model: PARTITION_MODEL_FILE_NAME,
                quantization_model: PARTITION_QUANTIZATION_MODEL_FILE_NAME,
                fp32: PARTITION_FP32_DATA_FILE_NAME,
                quantized: PARTITION_QUANTIZED_DATA_FILE_NAME,
                point_route: PARTITION_POINT_ROUTE_FILE_NAME,
                directory: PARTITION_DIRECTORY_FILE_NAME,
            },
            PartitionedGenerationBudgets {
                point_route_scratch: &mut point_scratch,
                point_route_final: &mut point_final,
                directory_scratch: &mut directory_scratch,
                directory_final: &mut directory_final,
            },
        )?;
        let mut hasher = blake3::Hasher::new();
        for digest in [
            &receipt.model.file.digest,
            &receipt.quantization_model.file.digest,
            &receipt.fp32_route.fp32_file.digest,
            &receipt.quantized.file.digest,
            &receipt.fp32_route.point_route_file.digest,
            &receipt.directory_file.digest,
        ] {
            hasher.update(digest.value.as_bytes());
        }
        let checked_pages = receipt
            .range_verification
            .fp32
            .checked_pages
            .checked_add(receipt.range_verification.quantized.checked_pages)
            .and_then(|value| value.checked_add(receipt.directory_final_scrub.node_count))
            .and_then(|value| {
                value.checked_add(receipt.fp32_route.point_route_final_scrub.node_count)
            })
            .ok_or_else(|| super::limit("test verification page count overflows"))?;
        let checked_bytes = receipt
            .fp32_route
            .fp32_file
            .bytes
            .checked_add(receipt.quantized.file.bytes)
            .and_then(|value| value.checked_add(receipt.fp32_route.point_route_file.bytes))
            .and_then(|value| value.checked_add(receipt.directory_file.bytes))
            .ok_or_else(|| super::limit("test verification bytes overflow"))?;
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: 6,
                checked_entries: receipt.range_verification.record_count,
                checked_pages,
                checked_bytes,
                full_artifact: false,
                verification_digest: Digest::from_blake3_bytes(*hasher.finalize().as_bytes()),
            },
            receipt,
        ))
    }
}

impl ArtifactWorkspaceProducer for GenerationProducer {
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

fn seed(generation: u64) -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: FormatVersion { major: 1, minor: 3 },
        key: cognivium_index_api::ArtifactKey {
            index_id: IndexId::parse("partition-generation-pipeline").unwrap(),
            generation: Generation(generation),
        },
        provider: ProviderId::parse("builtin.vector.paged").unwrap(),
        descriptor_digest: Digest::blake3(b"partition-generation-descriptor"),
        config_digest: Digest::blake3(b"partition-generation-config"),
        watermark: IndexWatermark {
            base_seq: CommitSeq(10),
            delta_seq: CommitSeq(10),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    }
}

fn digest_bytes(digest: &Digest) -> [u8; 32] {
    *blake3::Hash::from_hex(&digest.value).unwrap().as_bytes()
}

fn read_snapshot_file(snapshot: &ArtifactRangeSnapshot, name: &str) -> Vec<u8> {
    let file = snapshot.files.get(name).unwrap();
    let mut bytes = vec![0_u8; file.metadata.bytes as usize];
    file.source.read_exact_at(0, &mut bytes).unwrap();
    bytes
}

fn full_scrub(
    snapshot: &ArtifactRangeSnapshot,
    plan: &PartitionedFullScrubPlan,
    runtime: &PageCodecRuntime,
) -> PartitionedFullArtifactScrubReport {
    let registry = cognivium_index_api::partitioning::VectorPartitionerRegistry::default();
    registry
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    let quantization_registry =
        cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry::default();
    quantization_registry
        .register(Arc::new(SegmentedRaBitQ4::new()))
        .unwrap();
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut artifact_hash = ResourceBudget::new(0, u64::MAX, deadline);
    let mut model_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut quantization_model_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut data_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut assignment_budget = ResourceBudget::new(100_000, 0, deadline);
    let mut directory_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut point_route_budget = ResourceBudget::new(0, u64::MAX, deadline);
    scrub_partitioned_full_artifact(
        snapshot,
        plan,
        &registry,
        &quantization_registry,
        runtime,
        PartitionedFullScrubBudgets {
            artifact_hash: &mut artifact_hash,
            model: &mut model_budget,
            quantization_model: &mut quantization_model_budget,
            data: &mut data_budget,
            assignment: &mut assignment_budget,
            directory: &mut directory_budget,
            point_route: &mut point_route_budget,
        },
    )
    .unwrap()
}

fn self_describing_full_scrub(
    snapshot: &ArtifactRangeSnapshot,
    config: &PartitionedSelfScrubConfig,
    runtime: &PageCodecRuntime,
) -> PartitionedFullArtifactScrubReport {
    self_describing_full_scrub_with_data_budget(snapshot, config, runtime, u64::MAX).unwrap()
}

fn self_describing_full_scrub_with_data_budget(
    snapshot: &ArtifactRangeSnapshot,
    config: &PartitionedSelfScrubConfig,
    runtime: &PageCodecRuntime,
    data_io_bytes: u64,
) -> Result<PartitionedFullArtifactScrubReport> {
    let registry = cognivium_index_api::partitioning::VectorPartitionerRegistry::default();
    registry
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    let quantization_registry =
        cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry::default();
    quantization_registry
        .register(Arc::new(SegmentedRaBitQ4::new()))
        .unwrap();
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut artifact_hash = ResourceBudget::new(0, u64::MAX, deadline);
    let mut model = ResourceBudget::new(0, u64::MAX, deadline);
    let mut quantization_model = ResourceBudget::new(0, u64::MAX, deadline);
    let mut data = ResourceBudget::new(0, data_io_bytes, deadline);
    let mut assignment = ResourceBudget::new(100_000, 0, deadline);
    let mut directory = ResourceBudget::new(0, u64::MAX, deadline);
    let mut point_route = ResourceBudget::new(0, u64::MAX, deadline);
    scrub_partitioned_full_artifact_self_describing(
        snapshot,
        config,
        &registry,
        &quantization_registry,
        runtime,
        PartitionedFullScrubBudgets {
            artifact_hash: &mut artifact_hash,
            model: &mut model,
            quantization_model: &mut quantization_model,
            data: &mut data,
            assignment: &mut assignment,
            directory: &mut directory,
            point_route: &mut point_route,
        },
    )
}

#[test]
fn persistent_generation_publishes_six_verified_finals_and_cleans_scratch() {
    let (fp32, quantized) = records();
    let producer = GenerationProducer::new(fp32, quantized);
    let plan = producer.plan.clone();
    assert_eq!(plan.workspace.final_file_count, 6);
    assert_ne!(
        plan.fp32_route.composite.fp32.shape.page_count,
        plan.quantized.shape.page_count
    );
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(seed(1), Box::new(producer))
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 6);
    assert_eq!(published.workspace.final_write_calls, 6);
    assert_eq!(
        published.workspace.scratch_write_calls,
        published.workspace.scratch_remove_calls
    );
    let receipt = published
        .output
        .into_receipt::<PartitionedGenerationReceipt>()
        .unwrap();
    assert_eq!(receipt.directory_summary.entry_count, 4);
    assert_eq!(receipt.directory_summary.tenant_count, 2);
    assert_eq!(receipt.directory_summary.total_record_count, 128);
    assert_eq!(
        receipt.directory_scratch_scrub,
        receipt.directory_final_scrub
    );
    let mut golden = blake3::Hasher::new();
    for digest in [
        &receipt.model.file.digest,
        &receipt.quantization_model.file.digest,
        &receipt.fp32_route.fp32_file.digest,
        &receipt.quantized.file.digest,
        &receipt.fp32_route.point_route_file.digest,
        &receipt.directory_file.digest,
    ] {
        golden.update(digest.value.as_bytes());
    }
    assert_eq!(
        golden.finalize().to_hex().as_str(),
        "5d36a1ec0a122f733bdc3076923a65c5e73c1559402a32e1d8fd65a677215003"
    );
    assert_eq!(
        receipt.directory_final_scrub.fp32_covered_bytes,
        plan.fp32_route.composite.fp32.shape.page_region_bytes
    );
    assert_eq!(
        receipt.directory_final_scrub.quant_covered_bytes,
        plan.quantized.shape.page_region_bytes
    );
    assert!(receipt.scratch_peak_bytes <= plan.workspace.maximum_scratch_bytes);
    assert!(receipt.scratch_peak_entries <= plan.workspace.maximum_scratch_entries);
}

#[test]
fn encrypted_workspace_publishes_and_reopens_real_partition_generation() {
    let (fp32, quantized) = records();
    let producer = GenerationProducer::new(fp32, quantized);
    let plan = producer.plan.clone();
    let manifest_seed = seed(2);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = crate::encrypted_test_support::store(root.path());
    let published = store
        .publish_workspace(manifest_seed.clone(), Box::new(producer))
        .unwrap();
    assert_eq!(published.publication.logical_body().files.len(), 6);
    assert_eq!(published.workspace.final_write_calls, 6);
    assert_eq!(
        published.workspace.scratch_write_calls,
        published.workspace.scratch_remove_calls
    );
    let outer = published.publication.encrypted_manifest_digest().clone();
    let receipt = published
        .output
        .into_receipt::<PartitionedGenerationReceipt>()
        .unwrap();
    assert_eq!(receipt.directory_summary.entry_count, 4);
    assert!(receipt.scratch_peak_bytes <= plan.workspace.maximum_scratch_bytes);
    let snapshot = store.open_range(&manifest_seed.key, &outer).unwrap();
    assert_eq!(snapshot.files.len(), 6);
    for file in snapshot.files.values() {
        let mut first = [0_u8; 1];
        file.source.read_exact_at(0, &mut first).unwrap();
    }
}

#[test]
fn published_six_file_snapshot_proves_full_artifact_semantics() {
    let model = TestModel::new();
    let (fp32, quantized) = assigned_records(&model);
    let producer = GenerationProducer::with_model(model, fp32, quantized);
    let generation = producer.plan.clone();
    let manifest_seed = seed(11);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(manifest_seed.clone(), Box::new(producer))
        .unwrap();
    let snapshot = store
        .open_range(&manifest_seed.key, &published.manifest.manifest_digest)
        .unwrap();
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let scrub_plan = PartitionedFullScrubPlan::new(
        generation,
        manifest_seed,
        64 * 1024,
        17,
        16 * 1024 * 1024,
        &runtime,
    )
    .unwrap();
    scrub_plan.validate_with_runtime(&runtime).unwrap();
    let report = full_scrub(&snapshot, &scrub_plan, &runtime);
    assert!(report.full_artifact);
    assert_eq!(report.artifact.checked_files, 6);
    assert_eq!(report.checked_assignments, 96);
    assert_eq!(report.route_data.checked_routes, 96);
    assert_eq!(report.data.record_count, 96);
    assert_eq!(report.directory.total_record_count, 96);
    assert!(report.route_data.fp32_page_reads > 0);
    let self_config = PartitionedSelfScrubConfig {
        expected_manifest_seed: scrub_plan.expected_manifest_seed.clone(),
        quantization_provider: scrub_plan
            .generation
            .quantization_model
            .identity
            .provider_id
            .clone(),
        quantization_spec: scrub_plan.generation.quantization_model.spec,
        hash_buffer_bytes: scrub_plan.hash_buffer_bytes,
        route_batch_records: scrub_plan.route_batch_records,
        maximum_partition_model_file_bytes: scrub_plan.generation.model.summary.file_bytes,
        maximum_partition_model_resident_bytes: scrub_plan.maximum_model_resident_bytes,
        maximum_quantization_model_file_bytes: scrub_plan.generation.quantization_model.file.bytes,
        maximum_quantization_model_resident_bytes: scrub_plan
            .generation
            .quantization_model
            .maximum_model_resident_bytes,
    };
    assert!(self_config.memory(&snapshot, &runtime).unwrap().peak_bytes > 0);
    let self_describing = self_describing_full_scrub(&snapshot, &self_config, &runtime);
    assert!(self_describing.full_artifact);
    assert_eq!(self_describing.artifact.checked_files, 6);
    assert_eq!(self_describing.checked_assignments, 96);
    assert_eq!(self_describing.data, report.data);
    assert_eq!(self_describing.directory, report.directory);
    assert_eq!(self_describing.point_route, report.point_route);
    assert_eq!(self_describing.route_data.checked_routes, 96);
    let required_data_bytes = snapshot.files[PARTITION_FP32_DATA_FILE_NAME].metadata.bytes
        + snapshot.files[PARTITION_QUANTIZED_DATA_FILE_NAME]
            .metadata
            .bytes
        + (2 * PARTITION_DATA_FILE_HEADER_BYTES) as u64;
    assert_eq!(
        self_describing_full_scrub_with_data_budget(
            &snapshot,
            &self_config,
            &runtime,
            required_data_bytes - 1,
        )
        .unwrap_err()
        .code,
        "BUDGET_EXCEEDED"
    );
    let mut wrong_self_config = self_config.clone();
    wrong_self_config.expected_manifest_seed = seed(999);
    assert_eq!(
        wrong_self_config
            .memory(&snapshot, &runtime)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_GENERATION_CORRUPT"
    );

    let single_route_plan = PartitionedFullScrubPlan::new(
        scrub_plan.generation.clone(),
        scrub_plan.expected_manifest_seed.clone(),
        scrub_plan.hash_buffer_bytes as usize,
        1,
        scrub_plan.maximum_model_resident_bytes,
        &runtime,
    )
    .unwrap();
    let single_route = full_scrub(&snapshot, &single_route_plan, &runtime);
    assert_eq!(single_route.checked_assignments, report.checked_assignments);
    assert_eq!(single_route.route_data.checked_routes, 96);
    assert!(single_route.route_data.fp32_page_reads >= report.route_data.fp32_page_reads);

    let wrong_seed_plan = PartitionedFullScrubPlan::new(
        scrub_plan.generation.clone(),
        seed(999),
        scrub_plan.hash_buffer_bytes as usize,
        scrub_plan.route_batch_records as usize,
        scrub_plan.maximum_model_resident_bytes,
        &runtime,
    )
    .unwrap();
    let empty_registry = cognivium_index_api::partitioning::VectorPartitionerRegistry::default();
    let empty_quantization_registry =
        cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry::default();
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut no_io = ResourceBudget::new(0, 0, deadline);
    let mut no_model = ResourceBudget::new(0, 0, deadline);
    let mut no_quantization_model = ResourceBudget::new(0, 0, deadline);
    let mut no_data = ResourceBudget::new(0, 0, deadline);
    let mut no_assignment = ResourceBudget::new(0, 0, deadline);
    let mut no_directory = ResourceBudget::new(0, 0, deadline);
    let mut no_route = ResourceBudget::new(0, 0, deadline);
    assert_eq!(
        scrub_partitioned_full_artifact(
            &snapshot,
            &wrong_seed_plan,
            &empty_registry,
            &empty_quantization_registry,
            &runtime,
            PartitionedFullScrubBudgets {
                artifact_hash: &mut no_io,
                model: &mut no_model,
                quantization_model: &mut no_quantization_model,
                data: &mut no_data,
                assignment: &mut no_assignment,
                directory: &mut no_directory,
                point_route: &mut no_route,
            },
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_PARTITION_GENERATION_CORRUPT"
    );

    let registry = cognivium_index_api::partitioning::VectorPartitionerRegistry::default();
    registry
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    let quantization_registry =
        cognivium_index_api::segmented_quantization::SegmentedVectorQuantizerRegistry::default();
    quantization_registry
        .register(Arc::new(SegmentedRaBitQ4::new()))
        .unwrap();
    let mut artifact_hash = ResourceBudget::new(0, u64::MAX, deadline);
    let mut model_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut quantization_model_budget = ResourceBudget::new(
        0,
        scrub_plan.generation.quantization_model.file.bytes - 1,
        deadline,
    );
    let mut data_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut assignment_budget = ResourceBudget::new(100_000, 0, deadline);
    let mut directory_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut point_route_budget = ResourceBudget::new(0, u64::MAX, deadline);
    assert_eq!(
        scrub_partitioned_full_artifact(
            &snapshot,
            &scrub_plan,
            &registry,
            &quantization_registry,
            &runtime,
            PartitionedFullScrubBudgets {
                artifact_hash: &mut artifact_hash,
                model: &mut model_budget,
                quantization_model: &mut quantization_model_budget,
                data: &mut data_budget,
                assignment: &mut assignment_budget,
                directory: &mut directory_budget,
                point_route: &mut point_route_budget,
            },
        )
        .unwrap_err()
        .code,
        "BUDGET_EXCEEDED"
    );

    let mut artifact_hash = ResourceBudget::new(0, u64::MAX, deadline);
    let mut model_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut quantization_model_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut data_budget = ResourceBudget::new(0, scrub_plan.data_read_bytes - 1, deadline);
    let mut assignment_budget = ResourceBudget::new(100_000, 0, deadline);
    let mut directory_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut point_route_budget = ResourceBudget::new(0, u64::MAX, deadline);
    assert_eq!(
        scrub_partitioned_full_artifact(
            &snapshot,
            &scrub_plan,
            &registry,
            &quantization_registry,
            &runtime,
            PartitionedFullScrubBudgets {
                artifact_hash: &mut artifact_hash,
                model: &mut model_budget,
                quantization_model: &mut quantization_model_budget,
                data: &mut data_budget,
                assignment: &mut assignment_budget,
                directory: &mut directory_budget,
                point_route: &mut point_route_budget,
            },
        )
        .unwrap_err()
        .code,
        "BUDGET_EXCEEDED"
    );

    let mut artifact_hash = ResourceBudget::new(0, u64::MAX, deadline);
    let mut model_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut quantization_model_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut data_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut assignment_budget = ResourceBudget::new(96 * 8 - 1, 0, deadline);
    let mut directory_budget = ResourceBudget::new(0, u64::MAX, deadline);
    let mut point_route_budget = ResourceBudget::new(0, u64::MAX, deadline);
    assert_eq!(
        scrub_partitioned_full_artifact(
            &snapshot,
            &scrub_plan,
            &registry,
            &quantization_registry,
            &runtime,
            PartitionedFullScrubBudgets {
                artifact_hash: &mut artifact_hash,
                model: &mut model_budget,
                quantization_model: &mut quantization_model_budget,
                data: &mut data_budget,
                assignment: &mut assignment_budget,
                directory: &mut directory_budget,
                point_route: &mut point_route_budget,
            },
        )
        .unwrap_err()
        .code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
fn provider_reopens_six_file_generation_before_serving_queries() {
    let model = TestModel::new();
    let (fp32, quantized) = assigned_records(&model);
    let producer = GenerationProducer::with_model(model, fp32, quantized);
    let resources = PagedVectorResources::isolated(64 * 1024 * 1024);
    resources
        .partitioners
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    resources
        .segmented_quantizers
        .register(Arc::new(SegmentedRaBitQ4::new()))
        .unwrap();
    let provider_id = ProviderId::parse("builtin.vector.paged").unwrap();
    let provider = PagedVectorIndexProvider::new(provider_id.clone(), resources);
    let config = PagedVectorConfig {
        dimension: 256,
        metric: VectorMetric::L2,
        curvature: 1.0,
        normalization: cognivium_index_api::VectorNormalization::None,
        data_page_bytes: 64 * 1024,
        directory_leaf_bytes: 64 * 1024,
        compression: PagedVectorCompression::AdaptiveLz4Fast,
        max_page_expansion_ratio: 512,
        max_documents: 10_000,
        max_tenants: 100,
        max_pages: 10_000,
        max_overlay_documents: 100,
        max_query_k: 100,
        max_rerank_candidates: 1_000,
        candidate_quantization: Some(PagedVectorCandidateQuantization {
            build_seed: 0x1020_3040_5060_7080,
            rerank_factor: 4,
            exact_scan_threshold: 1,
            maximum_model_file_bytes: 8 * 1024 * 1024,
            maximum_model_resident_bytes: 8 * 1024 * 1024,
            ..PagedVectorCandidateQuantization::default()
        }),
        partitioning: Some(PagedVectorPartitioning {
            build_seed: 0x0102_0304_0506_0708,
            partition_count: 8,
            max_training_vectors: 32,
            training_iterations: 4,
            nprobe: 8,
            max_partitions_per_tenant: 8,
            maximum_model_file_bytes: 8 * 1024 * 1024,
            maximum_model_resident_bytes: 8 * 1024 * 1024,
            ..PagedVectorPartitioning::default()
        }),
    };
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    let config_digest = provider.validate(&normalized).unwrap();
    let format = FormatVersion { major: 1, minor: 3 };
    let descriptor = IndexDescriptor {
        id: IndexId::parse("partition-generation-pipeline").unwrap(),
        provider: provider_id,
        domain: Domain::Claim,
        capabilities: provider.capabilities_for_format(format).unwrap(),
        format,
        generation: Generation(21),
        config_digest: config_digest.clone(),
    };
    assert_eq!(
        descriptor.capabilities.queries,
        BTreeSet::from([QueryCapability::VectorKnn, QueryCapability::VectorRerank])
    );
    let manifest_seed = ArtifactManifestSeed {
        format,
        key: cognivium_index_api::ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        },
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(&descriptor).unwrap(),
        config_digest,
        watermark: IndexWatermark {
            base_seq: CommitSeq(10),
            delta_seq: CommitSeq(10),
            schema_generation: Generation(1),
            policy_generation: Generation(1),
        },
    };
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(manifest_seed.clone(), Box::new(producer))
        .unwrap();
    let snapshot = store
        .open_range(&manifest_seed.key, &published.manifest.manifest_digest)
        .unwrap();
    let mut damaged = snapshot.clone();
    let mut damaged_model = read_snapshot_file(&damaged, PARTITION_QUANTIZATION_MODEL_FILE_NAME);
    let damaged_offset = damaged_model.len() / 2;
    damaged_model[damaged_offset] ^= 0x80;
    damaged
        .files
        .get_mut(PARTITION_QUANTIZATION_MODEL_FILE_NAME)
        .unwrap()
        .source = Arc::new(TestBytesSource(damaged_model));
    let runtime = IndexMemoryRuntime::isolated(64 * 1024 * 1024);
    assert!(
        provider
            .open_range_memory(&descriptor, &normalized, &damaged)
            .unwrap()
            .peak_bytes
            > 0
    );
    let damaged_error =
        match runtime.open_range(&provider, descriptor.clone(), &normalized, damaged) {
            Ok(_) => panic!("damaged partition artifact must not publish an index"),
            Err(error) => error,
        };
    assert_eq!(damaged_error.code, "ARTIFACT_SCRUB_CORRUPT");
    let index = runtime
        .open_range(&provider, descriptor, &normalized, snapshot)
        .unwrap();
    assert_eq!(index.statistics().unwrap().entries, 96);

    let tenant = TenantId::parse("tenant-0").unwrap();
    let query = test_vector(100, 256);
    let mut query_budget =
        ResourceBudget::new(1_000_000, 1 << 30, Deadline::after(Duration::from_secs(30)));
    let knn = index
        .search(
            &IndexQuery::VectorKnn {
                tenant: tenant.clone(),
                vector: query.clone(),
                limit: 10,
                snapshot: CommitSeq(10),
            },
            &mut query_budget,
        )
        .unwrap();
    assert_eq!(knn.ids.len(), 10);

    let mut rerank_budget =
        ResourceBudget::new(1_000_000, 1 << 30, Deadline::after(Duration::from_secs(30)));
    let reranked = index
        .search(
            &IndexQuery::VectorRerank {
                tenant: tenant.clone(),
                vector: query.clone(),
                candidates: knn.scores.iter().map(|value| value.id.clone()).collect(),
                limit: 5,
                snapshot: CommitSeq(10),
            },
            &mut rerank_budget,
        )
        .unwrap();
    assert_eq!(reranked.scores, knn.scores[..5]);

    let overlay_id = ResourceId::parse("resource-overlay").unwrap();
    index
        .apply(&[IndexDelta {
            commit_seq: CommitSeq(11),
            tenant: tenant.clone(),
            resource_id: overlay_id.clone(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: None,
            vector: Some(query.clone()),
            prior_vector_presence: Some(false),
            links: Vec::new(),
            graph: None,
        }])
        .unwrap();
    let mut overlay_budget =
        ResourceBudget::new(1_000_000, 1 << 30, Deadline::after(Duration::from_secs(30)));
    let overlaid = index
        .search(
            &IndexQuery::VectorKnn {
                tenant,
                vector: query,
                limit: 10,
                snapshot: CommitSeq(11),
            },
            &mut overlay_budget,
        )
        .unwrap();
    assert!(overlaid.ids.contains(&overlay_id));

    let mut scrub_budget =
        ResourceBudget::new(1_000_000, 1 << 30, Deadline::after(Duration::from_secs(30)));
    let scrub = index.scrub(&mut scrub_budget).unwrap();
    assert_eq!(
        scrub.depth,
        cognivium_index_api::IndexIntegrityDepth::FullArtifact
    );
    assert_eq!(scrub.checked_files, 6);
    assert_eq!(scrub.checked_entries, 96);
}

fn partition_query_fixture() -> (
    tempfile::TempDir,
    PartitionBaseQueryKernel,
    Vec<PartitionDataRecord>,
    PartitionDataPageIdentity,
) {
    let model = TestModel::new();
    let (fp32, quantized) = assigned_records(&model);
    let oracle_records = fp32.clone();
    let producer = GenerationProducer::with_model(model, fp32, quantized);
    let generation = producer.plan.clone();
    let manifest_seed = seed(13);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(manifest_seed.clone(), Box::new(producer))
        .unwrap();
    let snapshot = store
        .open_range(&manifest_seed.key, &published.manifest.manifest_digest)
        .unwrap();
    let runtime = PageCodecRuntime::isolated_with_builtins();

    let partition_model_bytes = read_snapshot_file(&snapshot, PARTITION_MODEL_FILE_NAME);
    let partition_view =
        crate::partition_model::inspect_partition_model_file(&partition_model_bytes).unwrap();
    let partition_model = PortableCentroidPartitioner::new()
        .open_model(&partition_view.spec, partition_view.artifact)
        .unwrap();
    let quantization_model_bytes =
        read_snapshot_file(&snapshot, PARTITION_QUANTIZATION_MODEL_FILE_NAME);
    let quantization_model = SegmentedRaBitQ4::new()
        .open_model(
            generation.quantization_model.spec,
            &quantization_model_bytes,
        )
        .unwrap();
    let directory_file = snapshot.files.get(PARTITION_DIRECTORY_FILE_NAME).unwrap();
    let directory = PartitionDirectoryIndex::open_self_describing(
        directory_file.source.clone(),
        PartitionDirectoryMetrics::default(),
    )
    .unwrap();
    let quantized_file = snapshot
        .files
        .get(PARTITION_QUANTIZED_DATA_FILE_NAME)
        .unwrap();
    let quantized_reader = PartitionDataExtentReader::open_self_describing(
        quantized_file.source.clone(),
        runtime.clone(),
    )
    .unwrap();
    let route_file = snapshot.files.get(PARTITION_POINT_ROUTE_FILE_NAME).unwrap();
    let point_route = PointRouteIndex::open_self_describing(
        route_file.source.clone(),
        PointRouteMetrics::default(),
    )
    .unwrap();
    let fp32_file = snapshot.files.get(PARTITION_FP32_DATA_FILE_NAME).unwrap();
    let fp32_page = generation.fp32_route.composite.fp32.config.page;
    let kernel = PartitionBaseQueryKernel::open_self_describing(
        partition_model,
        partition_view.summary.file_digest,
        quantization_model,
        directory,
        quantized_reader,
        point_route,
        fp32_file.source.clone(),
        runtime,
        VectorMetricSpec::canonical(VectorMetric::L2),
    )
    .unwrap();
    (root, kernel, oracle_records, fp32_page)
}

#[test]
fn owned_rerank_retains_original_ids_and_matches_six_file_scores_and_io_plan() {
    let (_root, kernel, oracle, _) = partition_query_fixture();
    let tenant = TenantId::parse("tenant-0").unwrap();
    let query = test_vector(100, 256);
    let ids = oracle
        .iter()
        .rev()
        .filter(|r| r.key.tenant == tenant)
        .map(|r| r.key.resource_id.clone())
        .collect::<Vec<_>>();
    assert_eq!(ids.len(), 32);
    let addresses = ids
        .iter()
        .map(|id| (id.as_str().to_owned(), id.as_str().as_ptr()))
        .collect::<std::collections::BTreeMap<_, _>>();
    let retry = ids.clone();
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut budget = ResourceBudget::new(1_000_000, 1 << 30, deadline);
    let direct = kernel
        .rerank_candidates(&tenant, &query, ids, 32, &mut budget)
        .unwrap();
    let charged = (1_u64 << 30) - budget.remaining_io_bytes();
    assert_eq!(direct.values.len(), 32);
    assert_eq!(direct.approximate_candidates, 32);
    assert!(charged >= direct.fp32_page_bytes && direct.fp32_page_reads > 0);
    let mut budget = ResourceBudget::new(1_000_000, 1 << 30, deadline);
    let scanned = kernel
        .search(&tenant, &query, 8, 32, 32, &mut budget)
        .unwrap();
    assert_eq!(direct.fp32_page_reads, scanned.fp32_page_reads);
    assert_eq!(direct.fp32_page_bytes, scanned.fp32_page_bytes);
    assert_eq!(direct.values.len(), scanned.values.len());
    for (actual, expected) in direct.values.iter().zip(&scanned.values) {
        assert_eq!(actual.id, expected.id);
        assert_eq!(actual.id.as_str().as_ptr(), addresses[actual.id.as_str()]);
        assert_eq!(actual.score.to_bits(), expected.score.to_bits());
    }
    eprintln!(
        "retained_ids=32 route_and_page_bytes={charged} fp32_bytes={} fp32_pages={}",
        direct.fp32_page_bytes, direct.fp32_page_reads
    );
    let mut short = ResourceBudget::new(1_000_000, charged - 1, deadline);
    assert_eq!(
        kernel
            .rerank_candidates(&tenant, &query, retry.clone(), 32, &mut short)
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(short.remaining_io_bytes(), direct.fp32_page_bytes - 1);
    let foreign = oracle.iter().find(|r| r.key.tenant != tenant).unwrap();
    for bad in [
        vec![retry[0].clone(), retry[0].clone()],
        vec![foreign.key.resource_id.clone()],
        vec![ResourceId::parse("resource-missing").unwrap()],
    ] {
        let mut budget = ResourceBudget::new(1_000_000, 1 << 30, deadline);
        assert_eq!(
            kernel
                .rerank_candidates(&tenant, &query, bad, 1, &mut budget)
                .unwrap_err()
                .code,
            "PAGED_VECTOR_PARTITION_QUERY_CORRUPT"
        );
    }
}

#[test]
fn six_file_partition_query_matches_exact_fp32_oracle_and_is_tenant_isolated() {
    let (_root, kernel, oracle_records, fp32_page) = partition_query_fixture();
    assert!(kernel.memory(8, 32).unwrap().peak_bytes > 0);

    let tenant = TenantId::parse("tenant-0").unwrap();
    let query = test_vector(100, 256);
    let deadline = Deadline::after(Duration::from_secs(30));
    let mut budget = ResourceBudget::new(1_000_000, 1 << 30, deadline);
    let actual = kernel
        .search(&tenant, &query, 8, 32, 10, &mut budget)
        .unwrap();
    assert_eq!(actual.probed_partitions, 8);
    assert_eq!(actual.scanned_quantized_records, 32);
    assert_eq!(actual.approximate_candidates, 32);
    assert!(actual.located_partitions > 0);
    assert!(actual.fp32_page_reads > 0);

    let mut expected = oracle_records
        .iter()
        .filter(|record| record.key.tenant == tenant)
        .map(|record| {
            (
                record.key.resource_id.clone(),
                crate::distance::score_bytes(
                    VectorMetricSpec::canonical(VectorMetric::L2),
                    &query,
                    &record.representation,
                )
                .unwrap(),
            )
        })
        .collect::<Vec<_>>();
    expected.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    expected.truncate(10);
    assert_eq!(actual.values.len(), expected.len());
    for (actual, (expected_id, expected_score)) in actual.values.iter().zip(expected) {
        assert_eq!(actual.id, expected_id);
        assert_eq!(actual.score.to_bits(), expected_score.to_bits());
    }

    let deleted_id = actual.values[0].id.clone();
    let updated_id = actual.values[9].id.clone();
    let inserted_id = ResourceId::parse("resource-overlay-insert").unwrap();
    let updated_vector = query.clone();
    let inserted_vector = query
        .iter()
        .enumerate()
        .map(|(index, value)| value + index as f32 * 0.000_001)
        .collect::<Vec<_>>();
    let changes = [
        PartitionOverlayChange::delete(&deleted_id),
        PartitionOverlayChange::upsert(&updated_id, &updated_vector),
        PartitionOverlayChange::upsert(&inserted_id, &inserted_vector),
    ];
    assert!(
        kernel
            .memory_with_overlay(8, 32, changes.len(), 10)
            .unwrap()
            .peak_bytes
            > kernel.memory(8, 32).unwrap().peak_bytes
    );
    assert_eq!(
        kernel
            .memory_with_overlay(8, 12, changes.len(), 10)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_QUERY_LIMIT"
    );
    let mut insufficient_overlay_budget = ResourceBudget::new(2, 1 << 30, deadline);
    assert_eq!(
        kernel
            .search_with_overlay(
                &tenant,
                &query,
                8,
                32,
                10,
                &changes,
                &mut insufficient_overlay_budget,
            )
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    let mut budget = ResourceBudget::new(1_000_000, 1 << 30, deadline);
    let merged = kernel
        .search_with_overlay(&tenant, &query, 8, 32, 10, &changes, &mut budget)
        .unwrap();
    let mut overlay_oracle = oracle_records
        .iter()
        .filter(|record| record.key.tenant == tenant)
        .map(|record| {
            (
                record.key.resource_id.clone(),
                record.fp32_vector(fp32_page).unwrap(),
            )
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    overlay_oracle.remove(&deleted_id);
    overlay_oracle.insert(updated_id, updated_vector);
    overlay_oracle.insert(inserted_id, inserted_vector);
    let mut overlay_expected = overlay_oracle
        .into_iter()
        .map(|(id, vector)| {
            (
                id,
                cognivium_index_api::vector_score_with_spec(
                    VectorMetricSpec::canonical(VectorMetric::L2),
                    &query,
                    &vector,
                )
                .unwrap(),
            )
        })
        .collect::<Vec<_>>();
    overlay_expected.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    overlay_expected.truncate(10);
    assert_eq!(merged.values.len(), overlay_expected.len());
    for (actual, (expected_id, expected_score)) in merged.values.iter().zip(overlay_expected) {
        assert_eq!(actual.id, expected_id);
        assert_eq!(actual.score.to_bits(), expected_score.to_bits());
    }

    let mut budget = ResourceBudget::new(1_000_000, 1 << 30, deadline);
    let missing = kernel
        .search(
            &TenantId::parse("tenant-missing").unwrap(),
            &query,
            8,
            32,
            10,
            &mut budget,
        )
        .unwrap();
    assert!(missing.values.is_empty());
    assert_eq!(missing.located_partitions, 0);
    assert_eq!(missing.scanned_quantized_records, 0);
}

#[test]
fn empty_published_snapshot_is_a_complete_full_artifact() {
    let producer = GenerationProducer::new(Vec::new(), Vec::new());
    let generation = producer.plan.clone();
    let manifest_seed = seed(12);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(manifest_seed.clone(), Box::new(producer))
        .unwrap();
    let snapshot = store
        .open_range(&manifest_seed.key, &published.manifest.manifest_digest)
        .unwrap();
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan = PartitionedFullScrubPlan::new(
        generation,
        manifest_seed,
        64 * 1024,
        1,
        16 * 1024 * 1024,
        &runtime,
    )
    .unwrap();
    let report = full_scrub(&snapshot, &plan, &runtime);
    assert!(report.full_artifact);
    assert_eq!(report.checked_assignments, 0);
    assert_eq!(report.route_data, PointRouteDataScrubReport::default());
    assert_eq!(report.data.record_count, 0);
    assert_eq!(report.directory.entry_count, 0);
    assert_eq!(report.point_route.entry_count, 0);
}

#[test]
fn empty_generation_has_six_canonical_files_and_no_range_entries() {
    let producer = GenerationProducer::new(Vec::new(), Vec::new());
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(seed(2), Box::new(producer))
        .unwrap();
    let receipt = published
        .output
        .into_receipt::<PartitionedGenerationReceipt>()
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 6);
    assert_eq!(receipt.range_verification.record_count, 0);
    assert_eq!(receipt.range_verification.partition_count, 0);
    assert_eq!(receipt.directory_summary.entry_count, 0);
    assert_eq!(receipt.directory_final_scrub.entry_count, 0);
}

#[test]
fn planner_rejects_any_locality_stream_mismatch_before_workspace_io() {
    let (fp32, mut quantized) = records();
    quantized[17].source_commit = CommitSeq(999_999);
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let model = TestModel::new();
    let model_plan = model.plan();
    let quantization_model = TestQuantizationModel::new();
    let quantization_model_plan = quantization_model.plan();
    let partition_model_digest = model_plan.summary.file_digest;
    let fp32_factory = TestFactory::new(fp32.clone());
    let quantized_factory = TestFactory::new(quantized);
    let fp32_plan = plan_partition_data_build(
        &fp32_factory,
        config(
            PartitionDataRepresentation::Fp32Authority,
            PageCodecKey::raw(),
            partition_model_digest,
            [0; 32],
        ),
        &runtime,
    )
    .unwrap();
    let quantized_plan = plan_partition_data_build(
        &quantized_factory,
        config(
            PartitionDataRepresentation::QuantizedCandidate,
            PageCodecKey::raw(),
            partition_model_digest,
            digest_bytes(&quantization_model_plan.file.digest),
        ),
        &runtime,
    )
    .unwrap();
    let mut route_shape = PointRoutePipelineShape::default();
    for record in &fp32 {
        route_shape
            .observe_key(&PointRouteKey::new(
                record.key.tenant.clone(),
                record.key.resource_id.clone(),
            ))
            .unwrap();
    }
    let identity = PointRouteFileIdentity {
        fp32_data_file_bytes: fp32_plan.final_bytes,
        partition_model_digest: fp32_plan.config.partition_model_digest,
        locality_layout_digest: fp32_plan.identity.locality_layout_digest,
    };
    let composite = plan_fp32_route_composite(fp32_plan, route_shape, identity).unwrap();
    let point_route = plan_point_route_pipeline(
        route_shape,
        SortPolicy {
            duplicate_policy: DuplicatePolicy::Reject,
            ..SortPolicy::default()
        },
        16 * 1024,
    )
    .unwrap();
    let fp32_route = plan_fp32_route_pipeline(composite, point_route).unwrap();
    assert_eq!(
        plan_partitioned_generation(
            model_plan,
            quantization_model_plan,
            fp32_route,
            quantized_plan,
            16 * 1024,
            &runtime,
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_PARTITION_GENERATION_CONTRACT"
    );
}

#[test]
fn locality_digest_includes_source_commit_drift() {
    let (fp32, quantized) = records();
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan = generation_plan(
        TestModel::new().plan(),
        TestQuantizationModel::new().plan(),
        &fp32,
        &quantized,
        &runtime,
    );
    let mut changed = quantized;
    changed[64].source_commit = CommitSeq(777_777);
    let changed_factory = TestFactory::new(changed);
    let changed_plan =
        plan_partition_data_build(&changed_factory, plan.quantized.config, &runtime).unwrap();
    assert_ne!(
        changed_plan.identity.locality_layout_digest,
        plan.quantized.identity.locality_layout_digest
    );
}

#[test]
fn planner_rejects_a_different_canonical_model_file() {
    let (fp32, quantized) = records();
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let valid = generation_plan(
        TestModel::new().plan(),
        TestQuantizationModel::new().plan(),
        &fp32,
        &quantized,
        &runtime,
    );
    let mut different_model = TestModel::new();
    Arc::make_mut(&mut different_model.artifact)[0] ^= 0x80;
    different_model.shape.model_digest = Digest::blake3(different_model.artifact.as_slice());

    assert_eq!(
        plan_partitioned_generation(
            different_model.plan(),
            valid.quantization_model,
            valid.fp32_route,
            valid.quantized,
            valid.directory.maximum_node_bytes as usize,
            &runtime,
        )
        .unwrap_err()
        .code,
        "PAGED_VECTOR_PARTITION_GENERATION_CONTRACT"
    );
}

#[derive(Debug, Clone, Copy)]
enum GenerationFaultAction {
    Error,
    Panic,
    Exit,
}

struct GenerationFaultWorkspace<'a> {
    inner: &'a mut dyn ArtifactBuildWorkspace,
    calls: std::cell::Cell<u64>,
    fail_at: u64,
    action: GenerationFaultAction,
}

impl GenerationFaultWorkspace<'_> {
    fn trip(&self) -> Result<()> {
        let call = self
            .calls
            .get()
            .checked_add(1)
            .ok_or_else(|| super::limit("generation fault call count overflows"))?;
        self.calls.set(call);
        if call != self.fail_at {
            return Ok(());
        }
        match self.action {
            GenerationFaultAction::Error => Err(cognivium_common::StableError::new(
                "TEST_PARTITION_GENERATION_FAULT",
                "injected partition generation workspace failure",
            )),
            GenerationFaultAction::Panic => {
                panic!("injected partition generation workspace panic")
            }
            GenerationFaultAction::Exit => std::process::exit(87),
        }
    }
}

impl ArtifactBuildWorkspace for GenerationFaultWorkspace<'_> {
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
struct GenerationFaultProducer {
    inner: GenerationProducer,
    fail_at: u64,
    action: GenerationFaultAction,
}

#[derive(Debug)]
struct GenerationFaultReceipt {
    pipeline: PartitionedGenerationReceipt,
    workspace_calls: u64,
}

impl GenerationFaultProducer {
    fn new(fail_at: u64, action: GenerationFaultAction) -> Self {
        let (fp32, quantized) = records();
        Self {
            inner: GenerationProducer::new(fp32, quantized),
            fail_at,
            action,
        }
    }
}

impl ArtifactWorkspaceProducer for GenerationFaultProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        self.inner.plan.workspace
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let mut faulting = GenerationFaultWorkspace {
            inner: workspace,
            calls: std::cell::Cell::new(0),
            fail_at: self.fail_at,
            action: self.action,
        };
        let output = self.inner.produce_in(&mut faulting)?;
        let verification = output.verification.clone();
        let pipeline = output.into_receipt::<PartitionedGenerationReceipt>()?;
        Ok(ArtifactWorkspaceBuildOutput::new(
            verification,
            GenerationFaultReceipt {
                pipeline,
                workspace_calls: faulting.calls.get(),
            },
        ))
    }
}

fn generation_workspace_call_count() -> u64 {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(
            seed(800),
            Box::new(GenerationFaultProducer::new(
                u64::MAX,
                GenerationFaultAction::Error,
            )),
        )
        .unwrap();
    let receipt = published
        .output
        .into_receipt::<GenerationFaultReceipt>()
        .unwrap();
    assert_eq!(
        receipt.pipeline.range_verification.record_count,
        receipt.pipeline.directory_final_scrub.total_record_count
    );
    receipt.workspace_calls
}

fn retry_generation(root: &std::path::Path, generation: u64) {
    let store = LocalArtifactStore::open(root).unwrap();
    let seed = seed(generation);
    assert!(!store.contains(&seed.key).unwrap());
    let (fp32, quantized) = records();
    store
        .publish_workspace(seed, Box::new(GenerationProducer::new(fp32, quantized)))
        .unwrap();
}

#[test]
fn every_generation_workspace_call_error_is_invisible_and_retryable() {
    let calls = generation_workspace_call_count();
    assert!(calls > 20);
    for fail_at in 1..=calls {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let generation = 900 + fail_at;
        let seed = seed(generation);
        let error = store
            .publish_workspace(
                seed.clone(),
                Box::new(GenerationFaultProducer::new(
                    fail_at,
                    GenerationFaultAction::Error,
                )),
            )
            .unwrap_err();
        assert_eq!(error.code, "TEST_PARTITION_GENERATION_FAULT");
        assert!(!store.contains(&seed.key).unwrap(), "call {fail_at}");
        drop(store);
        retry_generation(root.path(), generation);
    }
}

#[test]
fn every_generation_workspace_call_panic_is_invisible_and_retryable() {
    let calls = generation_workspace_call_count();
    for fail_at in 1..=calls {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let generation = 1_000 + fail_at;
        let seed = seed(generation);
        let unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = store.publish_workspace(
                seed.clone(),
                Box::new(GenerationFaultProducer::new(
                    fail_at,
                    GenerationFaultAction::Panic,
                )),
            );
        }));
        assert!(unwind.is_err(), "call {fail_at}");
        assert!(!store.contains(&seed.key).unwrap(), "call {fail_at}");
        drop(store);
        retry_generation(root.path(), generation);
    }
}

#[test]
fn every_generation_workspace_call_process_exit_recovers_and_retries() {
    let calls = generation_workspace_call_count();
    for fail_at in 1..=calls {
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let generation = 1_100 + fail_at;
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("partition_generation::tests::partitioned_generation_process_exit_probe")
            .arg("--nocapture")
            .env("COGNIVIUM_PARTITION_GENERATION_EXIT_ROOT", root.path())
            .env(
                "COGNIVIUM_PARTITION_GENERATION_EXIT_CALL",
                fail_at.to_string(),
            )
            .env(
                "COGNIVIUM_PARTITION_GENERATION_EXIT_ID",
                generation.to_string(),
            )
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(87), "call {fail_at}");
        retry_generation(root.path(), generation);
    }
}

#[test]
fn partitioned_generation_process_exit_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_PARTITION_GENERATION_EXIT_ROOT") else {
        return;
    };
    let fail_at = std::env::var("COGNIVIUM_PARTITION_GENERATION_EXIT_CALL")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let generation = std::env::var("COGNIVIUM_PARTITION_GENERATION_EXIT_ID")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let store = LocalArtifactStore::open(root).unwrap();
    let _ = store.publish_workspace(
        seed(generation),
        Box::new(GenerationFaultProducer::new(
            fail_at,
            GenerationFaultAction::Exit,
        )),
    );
    panic!("partitioned generation process-exit call {fail_at} was not reached");
}
