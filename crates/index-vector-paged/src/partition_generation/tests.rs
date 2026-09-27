use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result};
use cognivium_external_sort::{DuplicatePolicy, SortPolicy};
use cognivium_index_api::partitioning::LocalityKey;
use cognivium_index_api::partitioning::{
    VectorPartitionModelShape, VectorPartitionerIdentity, VectorPartitioningSpec,
};
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFile, ArtifactFileEmitter, ArtifactManifestSeed,
    ArtifactRangeFile, ArtifactSeekableFileEmitter, ArtifactStore, ArtifactWorkspaceBuildOutput,
    ArtifactWorkspacePlan, ArtifactWorkspaceProducer, ArtifactWorkspaceVerification, FormatVersion,
    IndexWatermark, ScratchArtifact, ScratchId, VectorMetric,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId, ResourceId, TenantId};

use crate::partition_data::{
    PARTITION_FP32_DATA_FILE_NAME, PARTITION_POINT_ROUTE_FILE_NAME,
    PARTITION_QUANTIZED_DATA_FILE_NAME, PartitionDataBuildConfig, PartitionDataPageIdentity,
    PartitionDataRecord, PartitionDataRecordFactory, PartitionDataRecordSource,
    PartitionDataRepresentation, plan_fp32_route_composite, plan_fp32_route_pipeline,
    plan_partition_data_build,
};
use crate::partition_model::{
    PARTITION_MODEL_FILE_NAME, PartitionModelFileEmitter, PartitionModelFilePlan,
};
use crate::point_route::{
    PointRouteFileIdentity, PointRouteKey, PointRoutePipelineShape, plan_point_route_pipeline,
};

use super::*;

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
            PartitionDataRepresentation::QuantizedCandidate => 32,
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
) -> PartitionDataBuildConfig {
    PartitionDataBuildConfig {
        page: page_identity(representation),
        target_decoded_payload_bytes: 16 * 1024,
        requested_codec: codec,
        partition_model_digest,
        representation_model_digest: match representation {
            PartitionDataRepresentation::Fp32Authority => [0; 32],
            PartitionDataRepresentation::QuantizedCandidate => [0x72; 32],
        },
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
        let artifact = Arc::new(
            (0..4_096_u32)
                .map(|value| value.wrapping_mul(73).wrapping_add(19) as u8)
                .collect::<Vec<_>>(),
        );
        let spec = VectorPartitioningSpec {
            dimension: 256,
            metric: VectorMetric::L2,
            build_seed: 0x0102_0304_0506_0708,
            partition_count: 8,
            max_training_vectors: 128,
            training_iterations: 4,
        };
        Self {
            identity: VectorPartitionerIdentity {
                provider_id: ProviderId::parse("test.partition.fixture").unwrap(),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: "portable-test-fixture".to_owned(),
            },
            shape: VectorPartitionModelShape {
                training_vector_count: 128,
                sampled_vector_count: 128,
                dimension: 256,
                partition_count: 8,
                locality_key_bytes: LocalityKey::BYTES as u8,
                artifact_bytes: artifact.len() as u64,
                model_digest: Digest::blake3(artifact.as_slice()),
            },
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
                representation: vec![(ordinal as u8) ^ (partition as u8); 32],
            });
        }
    }
    (fp32, quantized)
}

fn generation_plan(
    model: PartitionModelFilePlan,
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
    plan_partitioned_generation(model, fp32_route, quantized, 16 * 1024, runtime).unwrap()
}

#[derive(Debug)]
struct GenerationProducer {
    model: TestModel,
    fp32: Vec<PartitionDataRecord>,
    quantized: Vec<PartitionDataRecord>,
    plan: PartitionedGenerationPlan,
    runtime: PageCodecRuntime,
}

impl GenerationProducer {
    fn new(fp32: Vec<PartitionDataRecord>, quantized: Vec<PartitionDataRecord>) -> Self {
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let model = TestModel::new();
        let plan = generation_plan(model.plan(), &fp32, &quantized, &runtime);
        Self {
            model,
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
        let deadline = Deadline::after(Duration::from_secs(30));
        let mut point_scratch = ResourceBudget::new(10_000_000, 1 << 30, deadline);
        let mut point_final = ResourceBudget::new(10_000_000, 1 << 30, deadline);
        let mut directory_scratch = ResourceBudget::new(10_000_000, 1 << 30, deadline);
        let mut directory_final = ResourceBudget::new(10_000_000, 1 << 30, deadline);
        let receipt = build_partitioned_generation_finals(
            PartitionedGenerationInputs {
                model: &mut model_emitter,
                fp32: &fp32,
                quantized: &quantized,
            },
            workspace,
            self.plan,
            self.runtime,
            PartitionedGenerationFinalNames {
                model: PARTITION_MODEL_FILE_NAME,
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
                checked_files: 5,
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

#[test]
fn persistent_generation_publishes_five_verified_finals_and_cleans_scratch() {
    let (fp32, quantized) = records();
    let producer = GenerationProducer::new(fp32, quantized);
    let plan = producer.plan.clone();
    assert_eq!(plan.workspace.final_file_count, 5);
    assert_ne!(
        plan.fp32_route.composite.fp32.shape.page_count,
        plan.quantized.shape.page_count
    );
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = store
        .publish_workspace(seed(1), Box::new(producer))
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 5);
    assert_eq!(published.workspace.final_write_calls, 5);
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
        &receipt.fp32_route.fp32_file.digest,
        &receipt.quantized.file.digest,
        &receipt.fp32_route.point_route_file.digest,
        &receipt.directory_file.digest,
    ] {
        golden.update(digest.value.as_bytes());
    }
    assert_eq!(
        golden.finalize().to_hex().as_str(),
        "0abe3a807b97d26d757353efcd5912876476abfb77cd3fb05212927af9b1725d"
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
fn empty_generation_has_five_canonical_files_and_no_range_entries() {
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
    assert_eq!(published.manifest.body.files.len(), 5);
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
    let partition_model_digest = model_plan.summary.file_digest;
    let fp32_factory = TestFactory::new(fp32.clone());
    let quantized_factory = TestFactory::new(quantized);
    let fp32_plan = plan_partition_data_build(
        &fp32_factory,
        config(
            PartitionDataRepresentation::Fp32Authority,
            PageCodecKey::raw(),
            partition_model_digest,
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
        plan_partitioned_generation(model_plan, fp32_route, quantized_plan, 16 * 1024, &runtime,)
            .unwrap_err()
            .code,
        "PAGED_VECTOR_PARTITION_GENERATION_CONTRACT"
    );
}

#[test]
fn locality_digest_includes_source_commit_drift() {
    let (fp32, quantized) = records();
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan = generation_plan(TestModel::new().plan(), &fp32, &quantized, &runtime);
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
    let valid = generation_plan(TestModel::new().plan(), &fp32, &quantized, &runtime);
    let mut different_model = TestModel::new();
    Arc::make_mut(&mut different_model.artifact)[0] ^= 0x80;
    different_model.shape.model_digest = Digest::blake3(different_model.artifact.as_slice());

    assert_eq!(
        plan_partitioned_generation(
            different_model.plan(),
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
