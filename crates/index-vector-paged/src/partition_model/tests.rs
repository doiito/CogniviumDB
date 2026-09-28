use std::sync::Arc;

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_index_api::partitioning::{VectorPartitioner, VectorPartitioningSpec};
use cognivium_index_api::quantization::VectorQuantizationInput;
use cognivium_index_api::segmented_quantization::ReplayableVectorSource;
use cognivium_index_api::{
    ArtifactBuildWorkspace, ArtifactFileEmitter, ArtifactManifestSeed, ArtifactStore,
    ArtifactWorkspaceBuildOutput, ArtifactWorkspacePlan, ArtifactWorkspaceProducer,
    ArtifactWorkspaceVerification, IndexWatermark,
};
use cognivium_index_api::{FormatVersion, VectorMetric};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_types::{CommitSeq, Generation, IndexId, ProviderId};
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;

use super::*;

#[derive(Debug)]
struct Vectors(Vec<Vec<f32>>);

impl ReplayableVectorSource for Vectors {
    fn shape(&self) -> VectorQuantizationInput {
        VectorQuantizationInput {
            vector_count: self.0.len() as u64,
            vector_elements: (self.0.len() * 4) as u64,
        }
    }

    fn visit(&mut self, visitor: &mut dyn FnMut(u64, &[f32]) -> Result<()>) -> Result<()> {
        for (ordinal, vector) in self.0.iter().enumerate() {
            visitor(ordinal as u64, vector)?;
        }
        Ok(())
    }
}

fn spec(metric: VectorMetric) -> VectorPartitioningSpec {
    VectorPartitioningSpec {
        dimension: 4,
        metric,
        curvature_bits: 1.0_f64.to_bits(),
        build_seed: 0x0102_0304_0506_0708,
        partition_count: 2,
        max_training_vectors: 3,
        training_iterations: 3,
    }
}

fn fixture(
    metric: VectorMetric,
) -> (
    PortableCentroidPartitioner,
    VectorPartitioningSpec,
    VectorPartitionModelShape,
    Arc<Vec<u8>>,
) {
    let partitioner = PortableCentroidPartitioner::new();
    let spec = spec(metric);
    let mut vectors = Vectors(vec![
        vec![1.0, 0.0, 0.0, 0.0],
        vec![0.0, 1.0, 0.0, 0.0],
        vec![0.0, 0.0, 1.0, 0.0],
    ]);
    let artifact = Arc::new(partitioner.train_model(&spec, &mut vectors).unwrap());
    let shape = partitioner
        .inspect_model(&spec, artifact.as_slice())
        .unwrap();
    (partitioner, spec, shape, artifact)
}

fn encode(metric: VectorMetric) -> Vec<u8> {
    let (partitioner, spec, shape, artifact) = fixture(metric);
    let mut emitter =
        PartitionModelFileEmitter::new(partitioner.identity().clone(), spec, shape, artifact)
            .unwrap();
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    assert_eq!(bytes.len() as u64, emitter.summary().file_bytes);
    assert_eq!(
        *blake3::hash(&bytes).as_bytes(),
        emitter.summary().file_digest
    );
    assert_eq!(
        emitter.emit(&mut Vec::new()).unwrap_err().code,
        "PAGED_VECTOR_PARTITION_MODEL_CONTRACT"
    );
    bytes
}

#[test]
fn real_provider_model_round_trips_and_opens_without_payload_copy() {
    let bytes = encode(VectorMetric::L2);
    let view = inspect_partition_model_file(&bytes).unwrap();
    let partitioner = PortableCentroidPartitioner::new();
    assert_eq!(view.identity, *partitioner.identity());
    assert_eq!(view.spec, spec(VectorMetric::L2));
    assert_eq!(
        view.artifact.as_ptr(),
        bytes[view.summary.artifact_offset as usize..].as_ptr()
    );
    let model = partitioner.open_model(&view.spec, view.artifact).unwrap();
    let mut budget = ResourceBudget::new(
        view.spec.partition_count as usize,
        0,
        Deadline::after(std::time::Duration::from_secs(5)),
    );
    let assignment = model.assign(&[1.0, 0.0, 0.0, 0.0], &mut budget).unwrap();
    assert!(assignment.partition_ordinal < view.spec.partition_count);
}

#[test]
fn every_file_byte_is_covered_by_an_integrity_or_canonicality_check() {
    for metric in [VectorMetric::L2, VectorMetric::Cosine] {
        let bytes = encode(metric);
        for offset in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[offset] ^= 1;
            assert!(
                inspect_partition_model_file(&damaged).is_err(),
                "metric {metric:?} byte {offset} was not protected"
            );
        }
    }
}

#[test]
fn mismatched_identity_shape_artifact_and_metric_fail_before_emission() {
    let (partitioner, spec, shape, artifact) = fixture(VectorMetric::L2);
    let mut wrong_identity = partitioner.identity().clone();
    wrong_identity.format = FormatVersion { major: 0, minor: 0 };
    assert!(
        PartitionModelFileEmitter::new(
            wrong_identity,
            spec.clone(),
            shape.clone(),
            artifact.clone(),
        )
        .is_err()
    );
    let mut wrong_shape = shape.clone();
    wrong_shape.artifact_bytes += 1;
    assert!(
        PartitionModelFileEmitter::new(
            partitioner.identity().clone(),
            spec.clone(),
            wrong_shape,
            artifact.clone(),
        )
        .is_err()
    );
    let mut wrong_artifact = artifact.as_ref().clone();
    wrong_artifact[0] ^= 1;
    assert!(
        PartitionModelFileEmitter::new(
            partitioner.identity().clone(),
            spec.clone(),
            shape.clone(),
            Arc::new(wrong_artifact),
        )
        .is_err()
    );
    let mut unsupported = spec;
    unsupported.metric = VectorMetric::InnerProduct;
    unsupported.curvature_bits = 0.5_f64.to_bits();
    assert!(
        PartitionModelFileEmitter::new(
            VectorPartitionerIdentity {
                provider_id: ProviderId::parse("fixture.partition").unwrap(),
                format: FormatVersion { major: 1, minor: 0 },
                implementation: "fixture".into(),
            },
            unsupported,
            shape,
            artifact,
        )
        .is_err()
    );
}

#[test]
fn cross_architecture_file_digest_is_frozen() {
    let bytes = encode(VectorMetric::L2);
    assert_eq!(
        blake3::hash(&bytes).to_hex().as_str(),
        "9e7a3e3cb4bd930238db61440201ede84c6a8b8193887dd7e91d05f1ae1751ec"
    );
}

#[test]
fn file_plan_binds_identity_shape_summary_and_retained_memory() {
    let (partitioner, spec, shape, artifact) = fixture(VectorMetric::L2);
    let emitter = PartitionModelFileEmitter::new(
        partitioner.identity().clone(),
        spec,
        shape,
        artifact.clone(),
    )
    .unwrap();
    let plan = emitter.plan().unwrap();
    plan.validate().unwrap();
    assert_eq!(plan.memory.retained_bytes, artifact.len() as u64);
    assert_eq!(
        plan.memory.peak_bytes,
        artifact.len() as u64 + VERIFY_BUFFER_BYTES as u64
    );
    assert_eq!(plan.summary.file_digest, emitter.summary().file_digest);

    let mut forged = plan;
    forged.memory.peak_bytes -= 1;
    assert_eq!(
        forged.validate().unwrap_err().code,
        "PAGED_VECTOR_PARTITION_MODEL_CONTRACT"
    );
}

#[derive(Debug, Clone)]
struct PublishedModelReceipt {
    final_receipt: PartitionModelFinalReceipt,
}

#[derive(Debug)]
struct ModelProducer {
    identity: VectorPartitionerIdentity,
    spec: VectorPartitioningSpec,
    shape: VectorPartitionModelShape,
    artifact: Arc<Vec<u8>>,
    plan: ArtifactWorkspacePlan,
}

impl ModelProducer {
    fn new() -> Self {
        let (partitioner, spec, shape, artifact) = fixture(VectorMetric::L2);
        let emitter = PartitionModelFileEmitter::new(
            partitioner.identity().clone(),
            spec.clone(),
            shape.clone(),
            artifact.clone(),
        )
        .unwrap();
        Self {
            identity: partitioner.identity().clone(),
            spec,
            shape,
            artifact,
            plan: partition_model_workspace_plan(emitter.summary()).unwrap(),
        }
    }
}

impl ArtifactWorkspaceProducer for ModelProducer {
    fn plan(&self) -> ArtifactWorkspacePlan {
        self.plan
    }

    fn produce(
        self: Box<Self>,
        workspace: &mut dyn ArtifactBuildWorkspace,
    ) -> Result<ArtifactWorkspaceBuildOutput> {
        let mut emitter =
            PartitionModelFileEmitter::new(self.identity, self.spec, self.shape, self.artifact)?;
        let final_receipt =
            write_partition_model_final(workspace, PARTITION_MODEL_FILE_NAME, &mut emitter)?;
        Ok(ArtifactWorkspaceBuildOutput::new(
            ArtifactWorkspaceVerification {
                checked_files: 1,
                checked_entries: 1,
                checked_pages: 0,
                checked_bytes: final_receipt.checked_bytes,
                full_artifact: true,
                verification_digest: final_receipt.file.digest.clone(),
            },
            PublishedModelReceipt { final_receipt },
        ))
    }
}

#[test]
fn persistent_workspace_writes_reopens_verifies_and_atomically_publishes_model() {
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let key = cognivium_index_api::ArtifactKey {
        index_id: IndexId::parse("partition-model-workspace").unwrap(),
        generation: Generation(1),
    };
    let published = store
        .publish_workspace(
            ArtifactManifestSeed {
                format: FormatVersion { major: 1, minor: 3 },
                key: key.clone(),
                provider: ProviderId::parse("builtin.vector.paged").unwrap(),
                descriptor_digest: cognivium_common::Digest::blake3(b"descriptor"),
                config_digest: cognivium_common::Digest::blake3(b"config"),
                watermark: IndexWatermark {
                    base_seq: CommitSeq(3),
                    delta_seq: CommitSeq(3),
                    schema_generation: Generation(1),
                    policy_generation: Generation(1),
                },
            },
            Box::new(ModelProducer::new()),
        )
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 1);
    assert_eq!(published.workspace.final_write_calls, 1);
    assert_eq!(published.workspace.final_open_calls, 1);
    assert!(published.workspace.final_read_calls >= 3);
    let receipt = published
        .output
        .into_receipt::<PublishedModelReceipt>()
        .unwrap();
    assert_eq!(
        receipt.final_receipt.checked_bytes,
        receipt.final_receipt.file.bytes
    );
    assert_eq!(
        receipt.final_receipt.file.digest,
        cognivium_common::Digest::from_blake3_bytes(receipt.final_receipt.summary.file_digest)
    );
    let snapshot = store
        .open_range(&key, &published.manifest.manifest_digest)
        .unwrap();
    let file = snapshot.files.get(PARTITION_MODEL_FILE_NAME).unwrap();
    assert_eq!(file.metadata, receipt.final_receipt.file);
}
