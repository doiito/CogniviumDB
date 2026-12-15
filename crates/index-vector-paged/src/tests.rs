use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifestSeed, ArtifactOpenMode, ArtifactStore, DeltaOperation,
    ExternalBuildProjection, ExternalBuildSourceShape, FormatVersion, IndexBuildMode, IndexDelta,
    IndexDeltaSource, IndexDescriptor, IndexProvider, IndexQuery, QueryCapability, VectorMetric,
    VectorMetricSpec, descriptor_digest, vector_score_with_spec,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;
use cognivium_vector_partition_single::PortableSinglePartitioner;
use cognivium_vector_rabitq::SegmentedRaBitQ4;
use cognivium_vector_segmented_exact::SegmentedExactFp32;

use super::*;

mod route_reuse;

const DIMENSION: usize = 16;

fn provider(query_memory_bytes: usize) -> PagedVectorIndexProvider {
    let resources = PagedVectorResources::isolated(query_memory_bytes);
    resources
        .segmented_quantizers
        .register(Arc::new(SegmentedRaBitQ4::new()))
        .unwrap();
    PagedVectorIndexProvider::new(
        ProviderId::parse("builtin.vector.paged-exact").unwrap(),
        resources,
    )
}

fn config(compression: PagedVectorCompression) -> PagedVectorConfig {
    PagedVectorConfig {
        dimension: DIMENSION as u32,
        metric: VectorMetric::Cosine,
        curvature: 1.0,
        normalization: cognivium_index_api::VectorNormalization::None,
        data_page_bytes: 16 * 1024,
        directory_leaf_bytes: 16 * 1024,
        compression,
        max_page_expansion_ratio: 128,
        max_documents: 10_000,
        max_tenants: 1_000,
        max_pages: 10_000,
        max_overlay_documents: 1_000,
        max_query_k: 100,
        max_rerank_candidates: 10_000,
        candidate_quantization: None,
        partitioning: None,
    }
}

fn normalized(
    provider: &PagedVectorIndexProvider,
    config: &PagedVectorConfig,
) -> (Vec<u8>, Digest) {
    let encoded = serde_json::to_vec(config).unwrap();
    let normalized = provider.normalize_config(&encoded).unwrap();
    let digest = provider.validate(&normalized).unwrap();
    (normalized, digest)
}

fn descriptor_with_minor(
    provider: &PagedVectorIndexProvider,
    config_digest: Digest,
    generation: u64,
    minor: u16,
) -> IndexDescriptor {
    IndexDescriptor {
        id: IndexId::parse("claim-vector-paged").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider
            .capabilities_for_format(FormatVersion { major: 1, minor })
            .unwrap(),
        format: FormatVersion { major: 1, minor },
        generation: Generation(generation),
        config_digest,
    }
}

fn vector(seed: usize) -> Vec<f32> {
    vector_dim(seed, DIMENSION)
}

fn vector_dim(seed: usize, dimension: usize) -> Vec<f32> {
    (0..dimension)
        .map(|column| {
            let value = ((seed.wrapping_mul(17) + column.wrapping_mul(31)) % 97) as f32;
            (value + 1.0) / 97.0
        })
        .collect()
}

fn upsert(sequence: u64, tenant: &str, id: &str, vector: Vec<f32>) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(sequence),
        tenant: TenantId::parse(tenant).unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: None,
        vector: Some(vector),
        prior_vector_presence: Some(false),
        links: Vec::new(),
        graph: None,
    }
}

fn delete(sequence: u64, tenant: &str, id: &str) -> IndexDelta {
    IndexDelta {
        operation: DeltaOperation::Delete,
        vector: None,
        prior_vector_presence: Some(true),
        ..upsert(sequence, tenant, id, vector(0))
    }
}

fn seed(descriptor: &IndexDescriptor, watermark: IndexWatermark) -> ArtifactManifestSeed {
    ArtifactManifestSeed {
        format: descriptor.format,
        key: ArtifactKey {
            index_id: descriptor.id.clone(),
            generation: descriptor.generation,
        },
        provider: descriptor.provider.clone(),
        descriptor_digest: descriptor_digest(descriptor).unwrap(),
        config_digest: descriptor.config_digest.clone(),
        watermark,
    }
}

fn budget() -> ResourceBudget {
    ResourceBudget::new(
        1_000_000,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(10)),
    )
}

fn query(tenant: &str, vector: Vec<f32>, limit: usize, snapshot: CommitSeq) -> IndexQuery {
    IndexQuery::VectorKnn {
        tenant: TenantId::parse(tenant).unwrap(),
        vector,
        limit,
        snapshot,
    }
}

fn rerank_query(
    tenant: &str,
    vector: Vec<f32>,
    candidates: &[&str],
    limit: usize,
    snapshot: CommitSeq,
) -> IndexQuery {
    IndexQuery::VectorRerank {
        tenant: TenantId::parse(tenant).unwrap(),
        vector,
        candidates: candidates
            .iter()
            .map(|value| ResourceId::parse(*value).unwrap())
            .collect(),
        limit,
        snapshot,
    }
}

#[derive(Debug)]
struct ExternalSource {
    shape: ExternalBuildSourceShape,
    projection: Option<ExternalBuildProjection>,
    records: std::vec::IntoIter<IndexDelta>,
}

impl ExternalSource {
    fn new(records: Vec<IndexDelta>, snapshot: CommitSeq) -> Self {
        let maximum_input_bytes = records
            .iter()
            .map(|delta| index_delta_memory_bytes(delta).unwrap())
            .fold(0_u64, |total, bytes| total.checked_add(bytes).unwrap());
        let maximum_record_bytes = records
            .iter()
            .map(|delta| index_delta_memory_bytes(delta).unwrap())
            .max()
            .unwrap_or(0);
        Self {
            shape: ExternalBuildSourceShape {
                snapshot,
                maximum_records: records.len() as u64,
                maximum_input_bytes,
                maximum_record_bytes,
                maximum_text_bytes: 0,
            },
            projection: None,
            records: records.into_iter(),
        }
    }

    fn profiled(
        provider: &PagedVectorIndexProvider,
        descriptor: &IndexDescriptor,
        normalized: &[u8],
        records: Vec<IndexDelta>,
        snapshot: CommitSeq,
    ) -> Self {
        let source = Self::new(records.clone(), snapshot);
        let mut profiler = provider
            .create_external_profiler(descriptor, normalized)
            .unwrap()
            .expect("format 1.3 profiler");
        for delta in &records {
            profiler.observe(delta).unwrap();
        }
        let projection = profiler.finish(source.shape).unwrap();
        Self {
            projection: Some(projection),
            ..Self::new(records, snapshot)
        }
    }
}

impl IndexDeltaSource for ExternalSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.projection.as_ref()
    }

    fn next(&mut self) -> Result<Option<IndexDelta>> {
        Ok(self.records.next())
    }
}

fn observed(result: &cognivium_types::CandidateSet) -> Vec<(String, u32)> {
    result
        .scores
        .iter()
        .map(|score| (score.id.as_str().to_owned(), score.score.to_bits()))
        .collect()
}

#[test]
fn capability_contract_is_single_format_and_range_open_only() {
    let provider = provider(8 * 1024 * 1024);
    assert_eq!(provider.build_mode(), IndexBuildMode::External);
    assert_eq!(
        provider.artifact_open_mode(),
        ArtifactOpenMode::VerifiedRange
    );
    assert_eq!(
        provider.capabilities().queries,
        BTreeSet::from([QueryCapability::VectorKnn])
    );
    assert_eq!(provider.preferred_format(), PAGED_VECTOR_FORMAT);
    assert_eq!(
        provider
            .capabilities_for_format(PAGED_VECTOR_FORMAT)
            .unwrap()
            .queries,
        BTreeSet::from([QueryCapability::VectorKnn, QueryCapability::VectorRerank,])
    );
    for retired in [0, 1, 2, 4] {
        let error = provider
            .capabilities_for_format(FormatVersion {
                major: 1,
                minor: retired,
            })
            .unwrap_err();
        assert_eq!(error.code, "UNSUPPORTED_INDEX_FORMAT");
    }
    assert_eq!(
        provider
            .capabilities_for_format(FormatVersion { major: 2, minor: 0 })
            .unwrap_err()
            .code,
        "UNSUPPORTED_INDEX_FORMAT"
    );
}

fn partitioned_config(compression: PagedVectorCompression) -> PagedVectorConfig {
    let mut value = config(compression);
    value.dimension = 64;
    value.candidate_quantization = Some(PagedVectorCandidateQuantization {
        exact_scan_threshold: 1,
        maximum_model_file_bytes: 1024 * 1024,
        maximum_model_resident_bytes: 4 * 1024 * 1024,
        ..PagedVectorCandidateQuantization::default()
    });
    value.partitioning = Some(PagedVectorPartitioning {
        partition_count: 8,
        max_training_vectors: 1_000,
        training_iterations: 4,
        nprobe: 8,
        max_partitions_per_tenant: 8,
        maximum_model_file_bytes: 1024 * 1024,
        maximum_model_resident_bytes: 4 * 1024 * 1024,
        ..PagedVectorPartitioning::default()
    });
    value
}

#[test]
fn format_1_3_external_build_publishes_six_files_and_reopens_queryable() {
    let provider = provider(32 * 1024 * 1024);
    provider
        .resources
        .partitioners
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    let config = partitioned_config(PagedVectorCompression::AdaptiveLz4Fast);
    let (normalized, digest) = normalized(&provider, &config);
    let descriptor = descriptor_with_minor(&provider, digest, 30, 3);
    let deltas = vec![
        upsert(1, "tenant-alpha", "a", vector_dim(1, 64)),
        upsert(2, "tenant-alpha", "b", vector_dim(2, 64)),
        upsert(3, "tenant-alpha", "a", vector_dim(3, 64)),
        delete(4, "tenant-alpha", "b"),
        upsert(5, "tenant-beta", "c", vector_dim(4, 64)),
    ];
    let snapshot = CommitSeq(5);
    let mut source = ExternalSource::new(deltas, snapshot);
    let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let watermark = IndexWatermark {
        base_seq: snapshot,
        delta_seq: snapshot,
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            seed(&descriptor, watermark),
            &mut source,
        )
        .unwrap();
    assert_eq!(published.output.receipt.source_records, 5);
    assert_eq!(published.output.receipt.output_records, 2);
    assert_eq!(published.manifest.body.files.len(), 6);
    for name in [
        crate::partition_model::PARTITION_MODEL_FILE_NAME,
        crate::partition_quantization_model::PARTITION_QUANTIZATION_MODEL_FILE_NAME,
        crate::partition_data::PARTITION_FP32_DATA_FILE_NAME,
        crate::partition_data::PARTITION_QUANTIZED_DATA_FILE_NAME,
        crate::partition_data::PARTITION_POINT_ROUTE_FILE_NAME,
        crate::partition_generation::PARTITION_DIRECTORY_FILE_NAME,
    ] {
        assert!(
            published.manifest.body.files.contains_key(name),
            "missing {name}"
        );
    }
    let artifact = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let index = runtime
        .open_range(&provider, descriptor, &normalized, artifact)
        .unwrap();
    let result = index
        .search(
            &query("tenant-alpha", vector_dim(3, 64), 1, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(result.ids.iter().next().unwrap().as_str(), "a");
    let reranked = index
        .search(
            &rerank_query("tenant-alpha", vector_dim(3, 64), &["a"], 2, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(reranked.ids.len(), 1);
    assert_eq!(reranked.ids.iter().next().unwrap().as_str(), "a");
    index
        .apply(&[upsert(6, "tenant-alpha", "overlay", vector_dim(9, 64))])
        .unwrap();
    let overlay = index
        .search(
            &query("tenant-alpha", vector_dim(9, 64), 1, CommitSeq(6)),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(overlay.ids.iter().next().unwrap().as_str(), "overlay");
}

#[test]
fn encrypted_external_build_publishes_six_files_and_reopens_queryable() {
    let provider = provider(32 * 1024 * 1024);
    provider
        .resources
        .partitioners
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    let config = partitioned_config(PagedVectorCompression::AdaptiveLz4Fast);
    let (normalized, digest) = normalized(&provider, &config);
    let descriptor = descriptor_with_minor(&provider, digest, 31, 3);
    let deltas = vec![
        upsert(1, "tenant-alpha", "a", vector_dim(1, 64)),
        upsert(2, "tenant-alpha", "b", vector_dim(2, 64)),
        upsert(3, "tenant-alpha", "a", vector_dim(3, 64)),
        delete(4, "tenant-alpha", "b"),
        upsert(5, "tenant-beta", "c", vector_dim(4, 64)),
    ];
    let snapshot = CommitSeq(5);
    let mut source = ExternalSource::new(deltas, snapshot);
    let source_shape = source.shape();
    let plan = provider
        .external_build_plan_with_projection(
            &descriptor,
            &normalized,
            source_shape,
            source.projection(),
        )
        .unwrap();
    let builder = provider
        .create_external(descriptor.clone(), &normalized, plan)
        .unwrap();
    let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = crate::encrypted_test_support::store(root.path());
    let watermark = IndexWatermark {
        base_seq: snapshot,
        delta_seq: snapshot,
        schema_generation: Generation(1),
        policy_generation: Generation(1),
    };
    let prepared = store
        .publish_external_for_catalog(seed(&descriptor, watermark), &mut source, plan, builder)
        .unwrap();
    assert_eq!(prepared.output().receipt.source_records, 5);
    assert_eq!(prepared.output().receipt.output_records, 2);
    assert_eq!(prepared.receipt().logical_body().files.len(), 6);
    let outer_digest = prepared.receipt().encrypted_manifest_digest().clone();
    let logical_digest = prepared.receipt().logical_manifest_digest().clone();
    let key = prepared.receipt().logical_body().seed.key.clone();
    for name in [
        crate::partition_model::PARTITION_MODEL_FILE_NAME,
        crate::partition_quantization_model::PARTITION_QUANTIZATION_MODEL_FILE_NAME,
        crate::partition_data::PARTITION_FP32_DATA_FILE_NAME,
        crate::partition_data::PARTITION_QUANTIZED_DATA_FILE_NAME,
        crate::partition_data::PARTITION_POINT_ROUTE_FILE_NAME,
        crate::partition_generation::PARTITION_DIRECTORY_FILE_NAME,
    ] {
        assert!(
            prepared.receipt().logical_body().files.contains_key(name),
            "missing {name}"
        );
    }
    let (output, usage) = prepared.begin_catalog_commit();
    assert_eq!(usage.final_written_bytes, output.receipt.final_bytes);
    let artifact = store.open_range(&key, &outer_digest).unwrap();
    assert_eq!(artifact.manifest.manifest_digest, logical_digest);
    let index = runtime
        .open_range(&provider, descriptor, &normalized, artifact)
        .unwrap();
    let result = index
        .search(
            &query("tenant-alpha", vector_dim(3, 64), 1, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(result.ids.iter().next().unwrap().as_str(), "a");
    let reranked = index
        .search(
            &rerank_query("tenant-alpha", vector_dim(3, 64), &["a"], 2, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(reranked.ids.len(), 1);
    assert_eq!(reranked.ids.iter().next().unwrap().as_str(), "a");
}

#[test]
fn format_1_3_profile_is_recomputed_and_source_mutation_cannot_publish() {
    let provider = provider(32 * 1024 * 1024);
    provider
        .resources
        .partitioners
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    let config = partitioned_config(PagedVectorCompression::Raw);
    let (normalized, digest) = normalized(&provider, &config);
    let descriptor = descriptor_with_minor(&provider, digest, 33, 3);
    let snapshot = CommitSeq(2);
    let records = vec![
        upsert(1, "tenant-alpha", "a", vector_dim(1, 64)),
        upsert(2, "tenant-alpha", "b", vector_dim(2, 64)),
    ];
    let profiled = ExternalSource::profiled(
        &provider,
        &descriptor,
        &normalized,
        records.clone(),
        snapshot,
    );
    let projection = profiled.projection.clone().unwrap();
    assert_eq!(projection.maximum_primary_records, 2);
    assert_eq!(projection.maximum_tenant_bytes, 12);
    assert_eq!(projection.maximum_resource_id_bytes, 1);
    provider
        .external_build_plan_with_projection(
            &descriptor,
            &normalized,
            profiled.shape,
            Some(&projection),
        )
        .unwrap();

    let mut changed = records.clone();
    let component = &mut changed[0].vector.as_mut().unwrap()[0];
    *component = f32::from_bits(component.to_bits() ^ 1);
    let mut changed_source = ExternalSource::new(changed, snapshot);
    changed_source.projection = Some(projection);
    let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let watermark = IndexWatermark {
        base_seq: snapshot,
        delta_seq: snapshot,
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let error = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            seed(&descriptor, watermark),
            &mut changed_source,
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_VECTOR_EXTERNAL_CONTRACT");
    assert!(!store.contains(&seed(&descriptor, watermark).key).unwrap());

    let mut retry =
        ExternalSource::profiled(&provider, &descriptor, &normalized, records, snapshot);
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            seed(&descriptor, watermark),
            &mut retry,
        )
        .unwrap();
    assert_eq!(published.output.receipt.output_records, 2);
    assert!(store.contains(&published.manifest.body.seed.key).unwrap());
}

#[test]
fn format_1_3_hyperbolic_exact_providers_preserve_full_recall_and_lifecycle() {
    let cases = [
        (
            VectorMetric::Poincare,
            4.0,
            vec![
                vec![0.0, 0.0],
                vec![0.1, 0.0],
                vec![0.2, 0.0],
                vec![0.0, 0.3],
                vec![-0.15, 0.1],
            ],
            vec![0.15, 0.05],
        ),
        (
            VectorMetric::Lorentz,
            4.0,
            [0.0_f32, 0.25, 0.5, 0.75, 1.0]
                .into_iter()
                .map(|value| vec![0.5 * value.cosh(), 0.5 * value.sinh()])
                .collect(),
            vec![0.5 * 0.43_f32.cosh(), 0.5 * 0.43_f32.sinh()],
        ),
    ];
    for (case, (metric, curvature, vectors, needle)) in cases.into_iter().enumerate() {
        let resources = PagedVectorResources::isolated(32 * 1024 * 1024);
        resources
            .segmented_quantizers
            .register(Arc::new(SegmentedExactFp32::new()))
            .unwrap();
        resources
            .partitioners
            .register(Arc::new(PortableSinglePartitioner::new()))
            .unwrap();
        let provider = PagedVectorIndexProvider::new(
            ProviderId::parse("builtin.vector.paged-exact").unwrap(),
            resources,
        );
        let mut config = config(PagedVectorCompression::AdaptiveLz4Fast);
        config.dimension = 2;
        config.metric = metric;
        config.curvature = curvature;
        config.candidate_quantization = Some(PagedVectorCandidateQuantization {
            provider_id: "builtin.vector.segmented-exact-fp32".into(),
            build_seed: 17,
            rerank_factor: 8,
            exact_scan_threshold: 1,
            maximum_model_file_bytes: 1024 * 1024,
            maximum_model_resident_bytes: 1024 * 1024,
            ..PagedVectorCandidateQuantization::default()
        });
        config.partitioning = Some(PagedVectorPartitioning {
            provider_id: "builtin.vector.partition.single".into(),
            build_seed: 17,
            partition_count: 1,
            max_training_vectors: 16,
            training_iterations: 1,
            nprobe: 1,
            max_partitions_per_tenant: 1,
            maximum_partition_skew_permille: 1_000,
            maximum_model_file_bytes: 1024 * 1024,
            maximum_model_resident_bytes: 1024 * 1024,
            ..PagedVectorPartitioning::default()
        });
        let deltas = vectors
            .iter()
            .enumerate()
            .map(|(index, vector)| {
                upsert(
                    index as u64 + 1,
                    "tenant-hyperbolic",
                    &format!("point-{index}"),
                    vector.clone(),
                )
            })
            .collect::<Vec<_>>();
        let snapshot = CommitSeq(deltas.len() as u64);
        let (normalized, digest) = normalized(&provider, &config);
        let descriptor = descriptor_with_minor(&provider, digest, 40 + case as u64, 3);
        let mut source = ExternalSource::new(deltas.clone(), snapshot);
        let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let watermark = IndexWatermark {
            base_seq: snapshot,
            delta_seq: snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let published = runtime
            .build_external_and_publish(
                &provider,
                descriptor.clone(),
                &normalized,
                &store,
                seed(&descriptor, watermark),
                &mut source,
            )
            .unwrap();
        assert_eq!(published.manifest.body.files.len(), 6);
        assert_eq!(
            published.output.receipt.output_records,
            vectors.len() as u64
        );
        let artifact = store
            .open_range(
                &published.manifest.body.seed.key,
                &published.manifest.manifest_digest,
            )
            .unwrap();
        let index = runtime
            .open_range(&provider, descriptor, &normalized, artifact)
            .unwrap();
        index.verify().unwrap();
        let before = provider.resources.metrics.snapshot();
        let result = index
            .search(
                &query("tenant-hyperbolic", needle.clone(), vectors.len(), snapshot),
                &mut budget(),
            )
            .unwrap();
        let spec = VectorMetricSpec::new(metric, curvature).unwrap();
        let mut expected = vectors
            .iter()
            .enumerate()
            .map(|(index, vector)| {
                (
                    format!("point-{index}"),
                    vector_score_with_spec(spec, &needle, vector)
                        .unwrap()
                        .to_bits(),
                )
            })
            .collect::<Vec<_>>();
        expected.sort_by(|left, right| {
            f32::from_bits(right.1)
                .total_cmp(&f32::from_bits(left.1))
                .then_with(|| left.0.cmp(&right.0))
        });
        assert_eq!(observed(&result), expected);
        let after = provider.resources.metrics.snapshot();
        assert_eq!(after.quantized_queries - before.quantized_queries, 1);
        assert_eq!(
            after.quantized_code_records - before.quantized_code_records,
            vectors.len() as u64
        );
        assert!(after.quantized_code_pages > before.quantized_code_pages);
        assert!(after.quantized_code_bytes > before.quantized_code_bytes);

        index
            .apply(&[upsert(
                snapshot.0 + 1,
                "tenant-hyperbolic",
                "point-overlay",
                needle.clone(),
            )])
            .unwrap();
        let overlay = index
            .search(
                &query("tenant-hyperbolic", needle, 1, CommitSeq(snapshot.0 + 1)),
                &mut budget(),
            )
            .unwrap();
        assert_eq!(overlay.scores[0].id.as_str(), "point-overlay");
    }
}

#[test]
fn format_1_3_external_empty_build_uses_the_same_six_file_lifecycle() {
    let provider = provider(32 * 1024 * 1024);
    provider
        .resources
        .partitioners
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    let config = partitioned_config(PagedVectorCompression::Raw);
    let (normalized, digest) = normalized(&provider, &config);
    let descriptor = descriptor_with_minor(&provider, digest, 31, 3);
    let snapshot = CommitSeq(0);
    let mut source = ExternalSource::new(Vec::new(), snapshot);
    let runtime = IndexMemoryRuntime::isolated(256 * 1024 * 1024);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let watermark = IndexWatermark {
        base_seq: snapshot,
        delta_seq: snapshot,
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let published = runtime
        .build_external_and_publish(
            &provider,
            descriptor.clone(),
            &normalized,
            &store,
            seed(&descriptor, watermark),
            &mut source,
        )
        .unwrap();
    assert_eq!(published.manifest.body.files.len(), 6);
    assert_eq!(published.output.receipt.output_records, 0);
    let artifact = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let index = runtime
        .open_range(&provider, descriptor, &normalized, artifact)
        .unwrap();
    let result = index
        .search(
            &query("tenant-alpha", vector_dim(0, 64), 1, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert!(result.ids.is_empty());
}

#[test]
fn format_1_3_rejects_the_ungoverned_buffered_writer() {
    let provider = provider(8 * 1024 * 1024);
    let config = partitioned_config(PagedVectorCompression::Raw);
    let (normalized, digest) = normalized(&provider, &config);
    let descriptor = descriptor_with_minor(&provider, digest, 32, 3);
    let deltas = [upsert(1, "tenant-alpha", "a", vector_dim(1, 64))];
    assert_eq!(
        provider
            .build_memory(&descriptor, &normalized, &deltas)
            .unwrap_err()
            .code,
        "INDEX_BUILD_MODE"
    );
    assert_eq!(
        provider.create(descriptor, &normalized).err().unwrap().code,
        "INDEX_BUILD_MODE"
    );
}

#[test]
fn retired_formats_are_rejected_before_external_planning() {
    let provider = provider(8 * 1024 * 1024);
    let partitioner_id = ProviderId::parse("builtin.vector.partition.centroid").unwrap();
    provider
        .resources
        .partitioners
        .register(Arc::new(PortableCentroidPartitioner::new()))
        .unwrap();
    assert_eq!(
        provider
            .resources
            .partitioners
            .partitioner(&partitioner_id)
            .unwrap()
            .identity()
            .provider_id,
        partitioner_id
    );

    let mut config = config(PagedVectorCompression::Raw);
    config.candidate_quantization = Some(PagedVectorCandidateQuantization {
        exact_scan_threshold: 1,
        ..PagedVectorCandidateQuantization::default()
    });
    config.partitioning = Some(PagedVectorPartitioning {
        partition_count: 16,
        max_partitions_per_tenant: 16,
        nprobe: 4,
        ..PagedVectorPartitioning::default()
    });
    let (normalized, digest) = normalized(&provider, &config);
    for minor in 0..=2 {
        let descriptor = IndexDescriptor {
            id: IndexId::parse("claim-vector-paged").unwrap(),
            provider: provider.provider_id(),
            domain: Domain::Claim,
            capabilities: provider.capabilities(),
            format: FormatVersion { major: 1, minor },
            generation: Generation(1),
            config_digest: digest.clone(),
        };
        let error = provider
            .external_build_plan(
                &descriptor,
                &normalized,
                ExternalBuildSourceShape {
                    snapshot: CommitSeq(1),
                    maximum_records: 1,
                    maximum_input_bytes: 256,
                    maximum_record_bytes: 256,
                    maximum_text_bytes: 0,
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "UNSUPPORTED_INDEX_FORMAT");
    }
}
