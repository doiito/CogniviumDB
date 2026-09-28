use std::collections::{BTreeMap, BTreeSet};
use std::fs::OpenOptions;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, Digest, ResourceBudget, Result};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    ArtifactKey, ArtifactManifest, ArtifactManifestSeed, ArtifactOpenMode, ArtifactStore,
    DeltaOperation, ExternalBuildProjection, ExternalBuildSourceShape, FormatVersion,
    IndexBuildMode, IndexBuilder, IndexDelta, IndexDeltaSource, IndexDescriptor,
    IndexIntegrityDepth, IndexProvider, IndexQuery, QueryCapability, VectorMetric,
    VectorMetricSpec, descriptor_digest, vector_distance, vector_score_with_spec,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use cognivium_vector_partition_centroid::PortableCentroidPartitioner;
use cognivium_vector_partition_single::PortableSinglePartitioner;
use cognivium_vector_rabitq::SegmentedRaBitQ4;
use cognivium_vector_segmented_exact::SegmentedExactFp32;
use tempfile::TempDir;

use super::*;
use crate::format::DATA_HEADER_BYTES;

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

fn descriptor(
    provider: &PagedVectorIndexProvider,
    config_digest: Digest,
    generation: u64,
) -> IndexDescriptor {
    descriptor_with_minor(provider, config_digest, generation, 0)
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

fn noop(sequence: u64) -> IndexDelta {
    IndexDelta {
        operation: DeltaOperation::Noop,
        vector: None,
        prior_vector_presence: None,
        ..upsert(sequence, "tenant-alpha", "noop", vector(0))
    }
}

fn fixture() -> Vec<IndexDelta> {
    let mut deltas = Vec::new();
    let mut sequence = 1_u64;
    for row in 0..700 {
        deltas.push(upsert(
            sequence,
            "tenant-alpha",
            &format!("vector-{row:05}"),
            vector(row),
        ));
        sequence += 1;
    }
    // Hundreds of tenant entries force a multi-leaf directory while keeping
    // each non-primary tenant to a single small data page.
    for tenant in 0..300 {
        deltas.push(upsert(
            sequence,
            &format!("tenant-{tenant:04}"),
            &format!("isolated-{tenant:04}"),
            vector(tenant + 10_000),
        ));
        sequence += 1;
    }
    deltas
}

fn alpha_only(count: usize) -> Vec<IndexDelta> {
    (0..count)
        .map(|row| {
            upsert(
                row as u64 + 1,
                "tenant-alpha",
                &format!("vector-{row:05}"),
                vector(row),
            )
        })
        .collect()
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

fn expected(
    deltas: &[IndexDelta],
    tenant: &str,
    query: &[f32],
    limit: usize,
) -> Vec<(String, u32)> {
    let mut live = BTreeMap::<String, Vec<f32>>::new();
    for delta in deltas
        .iter()
        .filter(|delta| delta.tenant.as_str() == tenant)
    {
        match delta.operation {
            DeltaOperation::Upsert => {
                if let Some(vector) = &delta.vector {
                    live.insert(delta.resource_id.as_str().to_owned(), vector.clone());
                } else {
                    live.remove(delta.resource_id.as_str());
                }
            }
            DeltaOperation::Delete => {
                live.remove(delta.resource_id.as_str());
            }
            DeltaOperation::Noop => {}
        }
    }
    let mut scores = live
        .into_iter()
        .map(|(id, vector)| {
            let score = 1.0 - vector_distance(VectorMetric::Cosine, query, &vector).unwrap();
            (id, score)
        })
        .collect::<Vec<_>>();
    scores.sort_by(|left, right| {
        right
            .1
            .total_cmp(&left.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    scores.truncate(limit);
    scores
        .into_iter()
        .map(|(id, score)| (id, score.to_bits()))
        .collect()
}

fn expected_rerank(
    deltas: &[IndexDelta],
    tenant: &str,
    query: &[f32],
    candidates: &[&str],
    limit: usize,
) -> Vec<(String, u32)> {
    let candidates = candidates.iter().copied().collect::<BTreeSet<_>>();
    expected(deltas, tenant, query, usize::MAX)
        .into_iter()
        .filter(|(id, _)| candidates.contains(id.as_str()))
        .take(limit)
        .collect()
}

fn observed(result: &cognivium_types::CandidateSet) -> Vec<(String, u32)> {
    result
        .scores
        .iter()
        .map(|score| (score.id.as_str().to_owned(), score.score.to_bits()))
        .collect()
}

struct OpenFixture {
    _root: TempDir,
    store: LocalArtifactStore,
    provider: PagedVectorIndexProvider,
    runtime: IndexMemoryRuntime,
    manifest: ArtifactManifest,
    index: Arc<dyn MutableIndex>,
}

fn publish_and_open(
    config: PagedVectorConfig,
    deltas: &[IndexDelta],
    query_memory_bytes: usize,
) -> OpenFixture {
    publish_and_open_minor(config, deltas, query_memory_bytes, 0)
}

fn publish_and_open_minor(
    config: PagedVectorConfig,
    deltas: &[IndexDelta],
    query_memory_bytes: usize,
    minor: u16,
) -> OpenFixture {
    let provider = provider(query_memory_bytes);
    let (normalized, digest) = normalized(&provider, &config);
    let descriptor = descriptor_with_minor(&provider, digest, 1, minor);
    let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
    let output = runtime
        .build(&provider, descriptor.clone(), &normalized, deltas)
        .unwrap();
    let artifact_seed = seed(&descriptor, output.watermark());
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = output.publish(&store, artifact_seed).unwrap();
    let artifact = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let index = runtime
        .open_range(&provider, descriptor.clone(), &normalized, artifact)
        .unwrap();
    OpenFixture {
        _root: root,
        store,
        provider,
        runtime,
        manifest: published.manifest,
        index,
    }
}

#[test]
fn format_one_candidate_route_artifact_reopens_without_changing_exact_scan() {
    let deltas = fixture();
    let needle = vector(37);
    let opened = publish_and_open_minor(
        config(PagedVectorCompression::AdaptiveLz4Fast),
        &deltas,
        32 * 1024 * 1024,
        1,
    );
    assert_eq!(opened.manifest.body.seed.format.minor, 1);
    assert_eq!(opened.manifest.body.files.len(), 4);
    assert!(opened.manifest.body.files.contains_key(PAGE_ROUTE_FILE));
    let eager = opened
        .store
        .open(
            &opened.manifest.body.seed.key,
            &opened.manifest.manifest_digest,
        )
        .unwrap();
    let metadata: ArtifactMetadata = serde_json::from_slice(&eager.files[META_FILE]).unwrap();
    let route = metadata.page_route.unwrap();
    assert_eq!(route.entries, metadata.page_count);
    assert_eq!(route.bytes, eager.files[PAGE_ROUTE_FILE].len() as u64);
    assert!(route.nodes >= route.leaves);
    assert!(route.maximum_height > 0);

    let snapshot = opened.index.watermark().delta_seq;
    let actual = opened
        .index
        .search(
            &query("tenant-alpha", needle.clone(), 25, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(
        observed(&actual),
        expected(&deltas, "tenant-alpha", &needle, 25)
    );
}

#[test]
fn format_two_quantized_candidates_are_persisted_and_exactly_reranked() {
    let deltas = (0..128)
        .map(|row| {
            upsert(
                row as u64 + 1,
                "tenant-alpha",
                &format!("vector-{row:05}"),
                vector_dim(row, 64),
            )
        })
        .collect::<Vec<_>>();
    let needle = vector_dim(37, 64);
    let mut configuration = config(PagedVectorCompression::AdaptiveLz4Fast);
    configuration.dimension = 64;
    configuration.candidate_quantization = Some(PagedVectorCandidateQuantization {
        rerank_factor: 32,
        exact_scan_threshold: 1,
        ..PagedVectorCandidateQuantization::default()
    });
    let opened = publish_and_open_minor(configuration, &deltas, 64 * 1024 * 1024, 2);
    assert_eq!(opened.manifest.body.files.len(), 8);
    for name in [
        QUANT_MODEL_FILE,
        QUANT_DIRECTORY_FILE,
        QUANT_ROUTE_FILE,
        QUANT_DATA_FILE,
    ] {
        assert!(opened.manifest.body.files.contains_key(name));
    }
    let snapshot = opened.index.watermark().delta_seq;
    let mut one_short = ResourceBudget::new(
        255,
        1024 * 1024 * 1024,
        Deadline::after(Duration::from_secs(10)),
    );
    let error = opened
        .index
        .search(
            &query("tenant-alpha", needle.clone(), 25, snapshot),
            &mut one_short,
        )
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    assert_eq!(opened.provider.metrics_snapshot().quantized_queries, 0);
    let actual = opened
        .index
        .search(
            &query("tenant-alpha", needle.clone(), 25, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(
        observed(&actual),
        expected(&deltas, "tenant-alpha", &needle, 25)
    );
    let metrics = opened.provider.metrics_snapshot();
    assert_eq!(metrics.quantized_queries, 1);
    assert_eq!(metrics.quantized_code_records, 128);
    assert!(metrics.quantized_code_pages > 0);
    assert!(metrics.quantized_code_extents > 0);
    assert!(metrics.quantized_code_bytes > 0);
    let inserted = vector_dim(9_999, 64);
    opened
        .index
        .apply(&[
            IndexDelta {
                prior_vector_presence: Some(true),
                ..upsert(129, "tenant-alpha", "vector-00037", vector_dim(8_888, 64))
            },
            delete(130, "tenant-alpha", "vector-00038"),
            upsert(131, "tenant-alpha", "vector-inserted", inserted.clone()),
        ])
        .unwrap();
    let updated = opened
        .index
        .search(
            &query(
                "tenant-alpha",
                inserted,
                25,
                opened.index.watermark().delta_seq,
            ),
            &mut budget(),
        )
        .unwrap();
    assert!(
        updated
            .ids
            .contains(&ResourceId::parse("vector-inserted").unwrap())
    );
    assert!(
        !updated
            .ids
            .contains(&ResourceId::parse("vector-00038").unwrap())
    );
    let report = opened.index.scrub(&mut budget()).unwrap();
    assert_eq!(report.depth, IndexIntegrityDepth::FullArtifact);
    assert_eq!(report.checked_files, 8);
    assert_eq!(report.checked_entries, 128);
    assert!(report.checked_pages >= 2);
    opened.index.verify().unwrap();
}

#[test]
fn deep_scrub_covers_legacy_and_routed_artifacts_for_every_codec() {
    let deltas = fixture();
    for (minor, compression) in [
        (0, PagedVectorCompression::Raw),
        (0, PagedVectorCompression::AdaptiveLz4Fast),
        (0, PagedVectorCompression::AdaptiveZstdLevel1),
        (1, PagedVectorCompression::Raw),
        (1, PagedVectorCompression::AdaptiveLz4Fast),
        (1, PagedVectorCompression::AdaptiveZstdLevel1),
    ] {
        let opened = publish_and_open_minor(config(compression), &deltas, 64 * 1024 * 1024, minor);
        let report = opened.index.scrub(&mut budget()).unwrap();
        assert_eq!(report.depth, IndexIntegrityDepth::FullArtifact);
        assert_eq!(report.checked_files, if minor == 1 { 4 } else { 3 });
        assert_eq!(report.checked_entries, deltas.len() as u64);
        assert!(report.checked_pages > 1);
        assert!(report.checked_bytes > opened.manifest.body.total_bytes);
        assert_eq!(opened.provider.query_memory_snapshot().memory.used, 0);
        let metrics = opened.provider.metrics_snapshot();
        assert_eq!(metrics.pages_verified, report.checked_pages);
        if minor == 1 {
            assert!(metrics.route_nodes_verified > 0);
        } else {
            assert_eq!(metrics.route_nodes_verified, 0);
        }
    }
}

#[test]
fn deep_scrub_rejects_budget_before_artifact_payload_io() {
    let opened = publish_and_open_minor(
        config(PagedVectorCompression::Raw),
        &alpha_only(40),
        32 * 1024 * 1024,
        1,
    );
    let before = opened.provider.metrics_snapshot();
    let mut insufficient = ResourceBudget::new(1_000, 1, Deadline::after(Duration::from_secs(10)));
    let error = opened.index.scrub(&mut insufficient).unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    assert_eq!(opened.provider.metrics_snapshot(), before);
    assert_eq!(opened.provider.query_memory_snapshot().memory.used, 0);
}

#[test]
fn deep_scrub_accepts_canonical_empty_routed_generation() {
    let opened = publish_and_open_minor(
        config(PagedVectorCompression::AdaptiveLz4Fast),
        &[],
        32 * 1024 * 1024,
        1,
    );
    let report = opened.index.scrub(&mut budget()).unwrap();
    assert_eq!(report.depth, IndexIntegrityDepth::FullArtifact);
    assert_eq!(report.checked_files, 4);
    assert_eq!(report.checked_entries, 0);
    assert_eq!(report.checked_pages, 0);
    assert_eq!(opened.provider.query_memory_snapshot().memory.used, 0);
}

#[test]
fn deep_scrub_detects_cold_data_damage_after_open() {
    let opened = publish_and_open_minor(
        config(PagedVectorCompression::Raw),
        &alpha_only(700),
        32 * 1024 * 1024,
        1,
    );
    let view = opened
        .store
        .export_view(
            &opened.manifest.body.seed.key,
            &opened.manifest.manifest_digest,
        )
        .unwrap();
    let data_path = view
        .files
        .values()
        .map(|(path, _)| path)
        .find(|path| path.file_name().is_some_and(|name| name == DATA_FILE))
        .unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(data_path)
        .unwrap();
    let offset = DATA_HEADER_BYTES as u64 + 256;
    let mut byte = [0_u8; 1];
    file.read_exact_at(&mut byte, offset).unwrap();
    byte[0] ^= 0x40;
    assert_eq!(file.write_at(&byte, offset).unwrap(), 1);
    drop(file);

    let error = opened.index.scrub(&mut budget()).unwrap_err();
    assert_eq!(error.code, "PAGED_VECTOR_CORRUPT");
    assert!(error.message.contains("digest"));
    assert_eq!(opened.provider.query_memory_snapshot().memory.used, 0);
}

#[test]
fn quantized_page_damage_fails_closed_after_verified_open() {
    let deltas = (0..96)
        .map(|row| {
            upsert(
                row as u64 + 1,
                "tenant-alpha",
                &format!("vector-{row:05}"),
                vector_dim(row, 64),
            )
        })
        .collect::<Vec<_>>();
    let mut configuration = config(PagedVectorCompression::Raw);
    configuration.dimension = 64;
    configuration.candidate_quantization = Some(PagedVectorCandidateQuantization {
        rerank_factor: 16,
        exact_scan_threshold: 1,
        ..PagedVectorCandidateQuantization::default()
    });
    let opened = publish_and_open_minor(configuration, &deltas, 32 * 1024 * 1024, 2);
    let view = opened
        .store
        .export_view(
            &opened.manifest.body.seed.key,
            &opened.manifest.manifest_digest,
        )
        .unwrap();
    let data_path = view
        .files
        .values()
        .map(|(path, _)| path)
        .find(|path| path.file_name().is_some_and(|name| name == QUANT_DATA_FILE))
        .unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(data_path)
        .unwrap();
    let offset = format::QUANTIZED_DATA_HEADER_BYTES as u64 + 20;
    let mut byte = [0_u8; 1];
    file.read_exact_at(&mut byte, offset).unwrap();
    byte[0] ^= 0x80;
    assert_eq!(file.write_at(&byte, offset).unwrap(), 1);
    file.sync_data().unwrap();
    let error = opened
        .index
        .search(
            &query(
                "tenant-alpha",
                vector_dim(7, 64),
                10,
                opened.index.watermark().delta_seq,
            ),
            &mut budget(),
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_VECTOR_CORRUPT");
    assert_eq!(opened.provider.query_memory_snapshot().memory.used, 0);
}

#[test]
fn routed_candidate_rerank_is_exact_deduplicated_and_page_batched() {
    let mut deltas = alpha_only(700);
    let opened = publish_and_open_minor(
        config(PagedVectorCompression::AdaptiveLz4Fast),
        &deltas,
        64 * 1024 * 1024,
        1,
    );
    let base_snapshot = opened.index.watermark().delta_seq;
    let mut replacement = upsert(
        base_snapshot.0 + 1,
        "tenant-alpha",
        "vector-00001",
        vector(699),
    );
    replacement.prior_vector_presence = Some(true);
    let deletion = delete(base_snapshot.0 + 2, "tenant-alpha", "vector-00200");
    let addition = upsert(
        base_snapshot.0 + 3,
        "tenant-alpha",
        "vector-new",
        vector(37),
    );
    opened
        .index
        .apply(&[replacement.clone(), deletion.clone(), addition.clone()])
        .unwrap();
    deltas.extend([replacement, deletion, addition]);
    let snapshot = opened.index.watermark().delta_seq;
    let needle = vector(37);
    let candidates = [
        "vector-00000",
        "vector-00001",
        "vector-00200",
        "vector-00400",
        "vector-00699",
        "vector-new",
        "vector-missing",
        "vector-00400",
    ];
    let actual = opened
        .index
        .search(
            &rerank_query("tenant-alpha", needle.clone(), &candidates, 5, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(
        observed(&actual),
        expected_rerank(&deltas, "tenant-alpha", &needle, &candidates, 5)
    );
    let metrics = opened.provider.metrics_snapshot();
    assert_eq!(metrics.rerank_candidates, candidates.len() as u64);
    assert_eq!(metrics.rerank_unique_candidates, 7);
    assert_eq!(metrics.rerank_matched_candidates, 5);
    assert!(metrics.rerank_distinct_pages >= 2);
    assert_eq!(metrics.data_source_read_calls, metrics.rerank_data_extents);
    assert!(metrics.rerank_data_extents <= metrics.rerank_distinct_pages);
    assert_eq!(metrics.route_read_calls, metrics.route_nodes_verified);
    assert!(metrics.tenant_records_scanned < 700);
}

#[test]
fn rerank_coalesces_adjacent_candidate_pages_into_one_verified_extent() {
    let deltas = alpha_only(700);
    let opened = publish_and_open_minor(
        config(PagedVectorCompression::Raw),
        &deltas,
        64 * 1024 * 1024,
        1,
    );
    let candidate_storage = (0..700)
        .map(|row| format!("vector-{row:05}"))
        .collect::<Vec<_>>();
    let candidates = candidate_storage
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let snapshot = opened.index.watermark().delta_seq;
    let needle = vector(91);
    let actual = opened
        .index
        .search(
            &rerank_query("tenant-alpha", needle.clone(), &candidates, 25, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(
        observed(&actual),
        expected_rerank(&deltas, "tenant-alpha", &needle, &candidates, 25)
    );
    let metrics = opened.provider.metrics_snapshot();
    assert!(metrics.rerank_distinct_pages > 1);
    assert_eq!(metrics.rerank_data_extents, 1);
    assert_eq!(metrics.data_source_read_calls, 1);
    assert_eq!(metrics.pages_verified, metrics.rerank_distinct_pages);
}

#[test]
fn rerank_coalesces_bounded_gaps_without_scoring_skipped_pages() {
    let deltas = (0..700)
        .map(|row| {
            upsert(
                row as u64 + 1,
                "tenant-alpha",
                &format!("vector-{row:05}"),
                vector_dim(row, 64),
            )
        })
        .collect::<Vec<_>>();
    let mut configuration = config(PagedVectorCompression::Raw);
    configuration.dimension = 64;
    configuration.candidate_quantization = Some(PagedVectorCandidateQuantization {
        exact_scan_threshold: 1,
        rerank_max_gap_bytes: 256 * 1024,
        ..PagedVectorCandidateQuantization::default()
    });
    let opened = publish_and_open_minor(configuration, &deltas, 64 * 1024 * 1024, 2);
    let candidates = [
        "vector-00000",
        "vector-00200",
        "vector-00400",
        "vector-00699",
    ];
    let snapshot = opened.index.watermark().delta_seq;
    let needle = vector_dim(91, 64);
    let actual = opened
        .index
        .search(
            &rerank_query("tenant-alpha", needle.clone(), &candidates, 4, snapshot),
            &mut budget(),
        )
        .unwrap();
    assert_eq!(
        observed(&actual),
        expected_rerank(&deltas, "tenant-alpha", &needle, &candidates, 4)
    );
    let metrics = opened.provider.metrics_snapshot();
    assert!(metrics.rerank_distinct_pages >= 3);
    assert_eq!(metrics.rerank_data_extents, 1);
    assert!(metrics.rerank_gap_bytes > 0);
    assert_eq!(
        metrics.data_source_read_bytes,
        metrics.rerank_target_page_bytes + metrics.rerank_gap_bytes
    );
    assert_eq!(metrics.pages_verified, metrics.rerank_distinct_pages);
    assert_eq!(metrics.rerank_matched_candidates, candidates.len() as u64);
}

#[test]
fn rerank_budget_preflight_rejects_before_any_artifact_read() {
    let opened = publish_and_open_minor(
        config(PagedVectorCompression::Raw),
        &alpha_only(700),
        32 * 1024 * 1024,
        1,
    );
    let snapshot = opened.index.watermark().delta_seq;
    let before = opened.provider.metrics_snapshot();
    let mut insufficient = ResourceBudget::new(10, 1, Deadline::after(Duration::from_secs(10)));
    let error = opened
        .index
        .search(
            &rerank_query(
                "tenant-alpha",
                vector(3),
                &["vector-00000", "vector-00699"],
                2,
                snapshot,
            ),
            &mut insufficient,
        )
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    let after = opened.provider.metrics_snapshot();
    assert_eq!(after.directory_read_calls, before.directory_read_calls);
    assert_eq!(after.route_read_calls, before.route_read_calls);
    assert_eq!(after.data_source_read_calls, before.data_source_read_calls);
    assert_eq!(after.budget_aborts, before.budget_aborts + 1);
}

#[test]
fn rerank_detects_route_damage_after_verified_range_open() {
    let opened = publish_and_open_minor(
        config(PagedVectorCompression::Raw),
        &alpha_only(700),
        32 * 1024 * 1024,
        1,
    );
    let view = opened
        .store
        .export_view(
            &opened.manifest.body.seed.key,
            &opened.manifest.manifest_digest,
        )
        .unwrap();
    let route_path = view
        .files
        .values()
        .map(|(path, _)| path)
        .find(|path| path.file_name().is_some_and(|name| name == PAGE_ROUTE_FILE))
        .unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(route_path)
        .unwrap();
    let offset = 128_u64 + 20;
    let mut byte = [0_u8; 1];
    file.read_exact_at(&mut byte, offset).unwrap();
    byte[0] ^= 0x80;
    assert_eq!(file.write_at(&byte, offset).unwrap(), 1);
    file.sync_data().unwrap();

    let snapshot = opened.index.watermark().delta_seq;
    let error = opened
        .index
        .search(
            &rerank_query(
                "tenant-alpha",
                vector(3),
                &["vector-00000", "vector-00699"],
                2,
                snapshot,
            ),
            &mut budget(),
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_VECTOR_CORRUPT");
    let metrics = opened.provider.metrics_snapshot();
    assert!(metrics.route_read_calls > 0);
    assert_eq!(metrics.data_source_read_calls, 0);
}

#[test]
fn legacy_generation_rejects_rerank_by_declared_capability() {
    let opened = publish_and_open(
        config(PagedVectorCompression::Raw),
        &alpha_only(10),
        8 * 1024 * 1024,
    );
    let snapshot = opened.index.watermark().delta_seq;
    let error = opened
        .index
        .search(
            &rerank_query("tenant-alpha", vector(3), &["vector-00000"], 1, snapshot),
            &mut budget(),
        )
        .unwrap_err();
    assert_eq!(error.code, "UNSUPPORTED_CAPABILITY");
    let metrics = opened.provider.metrics_snapshot();
    assert_eq!(metrics.directory_read_calls, 0);
    assert_eq!(metrics.data_source_read_calls, 0);
}

#[test]
fn paged_reopen_is_bit_exact_for_all_codecs_and_tenant_isolated() {
    let deltas = fixture();
    let needle = vector(37);
    for compression in [
        PagedVectorCompression::Raw,
        PagedVectorCompression::AdaptiveLz4Fast,
        PagedVectorCompression::AdaptiveZstdLevel1,
    ] {
        let opened = publish_and_open(config(compression), &deltas, 16 * 1024 * 1024);
        let snapshot = opened.index.watermark().delta_seq;
        let actual = opened
            .index
            .search(
                &query("tenant-alpha", needle.clone(), 25, snapshot),
                &mut budget(),
            )
            .unwrap();
        assert_eq!(
            observed(&actual),
            expected(&deltas, "tenant-alpha", &needle, 25),
            "codec {compression:?} changed exact search semantics"
        );
        assert!(
            actual
                .ids
                .iter()
                .all(|id| id.as_str().starts_with("vector-"))
        );

        let absent = opened
            .index
            .search(
                &query("tenant-missing", needle.clone(), 25, snapshot),
                &mut budget(),
            )
            .unwrap();
        assert!(absent.ids.is_empty());

        let metrics = opened.provider.metrics_snapshot();
        assert!(metrics.directory_read_calls > 0);
        assert!(metrics.directory_read_bytes > 0);
        assert!(metrics.data_source_read_calls > 0);
        assert!(metrics.data_source_read_bytes > 0);
        assert!(metrics.pages_read > 1);
        assert_eq!(metrics.pages_verified, metrics.pages_read);
        assert!(metrics.encoded_bytes > 0);
        assert!(metrics.decoded_bytes >= metrics.encoded_bytes);
        assert!(metrics.checksum_bytes >= metrics.encoded_bytes);
        assert_eq!(metrics.tenant_records_scanned, 700);
        assert_eq!(metrics.checksum_failures, 0);
        match compression {
            PagedVectorCompression::Raw => assert_eq!(metrics.compressed_pages, 0),
            _ => assert!(metrics.compressed_pages > 0),
        }

        let eager = opened
            .store
            .open(
                &opened.manifest.body.seed.key,
                &opened.manifest.manifest_digest,
            )
            .unwrap();
        let metadata: ArtifactMetadata = serde_json::from_slice(&eager.files[META_FILE]).unwrap();
        assert!(metadata.page_count > 1);
        assert!(metadata.tenant_count > 1);
        match compression {
            PagedVectorCompression::Raw => assert_eq!(metadata.compressed_pages, 0),
            _ => assert!(metadata.compressed_pages > 0),
        }
    }
}

#[test]
fn external_build_publishes_reopens_and_queries_on_persistent_workspace() {
    let deltas = fixture();
    let snapshot = deltas.last().unwrap().commit_seq;
    let needle = vector(37);
    for (generation, compression) in [
        PagedVectorCompression::Raw,
        PagedVectorCompression::AdaptiveLz4Fast,
        PagedVectorCompression::AdaptiveZstdLevel1,
    ]
    .into_iter()
    .enumerate()
    {
        let provider = provider(32 * 1024 * 1024);
        let config = config(compression);
        let (normalized, digest) = normalized(&provider, &config);
        let descriptor = descriptor(&provider, digest, generation as u64 + 10);
        let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let watermark = IndexWatermark {
            base_seq: snapshot,
            delta_seq: snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let mut source = ExternalSource::new(deltas.clone(), snapshot);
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

        assert_eq!(published.manifest.body.files.len(), 3);
        assert_eq!(published.output.receipt.source_records, deltas.len() as u64);
        assert_eq!(published.output.receipt.output_records, deltas.len() as u64);
        assert!(published.output.receipt.spill_runs > 0);
        assert!(published.output.receipt.merge_passes > 0);
        let artifact = store
            .open_range(
                &published.manifest.body.seed.key,
                &published.manifest.manifest_digest,
            )
            .unwrap();
        let index = runtime
            .open_range(&provider, descriptor, &normalized, artifact)
            .unwrap();
        let actual = index
            .search(
                &query("tenant-alpha", needle.clone(), 25, snapshot),
                &mut budget(),
            )
            .unwrap();
        assert_eq!(
            observed(&actual),
            expected(&deltas, "tenant-alpha", &needle, 25),
            "external codec {compression:?} changed exact search semantics"
        );
        assert_eq!(runtime.snapshot().external_build_admissions, 1);
    }
}

#[test]
fn governed_overlay_delete_upsert_and_noop_preserve_accounting() {
    let deltas = alpha_only(80);
    let opened = publish_and_open(
        config(PagedVectorCompression::Raw),
        &deltas,
        8 * 1024 * 1024,
    );
    let base_snapshot = opened.index.watermark().delta_seq;
    assert_eq!(opened.index.statistics().unwrap().entries, 80);
    let before = opened
        .index
        .search(
            &query("tenant-alpha", vector(0), 10, base_snapshot),
            &mut budget(),
        )
        .unwrap();
    assert!(
        before
            .ids
            .contains(&ResourceId::parse("vector-00000").unwrap())
    );

    opened
        .index
        .apply(&[
            delete(base_snapshot.0 + 1, "tenant-alpha", "vector-00000"),
            upsert(base_snapshot.0 + 2, "tenant-alpha", "vector-new", vector(0)),
        ])
        .unwrap();
    let updated_snapshot = opened.index.watermark().delta_seq;
    let after = opened
        .index
        .search(
            &query("tenant-alpha", vector(0), 10, updated_snapshot),
            &mut budget(),
        )
        .unwrap();
    assert!(opened.provider.metrics_snapshot().overlay_records_scanned > 0);
    assert!(
        !after
            .ids
            .contains(&ResourceId::parse("vector-00000").unwrap())
    );
    assert!(
        after
            .ids
            .contains(&ResourceId::parse("vector-new").unwrap())
    );
    assert_eq!(opened.index.statistics().unwrap().entries, 80);

    let mut replacement = upsert(
        updated_snapshot.0 + 1,
        "tenant-alpha",
        "vector-00001",
        vector(2),
    );
    replacement.prior_vector_presence = Some(true);
    let mut missing_delete = delete(updated_snapshot.0 + 2, "tenant-alpha", "vector-missing");
    missing_delete.prior_vector_presence = Some(false);
    opened.index.apply(&[replacement, missing_delete]).unwrap();
    assert_eq!(opened.index.statistics().unwrap().entries, 80);

    let memory_before_noop = opened.runtime.snapshot().memory.used;
    opened.index.apply(&[noop(updated_snapshot.0 + 3)]).unwrap();
    assert_eq!(opened.runtime.snapshot().memory.used, memory_before_noop);
    assert_eq!(opened.index.watermark().delta_seq.0, updated_snapshot.0 + 3);
    assert_eq!(opened.provider.query_memory_snapshot().memory.used, 0);
}

#[test]
fn paged_apply_requires_cardinality_precondition_before_mutation() {
    let opened = publish_and_open(
        config(PagedVectorCompression::Raw),
        &alpha_only(2),
        8 * 1024 * 1024,
    );
    let before = opened.index.watermark();
    let mut delta = delete(before.delta_seq.0 + 1, "tenant-alpha", "vector-00000");
    delta.prior_vector_presence = None;
    let error = opened.index.apply(&[delta]).unwrap_err();
    assert_eq!(error.code, "INDEX_DELTA_PRECONDITION");
    assert_eq!(opened.index.watermark(), before);
    assert_eq!(opened.index.statistics().unwrap().entries, 2);
}

#[test]
fn query_memory_rejection_happens_before_any_directory_or_data_read() {
    let provider = provider(1);
    let config = config(PagedVectorCompression::Raw);
    let (normalized, digest) = normalized(&provider, &config);
    let descriptor = descriptor(&provider, digest, 1);
    let runtime = IndexMemoryRuntime::isolated(128 * 1024 * 1024);
    let output = runtime
        .build(&provider, descriptor.clone(), &normalized, &alpha_only(40))
        .unwrap();
    let artifact_seed = seed(&descriptor, output.watermark());
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = output.publish(&store, artifact_seed).unwrap();
    let artifact = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let directory = artifact.files[DIRECTORY_FILE].source.clone();
    let data = artifact.files[DATA_FILE].source.clone();
    let index = runtime
        .open_range(&provider, descriptor, &normalized, artifact)
        .unwrap();
    let directory_before = directory.usage();
    let data_before = data.usage();
    let snapshot = index.watermark().delta_seq;
    let error = index
        .search(
            &query("tenant-alpha", vector(1), 10, snapshot),
            &mut budget(),
        )
        .unwrap_err();
    assert_eq!(error.code, "INDEX_QUERY_MEMORY");
    assert_eq!(directory.usage(), directory_before);
    assert_eq!(data.usage(), data_before);
    assert_eq!(provider.query_memory_snapshot().rejections, 1);
    assert_eq!(
        provider.metrics_snapshot(),
        PagedVectorMetricsSnapshot::default()
    );
}

#[test]
fn query_budget_and_deadline_aborts_are_observable_before_data_io() {
    let opened = publish_and_open(
        config(PagedVectorCompression::Raw),
        &alpha_only(40),
        8 * 1024 * 1024,
    );
    let snapshot = opened.index.watermark().delta_seq;
    let mut no_io = ResourceBudget::new(1_000_000, 0, Deadline::after(Duration::from_secs(10)));
    let error = opened
        .index
        .search(&query("tenant-alpha", vector(1), 10, snapshot), &mut no_io)
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    let after_budget = opened.provider.metrics_snapshot();
    assert_eq!(after_budget.budget_aborts, 1);
    assert_eq!(after_budget.directory_read_calls, 0);
    assert_eq!(after_budget.data_source_read_calls, 0);

    let mut expired = ResourceBudget::new(1_000_000, u64::MAX, Deadline::after(Duration::ZERO));
    let error = opened
        .index
        .search(
            &query("tenant-alpha", vector(1), 10, snapshot),
            &mut expired,
        )
        .unwrap_err();
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    let after_deadline = opened.provider.metrics_snapshot();
    assert_eq!(after_deadline.deadline_aborts, 1);
    assert_eq!(after_deadline.data_source_read_calls, 0);
}

#[test]
fn page_crc_detects_damage_after_verified_range_open() {
    let opened = publish_and_open(
        config(PagedVectorCompression::Raw),
        &alpha_only(100),
        8 * 1024 * 1024,
    );
    let view = opened
        .store
        .export_view(
            &opened.manifest.body.seed.key,
            &opened.manifest.manifest_digest,
        )
        .unwrap();
    let data_path = view
        .files
        .values()
        .map(|(path, _)| path)
        .find(|path| path.file_name().is_some_and(|name| name == DATA_FILE))
        .unwrap();
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(data_path)
        .unwrap();
    let mut header_bytes = [0_u8; 4];
    file.read_exact_at(&mut header_bytes, format::FIRST_PAGE_HEADER_OFFSET + 12)
        .unwrap();
    let offset = format::FIRST_PAGE_HEADER_OFFSET + u64::from(u32::from_le_bytes(header_bytes));
    let mut byte = [0_u8; 1];
    file.read_exact_at(&mut byte, offset).unwrap();
    byte[0] ^= 0x80;
    assert_eq!(file.write_at(&byte, offset).unwrap(), 1);
    file.sync_data().unwrap();

    let snapshot = opened.index.watermark().delta_seq;
    let error = opened
        .index
        .search(
            &query("tenant-alpha", vector(2), 10, snapshot),
            &mut budget(),
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_VECTOR_CORRUPT");
    assert!(error.message.contains("encoded checksum"));
    let metrics = opened.provider.metrics_snapshot();
    assert_eq!(metrics.checksum_failures, 1);
    assert!(metrics.checksum_bytes > 0);
    assert_eq!(metrics.pages_read, 1);
    assert_eq!(metrics.pages_verified, 0);
}

#[test]
fn artifact_bytes_are_canonical_across_generation_numbers() {
    let provider = provider(8 * 1024 * 1024);
    let config = config(PagedVectorCompression::AdaptiveLz4Fast);
    let (normalized, digest) = normalized(&provider, &config);
    let deltas = alpha_only(100);
    let mut artifacts = Vec::new();
    for generation in [1, 99] {
        let descriptor = descriptor(&provider, digest.clone(), generation);
        let mut builder: Box<dyn IndexBuilder> =
            provider.create(descriptor.clone(), &normalized).unwrap();
        builder.ingest(&deltas).unwrap();
        let output = builder.finish().unwrap();
        assert!(output.artifact_files.is_empty());
        assert!(output.artifact_producer.is_some());
        let watermark = output.index.watermark();
        let runtime = IndexMemoryRuntime::isolated(64 * 1024 * 1024);
        drop(output);

        let governed = runtime
            .build(&provider, descriptor.clone(), &normalized, &deltas)
            .unwrap();
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let published = governed
            .publish(&store, seed(&descriptor, watermark))
            .unwrap();
        artifacts.push(
            store
                .open(
                    &published.manifest.body.seed.key,
                    &published.manifest.manifest_digest,
                )
                .unwrap()
                .files,
        );
    }
    assert_eq!(artifacts[0], artifacts[1]);
}

#[test]
fn capability_contract_is_exact_and_range_open_only() {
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
    assert_eq!(
        provider.preferred_format(),
        FormatVersion { major: 1, minor: 2 }
    );
    assert_eq!(
        provider
            .capabilities_for_format(FormatVersion { major: 1, minor: 1 })
            .unwrap()
            .queries,
        BTreeSet::from([QueryCapability::VectorKnn, QueryCapability::VectorRerank,])
    );
    assert_eq!(
        provider
            .capabilities_for_format(FormatVersion { major: 1, minor: 3 })
            .unwrap()
            .queries,
        BTreeSet::from([QueryCapability::VectorKnn, QueryCapability::VectorRerank,])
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
fn partitioning_config_is_injectable_but_cannot_publish_a_partial_format() {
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
    let descriptor = descriptor_with_minor(&provider, digest, 1, 2);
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
    assert!(error.message.contains("requires paged vector format 1.3"));
    assert_eq!(
        provider
            .capabilities_for_format(FormatVersion { major: 1, minor: 3 })
            .unwrap()
            .queries,
        BTreeSet::from([QueryCapability::VectorKnn, QueryCapability::VectorRerank])
    );
}

#[test]
fn hyperbolic_paged_build_reopen_exact_scan_and_delta_are_consistent() {
    let cases = [
        (
            VectorMetric::Poincare,
            4.0,
            vec![
                vec![0.0, 0.0],
                vec![0.1, 0.0],
                vec![0.2, 0.0],
                vec![0.0, 0.3],
            ],
            vec![0.15, 0.05],
        ),
        (
            VectorMetric::Lorentz,
            4.0,
            [0.0_f32, 0.25, 0.5, 0.75]
                .into_iter()
                .map(|value| vec![0.5 * value.cosh(), 0.5 * value.sinh()])
                .collect(),
            vec![0.5 * 0.6_f32.cosh(), 0.5 * 0.6_f32.sinh()],
        ),
    ];
    for (metric, curvature, vectors, delta_vector) in cases {
        let mut config = config(PagedVectorCompression::Raw);
        config.dimension = 2;
        config.metric = metric;
        config.curvature = curvature;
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
        let opened = publish_and_open(config, &deltas, 8 * 1024 * 1024);
        opened.index.verify().unwrap();
        let result = opened
            .index
            .search(
                &query("tenant-hyperbolic", vectors[2].clone(), 4, CommitSeq(4)),
                &mut budget(),
            )
            .unwrap();
        assert_eq!(result.scores[0].id.as_str(), "point-2");

        opened
            .index
            .apply(&[upsert(
                5,
                "tenant-hyperbolic",
                "point-new",
                delta_vector.clone(),
            )])
            .unwrap();
        let result = opened
            .index
            .search(
                &query("tenant-hyperbolic", delta_vector, 1, CommitSeq(5)),
                &mut budget(),
            )
            .unwrap();
        assert_eq!(result.scores[0].id.as_str(), "point-new");
    }
}

#[test]
fn p0_metrics_and_normalization_survive_paged_reopen_and_delta() {
    for metric in [VectorMetric::L2Squared, VectorMetric::InnerProduct] {
        let mut config = config(PagedVectorCompression::Raw);
        config.dimension = 2;
        config.metric = metric;
        config.normalization = cognivium_index_api::VectorNormalization::OnWriteAndQuery;
        let opened = publish_and_open(
            config,
            &[
                upsert(1, "tenant-euclidean", "a", vec![10.0, 0.0]),
                upsert(2, "tenant-euclidean", "b", vec![1.0, 1.0]),
                upsert(3, "tenant-euclidean", "c", vec![-4.0, 0.0]),
            ],
            8 * 1024 * 1024,
        );
        opened.index.verify().unwrap();
        let result = opened
            .index
            .search(
                &query("tenant-euclidean", vec![50.0, 0.0], 3, CommitSeq(3)),
                &mut budget(),
            )
            .unwrap();
        assert_eq!(result.scores[0].id.as_str(), "a");

        opened
            .index
            .apply(&[upsert(4, "tenant-euclidean", "d", vec![100.0, 1.0])])
            .unwrap();
        opened.index.verify().unwrap();
    }
}
