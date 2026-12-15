use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_common::{Deadline, Digest, ResourceBudget};
use cognivium_index_api::memory::index_delta_memory_bytes;
use cognivium_index_api::{
    AnalyzerLimits, AnalyzerRegistry, ArtifactKey, ArtifactManifestSeed, ArtifactStore,
    DeltaOperation, ExternalBuildProjection, ExternalBuildSourceShape, FormatVersion, FullTextMode,
    IndexBuildMode, IndexDelta, IndexDeltaSource, IndexDescriptor, IndexProvider, IndexQuery,
    descriptor_digest,
};
use cognivium_index_artifact_local::LocalArtifactStore;
use cognivium_index_bm25::Bm25IndexProvider;
use cognivium_index_bm25_core::Bm25Config;
use cognivium_index_runtime::IndexMemoryRuntime;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};

use super::*;

fn analyzers() -> Arc<AnalyzerRegistry> {
    let registry = Arc::new(AnalyzerRegistry::default());
    registry
        .register(Arc::new(
            UnicodeAnalyzer::new(
                ProviderId::parse("builtin.analyzer.unicode").unwrap(),
                AnalyzerLimits {
                    max_input_bytes: 1024 * 1024,
                    max_tokens: 100_000,
                    max_term_bytes: 4_096,
                },
            )
            .unwrap(),
        ))
        .unwrap();
    registry
}

fn provider(
    compression: PagedFullTextCompression,
) -> (PagedFullTextIndexProvider, Vec<u8>, IndexDescriptor) {
    let provider = PagedFullTextIndexProvider::new(
        ProviderId::parse("builtin.bm25.paged").unwrap(),
        analyzers(),
        PagedFullTextResources::isolated(128 * 1024 * 1024),
    );
    let config = PagedFullTextConfig {
        bm25: Bm25Config {
            max_documents: 10_000,
            max_positions_per_document: 100_000,
            max_overlay_documents: 1_000,
            max_query_terms: 128,
            ..Bm25Config::default()
        },
        data_page_bytes: 16 * 1024,
        directory_leaf_bytes: 16 * 1024,
        max_document_metadata_bytes: 1024 * 1024,
        compression,
        max_terms: 100_000,
        max_tenants: 10_000,
        max_pages: 100_000,
        max_query_io_bytes: 64 * 1024 * 1024,
        max_query_candidates: 100_000,
        max_apply_io_bytes: 4 * 1024 * 1024,
        max_buffered_build_bytes: 64 * 1024 * 1024,
        ..PagedFullTextConfig::default()
    };
    let normalized = provider
        .normalize_config(&serde_json::to_vec(&config).unwrap())
        .unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claims-fulltext-paged").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: provider.validate(&normalized).unwrap(),
    };
    (provider, normalized, descriptor)
}

fn delta(sequence: u64, tenant: &str, id: &str, text: &str) -> IndexDelta {
    IndexDelta {
        commit_seq: CommitSeq(sequence),
        tenant: TenantId::parse(tenant).unwrap(),
        resource_id: ResourceId::parse(id).unwrap(),
        operation: DeltaOperation::Upsert,
        fields: BTreeMap::new(),
        ordered_fields: BTreeMap::new(),
        text: Some(text.to_owned()),
        vector: None,
        prior_vector_presence: None,
        links: Vec::new(),
        graph: None,
    }
}

fn fixture() -> Vec<IndexDelta> {
    let texts = [
        "rust database database agent",
        "rust agent memory",
        "knowledge database",
        "知识 数据库 agent",
        "fast durable database",
    ];
    let mut output = Vec::new();
    for index in 0..300 {
        output.push(delta(
            index as u64 + 1,
            if index % 7 == 0 {
                "tenant-b"
            } else {
                "tenant-a"
            },
            &format!("doc-{index:04}"),
            texts[index % texts.len()],
        ));
    }
    output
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

fn query(tenant: &str, terms: &[&str], mode: FullTextMode, snapshot: CommitSeq) -> IndexQuery {
    IndexQuery::FullText {
        tenant: TenantId::parse(tenant).unwrap(),
        terms: terms.iter().map(|value| (*value).to_owned()).collect(),
        mode,
        limit: 100,
        snapshot,
    }
}

fn observed(result: &CandidateSet) -> Vec<(String, u32)> {
    result
        .scores
        .iter()
        .map(|value| (value.id.as_str().to_owned(), value.score.to_bits()))
        .collect()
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
            .map(index_delta_memory_bytes)
            .try_fold(0_u64, |total, value| {
                total
                    .checked_add(value?)
                    .ok_or_else(|| cognivium_common::StableError::new("TEST_LIMIT", "bytes"))
            })
            .unwrap();
        let maximum_record_bytes = records
            .iter()
            .map(index_delta_memory_bytes)
            .map(|value| value.unwrap())
            .max()
            .unwrap_or(0);
        let maximum_text_bytes = records
            .iter()
            .map(|delta| delta.text.as_ref().map_or(0_u64, |text| text.len() as u64))
            .max()
            .unwrap_or(0);
        Self {
            shape: ExternalBuildSourceShape {
                snapshot,
                maximum_records: records.len() as u64,
                maximum_input_bytes,
                maximum_record_bytes,
                maximum_text_bytes,
            },
            projection: None,
            records: records.into_iter(),
        }
    }

    fn new_profiled(
        records: Vec<IndexDelta>,
        snapshot: CommitSeq,
        provider: &PagedFullTextIndexProvider,
        descriptor: &IndexDescriptor,
        normalized: &[u8],
    ) -> Self {
        let mut source = Self::new(records.clone(), snapshot);
        let mut profiler = provider
            .create_external_profiler(descriptor, normalized)
            .unwrap()
            .unwrap();
        for delta in &records {
            profiler.observe(delta).unwrap();
        }
        source.projection = Some(profiler.finish(source.shape).unwrap());
        source
    }
}

impl IndexDeltaSource for ExternalSource {
    fn shape(&self) -> ExternalBuildSourceShape {
        self.shape
    }

    fn projection(&self) -> Option<&ExternalBuildProjection> {
        self.projection.as_ref()
    }

    fn next(&mut self) -> cognivium_common::Result<Option<IndexDelta>> {
        Ok(self.records.next())
    }
}

struct Opened {
    _root: tempfile::TempDir,
    store: LocalArtifactStore,
    provider: PagedFullTextIndexProvider,
    normalized: Vec<u8>,
    descriptor: IndexDescriptor,
    manifest: cognivium_index_api::ArtifactManifest,
    before: Vec<Vec<(String, u32)>>,
    index: Box<dyn MutableIndex>,
}

fn publish_and_open(compression: PagedFullTextCompression) -> Opened {
    let (provider, normalized, descriptor) = provider(compression);
    let deltas = fixture();
    let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
    builder.ingest(&deltas).unwrap();
    let mut output = builder.finish().unwrap();
    let snapshot = output.index.watermark().delta_seq;
    let cases = [
        query(
            "tenant-a",
            &["rust", "database"],
            FullTextMode::Any,
            snapshot,
        ),
        query(
            "tenant-a",
            &["rust", "database"],
            FullTextMode::All,
            snapshot,
        ),
        query(
            "tenant-a",
            &["rust", "database"],
            FullTextMode::Phrase,
            snapshot,
        ),
        query("tenant-b", &["agent"], FullTextMode::Any, snapshot),
        query("tenant-a", &["absent"], FullTextMode::Any, snapshot),
    ];
    let before = cases
        .iter()
        .map(|query| observed(&output.index.search(query, &mut budget()).unwrap()))
        .collect::<Vec<_>>();
    let producer = output.artifact_producer.take().unwrap();
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let manifest = store
        .publish_streaming(seed(&descriptor, output.index.watermark()), producer)
        .unwrap();
    let range = store
        .open_range(&manifest.body.seed.key, &manifest.manifest_digest)
        .unwrap();
    let index = provider
        .open_range(descriptor.clone(), &normalized, range)
        .unwrap();
    Opened {
        _root: root,
        store,
        provider,
        normalized,
        descriptor,
        manifest,
        before,
        index,
    }
}

#[test]
fn range_round_trip_is_bit_exact_for_all_modes_codecs_and_tenants() {
    for compression in [
        PagedFullTextCompression::Raw,
        PagedFullTextCompression::AdaptiveLz4Fast,
        PagedFullTextCompression::AdaptiveZstdLevel1,
    ] {
        let opened = publish_and_open(compression);
        let snapshot = opened.index.watermark().delta_seq;
        let cases = [
            query(
                "tenant-a",
                &["rust", "database"],
                FullTextMode::Any,
                snapshot,
            ),
            query(
                "tenant-a",
                &["rust", "database"],
                FullTextMode::All,
                snapshot,
            ),
            query(
                "tenant-a",
                &["rust", "database"],
                FullTextMode::Phrase,
                snapshot,
            ),
            query("tenant-b", &["agent"], FullTextMode::Any, snapshot),
            query("tenant-a", &["absent"], FullTextMode::Any, snapshot),
        ];
        let after = cases
            .iter()
            .map(|query| observed(&opened.index.search(query, &mut budget()).unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(
            opened.before, after,
            "codec {compression:?} changed results"
        );
        opened.index.verify().unwrap();
        let metrics = opened.provider.metrics_snapshot();
        assert!(metrics.directory_reads > 0);
        assert!(metrics.data_reads > 0);
        assert!(metrics.pages_verified > 0);
        assert_eq!(metrics.checksum_failures, 0);
    }
}

#[test]
fn deep_scrub_covers_empty_and_all_codecs() {
    for compression in [
        PagedFullTextCompression::Raw,
        PagedFullTextCompression::AdaptiveLz4Fast,
        PagedFullTextCompression::AdaptiveZstdLevel1,
    ] {
        let opened = publish_and_open(compression);
        let report = opened.index.scrub(&mut budget()).unwrap();
        assert_eq!(
            report.depth,
            cognivium_index_api::IndexIntegrityDepth::FullArtifact
        );
        assert_eq!(report.checked_files, 3);
        assert_eq!(report.checked_entries, fixture().len() as u64);
        assert!(report.checked_pages > 0);
        assert!(report.checked_bytes >= opened.manifest.body.total_bytes);
    }

    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
    builder.ingest(&[]).unwrap();
    let mut output = builder.finish().unwrap();
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let manifest = store
        .publish_streaming(
            seed(&descriptor, output.index.watermark()),
            output.artifact_producer.take().unwrap(),
        )
        .unwrap();
    let range = store
        .open_range(&manifest.body.seed.key, &manifest.manifest_digest)
        .unwrap();
    let index = provider.open_range(descriptor, &normalized, range).unwrap();
    let report = index.scrub(&mut budget()).unwrap();
    assert_eq!(
        report.depth,
        cognivium_index_api::IndexIntegrityDepth::FullArtifact
    );
    assert_eq!(report.checked_files, 3);
    assert_eq!(report.checked_entries, 0);
    assert_eq!(report.checked_pages, 0);
}

#[test]
fn deep_scrub_rejects_semantically_damaged_page() {
    let opened = publish_and_open(PagedFullTextCompression::Raw);
    let eager = opened
        .store
        .open(
            &opened.manifest.body.seed.key,
            &opened.manifest.manifest_digest,
        )
        .unwrap();
    let mut files = eager.files;
    files.get_mut(DATA_FILE).unwrap()[230] ^= 0x80;
    let mut descriptor = opened.descriptor.clone();
    descriptor.generation = Generation(77);
    let manifest = opened
        .store
        .publish(seed(&descriptor, opened.index.watermark()), files)
        .unwrap();
    let range = opened
        .store
        .open_range(&manifest.body.seed.key, &manifest.manifest_digest)
        .unwrap();
    let damaged = opened
        .provider
        .open_range(descriptor, &opened.normalized, range)
        .unwrap();
    assert_eq!(
        damaged.scrub(&mut budget()).unwrap_err().code,
        "PAGED_FULLTEXT_CORRUPT"
    );
}

#[test]
fn deep_scrub_budget_failure_releases_memory() {
    let opened = publish_and_open(PagedFullTextCompression::Raw);
    let mut exhausted =
        ResourceBudget::new(usize::MAX, 0, Deadline::after(Duration::from_secs(10)));
    assert_eq!(
        opened.index.scrub(&mut exhausted).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(
        opened
            .provider
            .resources
            .query_memory
            .snapshot()
            .memory
            .used,
        0
    );
}

#[test]
fn external_build_publishes_reopens_and_matches_buffered_bits_for_all_codecs() {
    let deltas = fixture();
    let snapshot = deltas.last().unwrap().commit_seq;
    for compression in [
        PagedFullTextCompression::Raw,
        PagedFullTextCompression::AdaptiveLz4Fast,
        PagedFullTextCompression::AdaptiveZstdLevel1,
    ] {
        let oracle = publish_and_open(compression);
        let (provider, normalized, mut descriptor) = provider(compression);
        descriptor.generation = Generation(20 + compression as u64);
        assert_eq!(provider.build_mode(), IndexBuildMode::External);
        let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let store = LocalArtifactStore::open(root.path()).unwrap();
        let runtime = IndexMemoryRuntime::isolated(1024 * 1024 * 1024);
        let watermark = IndexWatermark {
            base_seq: snapshot,
            delta_seq: snapshot,
            schema_generation: Generation(0),
            policy_generation: Generation(0),
        };
        let mut source = ExternalSource::new_profiled(
            deltas.clone(),
            snapshot,
            &provider,
            &descriptor,
            &normalized,
        );
        let conservative = provider
            .external_build_plan(&descriptor, &normalized, source.shape())
            .unwrap();
        let profiled = provider
            .external_build_plan_with_projection(
                &descriptor,
                &normalized,
                source.shape(),
                source.projection(),
            )
            .unwrap();
        assert!(profiled.maximum_workspace_bytes < conservative.maximum_workspace_bytes);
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
        assert_eq!(
            published.workspace.scratch_remove_calls,
            published.workspace.scratch_write_calls
        );
        let external_files = store
            .open(
                &published.manifest.body.seed.key,
                &published.manifest.manifest_digest,
            )
            .unwrap()
            .files;
        let oracle_files = oracle
            .store
            .open(
                &oracle.manifest.body.seed.key,
                &oracle.manifest.manifest_digest,
            )
            .unwrap()
            .files;
        assert_eq!(
            external_files, oracle_files,
            "external artifact bytes changed"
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
        let cases = [
            query(
                "tenant-a",
                &["rust", "database"],
                FullTextMode::Any,
                snapshot,
            ),
            query(
                "tenant-a",
                &["rust", "database"],
                FullTextMode::All,
                snapshot,
            ),
            query(
                "tenant-a",
                &["rust", "database"],
                FullTextMode::Phrase,
                snapshot,
            ),
            query("tenant-b", &["agent"], FullTextMode::Any, snapshot),
            query("tenant-a", &["absent"], FullTextMode::Any, snapshot),
        ];
        let actual = cases
            .iter()
            .map(|query| observed(&index.search(query, &mut budget()).unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(actual, oracle.before, "external codec {compression:?}");
        assert_eq!(runtime.snapshot().external_build_admissions, 1);
        assert_eq!(runtime.snapshot().contract_violations, 0);
    }
}

#[test]
fn external_distinct_projection_tightens_repeated_multilingual_shape() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let records = (0..200_u64)
        .map(|ordinal| {
            delta(
                ordinal + 1,
                "tenant-a",
                &format!("long-{ordinal:04}"),
                &("知识数据库系统 证据链 Agent-Reasoning İSTANBUL_42 ".repeat(32)
                    + &format!("文档{ordinal:08}")),
            )
        })
        .collect::<Vec<_>>();
    let source =
        ExternalSource::new_profiled(records, CommitSeq(200), &provider, &descriptor, &normalized);
    let conservative = provider
        .external_build_plan(&descriptor, &normalized, source.shape())
        .unwrap();
    let selected = provider
        .external_build_plan_with_projection(
            &descriptor,
            &normalized,
            source.shape(),
            source.projection(),
        )
        .unwrap();

    assert!(
        source.projection().unwrap().maximum_primary_records < source.shape().maximum_records * 100
    );
    assert!(selected.maximum_workspace_bytes < conservative.maximum_workspace_bytes);
}

#[test]
fn external_projection_shapes_low_output_run_memory_without_run_regression() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let records = (0..1_000_u64)
        .map(|ordinal| {
            let mut value = delta(
                ordinal + 1,
                "tenant-a",
                &format!("low-output-{ordinal:04}"),
                "",
            );
            value.text = None;
            value.operation = if ordinal % 2 == 0 {
                DeltaOperation::Delete
            } else {
                DeltaOperation::Noop
            };
            value
        })
        .collect::<Vec<_>>();
    let source = ExternalSource::new_profiled(
        records,
        CommitSeq(1_000),
        &provider,
        &descriptor,
        &normalized,
    );
    let conservative = provider
        .external_build_plan(&descriptor, &normalized, source.shape())
        .unwrap();
    let selected = provider
        .external_build_plan_with_projection(
            &descriptor,
            &normalized,
            source.shape(),
            source.projection(),
        )
        .unwrap();

    assert!(selected.run_memory_bytes < conservative.run_memory_bytes);
    assert!(selected.maximum_runs <= conservative.maximum_runs);
    assert!(selected.maximum_merge_passes <= conservative.maximum_merge_passes);
    assert!(selected.maximum_workspace_bytes < conservative.maximum_workspace_bytes);
}

#[test]
fn empty_external_build_has_zero_logical_runs_and_three_reopenable_files() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
    let watermark = IndexWatermark {
        base_seq: CommitSeq(0),
        delta_seq: CommitSeq(0),
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let mut source = ExternalSource::new(Vec::new(), CommitSeq(0));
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
    assert_eq!(published.output.receipt.source_records, 0);
    assert_eq!(published.output.receipt.output_records, 0);
    assert_eq!(published.output.receipt.spill_runs, 0);
    assert_eq!(published.output.receipt.merge_passes, 0);
    assert_eq!(published.manifest.body.files.len(), 3);
    assert_eq!(
        published.workspace.scratch_remove_calls,
        published.workspace.scratch_write_calls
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
    assert!(
        index
            .search(
                &query("tenant-a", &["missing"], FullTextMode::Any, CommitSeq(0)),
                &mut budget(),
            )
            .unwrap()
            .ids
            .is_empty()
    );
}

#[test]
fn external_build_rejects_duplicate_projection_without_publication() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
    let records = vec![
        delta(1, "tenant-a", "duplicate", "first"),
        delta(2, "tenant-a", "duplicate", "second"),
    ];
    let mut source = ExternalSource::new(records, CommitSeq(2));
    let watermark = IndexWatermark {
        base_seq: CommitSeq(2),
        delta_seq: CommitSeq(2),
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
            &mut source,
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_FULLTEXT_EXTERNAL_CORRUPT");
    assert!(
        !store
            .contains(&ArtifactKey {
                index_id: descriptor.id,
                generation: descriptor.generation,
            })
            .unwrap()
    );
}

#[test]
fn external_builder_revalidates_frozen_plan_before_source_io() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let records = vec![delta(1, "tenant-a", "doc", "bounded text")];
    let mut source = ExternalSource::new(records, CommitSeq(1));
    let shape = source.shape();
    let mut plan = provider
        .external_build_plan(&descriptor, &normalized, shape)
        .unwrap();
    plan.run_memory_bytes += 1;
    let builder = provider
        .create_external(descriptor.clone(), &normalized, plan)
        .unwrap();
    let watermark = IndexWatermark {
        base_seq: CommitSeq(1),
        delta_seq: CommitSeq(1),
        schema_generation: Generation(0),
        policy_generation: Generation(0),
    };
    let error = store
        .publish_external(seed(&descriptor, watermark), &mut source, plan, builder)
        .unwrap_err();
    assert_eq!(error.code, "PAGED_FULLTEXT_EXTERNAL_CONTRACT");
    assert_eq!(source.records.len(), 1);
    assert!(
        !store
            .contains(&ArtifactKey {
                index_id: descriptor.id,
                generation: descriptor.generation,
            })
            .unwrap()
    );
}

#[test]
fn profiled_external_build_rejects_source_digest_change_without_publication() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
    let original = vec![delta(1, "tenant-a", "doc", "alpha token")];
    let profiled =
        ExternalSource::new_profiled(original, CommitSeq(1), &provider, &descriptor, &normalized);
    let changed = vec![delta(1, "tenant-a", "doc", "bravo token")];
    let mut source = ExternalSource::new(changed, CommitSeq(1));
    assert_eq!(source.shape, profiled.shape);
    source.projection = profiled.projection;
    let watermark = IndexWatermark {
        base_seq: CommitSeq(1),
        delta_seq: CommitSeq(1),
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
            &mut source,
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_FULLTEXT_EXTERNAL_CONTRACT");
    assert!(
        !store
            .contains(&ArtifactKey {
                index_id: descriptor.id,
                generation: descriptor.generation,
            })
            .unwrap()
    );
}

#[test]
fn profiled_external_build_rejects_directory_projection_underreport_without_publication() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
    let records = vec![delta(1, "tenant-a", "doc", "alpha beta alpha")];
    let mut source =
        ExternalSource::new_profiled(records, CommitSeq(1), &provider, &descriptor, &normalized);
    let projection = source.projection.as_mut().unwrap();
    projection.maximum_auxiliary_records = 1;
    projection.maximum_auxiliary_payload_bytes = projection.maximum_auxiliary_record_bytes;
    let watermark = IndexWatermark {
        base_seq: CommitSeq(1),
        delta_seq: CommitSeq(1),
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
            &mut source,
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_FULLTEXT_EXTERNAL_CONTRACT");
    assert!(
        !store
            .contains(&ArtifactKey {
                index_id: descriptor.id,
                generation: descriptor.generation,
            })
            .unwrap()
    );
}

#[test]
fn profiled_external_binding_rejects_before_source_consumption() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let runtime = IndexMemoryRuntime::isolated(512 * 1024 * 1024);
    let records = vec![delta(1, "tenant-a", "doc", "alpha token")];
    let mut source =
        ExternalSource::new_profiled(records, CommitSeq(1), &provider, &descriptor, &normalized);
    source.projection.as_mut().unwrap().provider = ProviderId::parse("wrong.provider").unwrap();
    let watermark = IndexWatermark {
        base_seq: CommitSeq(1),
        delta_seq: CommitSeq(1),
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
            &mut source,
        )
        .unwrap_err();
    assert_eq!(error.code, "INDEX_EXTERNAL_BUILD_BINDING");
    assert_eq!(source.records.len(), 1);
    assert!(
        !store
            .contains(&ArtifactKey {
                index_id: descriptor.id,
                generation: descriptor.generation,
            })
            .unwrap()
    );
}

#[test]
fn eager_and_paged_providers_return_identical_score_bits() {
    let opened = publish_and_open(PagedFullTextCompression::Raw);
    let registry = analyzers();
    let eager = Bm25IndexProvider::new(ProviderId::parse("builtin.bm25").unwrap(), registry);
    let normalized = eager.normalize_config(b"{}").unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claims-fulltext-eager-oracle").unwrap(),
        provider: eager.provider_id(),
        domain: Domain::Claim,
        capabilities: eager.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: eager.validate(&normalized).unwrap(),
    };
    let mut builder = eager.create(descriptor, &normalized).unwrap();
    builder.ingest(&fixture()).unwrap();
    let eager = builder.finish().unwrap().index;
    let snapshot = eager.watermark().delta_seq;
    for (tenant, terms, mode) in [
        ("tenant-a", &["rust", "database"][..], FullTextMode::Any),
        ("tenant-a", &["rust", "database"][..], FullTextMode::All),
        ("tenant-a", &["rust", "database"][..], FullTextMode::Phrase),
        ("tenant-b", &["知识"][..], FullTextMode::Any),
    ] {
        let eager_result = eager
            .search(&query(tenant, terms, mode, snapshot), &mut budget())
            .unwrap();
        let paged_result = opened
            .index
            .search(&query(tenant, terms, mode, snapshot), &mut budget())
            .unwrap();
        assert_eq!(observed(&eager_result), observed(&paged_result));
    }
}

#[test]
fn posting_header_and_payload_use_one_coalesced_range_read() {
    let opened = publish_and_open(PagedFullTextCompression::Raw);
    let before = opened.provider.metrics_snapshot();
    opened
        .index
        .search(
            &query(
                "tenant-a",
                &["database"],
                FullTextMode::Any,
                opened.index.watermark().delta_seq,
            ),
            &mut budget(),
        )
        .unwrap();
    let after = opened.provider.metrics_snapshot();
    assert_eq!(after.data_reads - before.data_reads, 1);
    assert!(after.data_bytes > before.data_bytes);
}

#[test]
fn overlay_replace_delete_insert_and_noop_are_exact_and_transactional() {
    let opened = publish_and_open(PagedFullTextCompression::Raw);
    let base = opened.index.watermark().delta_seq.0;
    let mut delete = delta(base + 1, "tenant-a", "doc-0001", "");
    delete.operation = DeltaOperation::Delete;
    opened
        .index
        .apply(&[
            delete,
            delta(base + 2, "tenant-a", "doc-new", "rust database"),
            delta(base + 3, "tenant-a", "doc-0002", "agent only"),
        ])
        .unwrap();
    let snapshot = opened.index.watermark().delta_seq;
    let result = opened
        .index
        .search(
            &query(
                "tenant-a",
                &["rust", "database"],
                FullTextMode::All,
                snapshot,
            ),
            &mut budget(),
        )
        .unwrap();
    assert!(result.ids.contains(&ResourceId::parse("doc-new").unwrap()));
    assert!(!result.ids.contains(&ResourceId::parse("doc-0001").unwrap()));
    assert!(!result.ids.contains(&ResourceId::parse("doc-0002").unwrap()));
    let entries = opened.index.statistics().unwrap().entries;

    let mut noop = delta(base + 4, "tenant-a", "noop", "");
    noop.operation = DeltaOperation::Noop;
    opened.index.apply(&[noop]).unwrap();
    assert_eq!(opened.index.statistics().unwrap().entries, entries);
    assert_eq!(opened.index.watermark().delta_seq, CommitSeq(base + 4));

    let mut regression = delta(base + 3, "tenant-a", "late", "rust");
    regression.operation = DeltaOperation::Delete;
    assert_eq!(
        opened.index.apply(&[regression]).unwrap_err().code,
        "WATERMARK_REGRESSION"
    );
    assert_eq!(opened.index.watermark().delta_seq, CommitSeq(base + 4));
}

#[test]
fn valid_manifest_with_damaged_page_is_rejected_on_access() {
    let opened = publish_and_open(PagedFullTextCompression::Raw);
    let eager = opened
        .store
        .open(
            &opened.manifest.body.seed.key,
            &opened.manifest.manifest_digest,
        )
        .unwrap();
    let mut files = eager.files;
    let data = files.get_mut(DATA_FILE).unwrap();
    data[230] ^= 0x80;
    let mut descriptor = opened.descriptor.clone();
    descriptor.generation = Generation(2);
    let manifest = opened
        .store
        .publish(seed(&descriptor, opened.index.watermark()), files)
        .unwrap();
    let range = opened
        .store
        .open_range(&manifest.body.seed.key, &manifest.manifest_digest)
        .unwrap();
    let damaged = opened
        .provider
        .open_range(descriptor, &opened.normalized, range)
        .unwrap();
    let error = damaged
        .search(
            &query(
                "tenant-a",
                &["agent"],
                FullTextMode::Any,
                damaged.watermark().delta_seq,
            ),
            &mut budget(),
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_FULLTEXT_CORRUPT");
}

#[test]
fn memory_runtime_contract_and_query_budget_fail_closed() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let deltas = fixture();
    let runtime = IndexMemoryRuntime::isolated(1024 * 1024 * 1024);
    let output = runtime
        .build(&provider, descriptor.clone(), &normalized, &deltas)
        .unwrap();
    assert_eq!(runtime.snapshot().contract_violations, 0);
    assert!(output.has_artifacts());
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let published = output
        .publish(
            &store,
            seed(
                &descriptor,
                IndexWatermark {
                    base_seq: deltas.last().unwrap().commit_seq,
                    delta_seq: deltas.last().unwrap().commit_seq,
                    schema_generation: Generation(0),
                    policy_generation: Generation(0),
                },
            ),
        )
        .unwrap();
    let artifact = store
        .open_range(
            &published.manifest.body.seed.key,
            &published.manifest.manifest_digest,
        )
        .unwrap();
    let governed = runtime
        .open_range(&provider, descriptor, &normalized, artifact)
        .unwrap();
    governed
        .apply(&[delta(301, "tenant-a", "governed-new", "rust database")])
        .unwrap();
    assert_eq!(runtime.snapshot().contract_violations, 0);
    assert_eq!(runtime.snapshot().apply_admissions, 1);

    let opened = publish_and_open(PagedFullTextCompression::Raw);
    let mut tiny = ResourceBudget::new(1, 1, Deadline::after(Duration::from_secs(1)));
    assert_eq!(
        opened
            .index
            .search(
                &query(
                    "tenant-a",
                    &["database"],
                    FullTextMode::Any,
                    opened.index.watermark().delta_seq,
                ),
                &mut tiny,
            )
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
}

#[test]
fn config_is_canonical_strict_and_bound_to_analyzer() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    assert_eq!(provider.normalize_config(&normalized).unwrap(), normalized);
    assert_eq!(
        provider.validate(&normalized).unwrap(),
        descriptor.config_digest
    );
    assert!(provider.normalize_config(br#"{"unknown":1}"#).is_err());
    assert!(
        provider
            .normalize_config(br#"{"data_page_bytes":1}"#)
            .is_err()
    );
    let digest = Digest::blake3(&normalized);
    assert_eq!(digest, descriptor.config_digest);
}

#[test]
fn empty_generation_publishes_reopens_and_returns_no_candidates() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let builder = provider.create(descriptor.clone(), &normalized).unwrap();
    let mut output = builder.finish().unwrap();
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let manifest = store
        .publish_streaming(
            seed(&descriptor, output.index.watermark()),
            output.artifact_producer.take().unwrap(),
        )
        .unwrap();
    let artifact = store
        .open_range(&manifest.body.seed.key, &manifest.manifest_digest)
        .unwrap();
    let index = provider
        .open_range(descriptor, &normalized, artifact)
        .unwrap();
    let result = index
        .search(
            &query("tenant-a", &["missing"], FullTextMode::Any, CommitSeq(0)),
            &mut budget(),
        )
        .unwrap();
    assert!(result.ids.is_empty());
}

#[test]
fn eager_bm25_diverse_chinese_build_is_governed_and_planning_is_pre_admitted() {
    use cognivium_common::{Result, SharedMemoryBudget};
    use cognivium_index_api::memory::IndexMemoryEstimate;
    use cognivium_index_api::{AnalyzedToken, Analyzer, AnalyzerOutputShape};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct ShapeProbe {
        inner: UnicodeAnalyzer,
        scans: Arc<AtomicUsize>,
    }
    impl Analyzer for ShapeProbe {
        fn analyzer_id(&self) -> ProviderId {
            self.inner.analyzer_id()
        }
        fn version(&self) -> FormatVersion {
            self.inner.version()
        }
        fn config_digest(&self) -> Digest {
            self.inner.config_digest()
        }
        fn analyze(&self, text: &str) -> Result<Vec<AnalyzedToken>> {
            self.inner.analyze(text)
        }
        fn analyze_memory(&self, text: &str) -> Result<IndexMemoryEstimate> {
            self.inner.analyze_memory(text)
        }
        fn analyze_output_shape(&self, text: &str) -> Result<AnalyzerOutputShape> {
            self.scans.fetch_add(1, Ordering::SeqCst);
            self.inner.analyze_output_shape(text)
        }
        fn output_shape_memory_bound(&self) -> Result<IndexMemoryEstimate> {
            self.inner.output_shape_memory_bound()
        }
    }
    let registry = Arc::new(AnalyzerRegistry::default());
    let scans = Arc::new(AtomicUsize::new(0));
    registry
        .register(Arc::new(ShapeProbe {
            inner: UnicodeAnalyzer::standard(
                ProviderId::parse("builtin.analyzer.unicode").unwrap(),
            )
            .unwrap(),
            scans: scans.clone(),
        }))
        .unwrap();
    let eager = Bm25IndexProvider::new(ProviderId::parse("builtin.bm25").unwrap(), registry);
    let normalized = eager.normalize_config(b"{}").unwrap();
    let (_, _, mut descriptor) = provider(PagedFullTextCompression::Raw);
    descriptor.provider = eager.provider_id();
    descriptor.capabilities = eager.capabilities();
    descriptor.config_digest = eager.validate(&normalized).unwrap();
    let text: String = (0..288)
        .map(|i| char::from_u32(0x4e00 + i).unwrap())
        .collect();
    let values = [delta(1, "tenant-a", "distinct", &text)];
    let memory = SharedMemoryBudget::new(16 * 1024 * 1024);
    let runtime = IndexMemoryRuntime::new(memory.clone());
    let planning = eager
        .build_planning_memory(&descriptor, &normalized, &values)
        .unwrap()
        .unwrap();
    let charge = usize::try_from(planning.with_owner_overhead().unwrap().peak_bytes).unwrap();
    let pressure = memory.reserve(memory.usage().limit - charge + 1).unwrap();
    assert_eq!(
        runtime
            .build(&eager, descriptor.clone(), &normalized, &values)
            .unwrap_err()
            .code,
        "INDEX_MEMORY"
    );
    assert_eq!(scans.load(Ordering::SeqCst), 0);
    drop(pressure);
    let result = runtime
        .build(&eager, descriptor, &normalized, &values)
        .unwrap();
    assert!(scans.load(Ordering::SeqCst) > 0);
    assert!(result.has_artifacts());
    drop(result);
    assert_eq!(memory.usage().used, 0);
}

mod posting_streaming;
