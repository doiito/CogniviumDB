//! A bounded, CPU-only probe of the existing buffered provider's own admission
//! plan. This is not an alternate way to build or publish an index.
use super::corpus;
use cognivium_analyzer_unicode::UnicodeAnalyzer;
use cognivium_index_api::{
    AnalyzerRegistry, DeltaOperation, FormatVersion, IndexDelta, IndexDescriptor, IndexProvider,
    memory::index_deltas_memory_bytes,
};
use cognivium_index_bm25::Bm25IndexProvider;
use cognivium_types::{CommitSeq, Domain, Generation, IndexId, ProviderId, ResourceId, TenantId};
use std::{collections::BTreeMap, sync::Arc};

#[test]
#[ignore = "explicit 100k CPU-only BM25 admission study"]
fn buffered_bm25_plan_on_chinese_corpus() {
    let analyzers = Arc::new(AnalyzerRegistry::default());
    analyzers
        .register(Arc::new(
            UnicodeAnalyzer::standard(ProviderId::parse("builtin.analyzer.unicode").unwrap())
                .unwrap(),
        ))
        .unwrap();
    let provider = Bm25IndexProvider::new(ProviderId::parse("builtin.bm25").unwrap(), analyzers);
    let config = provider.normalize_config(b"{}").unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("claim-fulltext").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: provider.validate(&config).unwrap(),
    };
    let dir = tempfile::tempdir().unwrap();
    let limit = cogniviumdb::DatabaseConfig::new(dir.path())
        .resources
        .index_provider_memory_hard_bytes;
    let mut source = blake3::Hasher::new();
    let mut rows = Vec::with_capacity(100_000);
    for i in 0..100_000 {
        let doc = corpus::document(i);
        source.update(&(doc.len() as u64).to_le_bytes());
        source.update(doc.as_bytes());
        // Fixed 36-byte suffix matches the production UUIDv7 string width.
        rows.push(IndexDelta {
            commit_seq: CommitSeq(1),
            tenant: TenantId::parse("tenant-a").unwrap(),
            resource_id: ResourceId::parse(format!("cv:tenant-a:claim:{i:036}")).unwrap(),
            operation: DeltaOperation::Upsert,
            fields: BTreeMap::new(),
            ordered_fields: BTreeMap::new(),
            text: Some(format!("source-zh-{i} 描述 zh-{i} {doc}")),
            vector: None,
            prior_vector_presence: None,
            links: Vec::new(),
            graph: None,
        });
        if matches!(rows.len(), 256 | 10_000 | 100_000) {
            let plan = provider
                .build_memory(&descriptor, &config, &rows)
                .unwrap()
                .with_owner_overhead()
                .unwrap();
            let input = index_deltas_memory_bytes(&rows).unwrap();
            eprintln!(
                "bm25_plan rows={} source={} input={input} retained={} peak={} limit={limit}",
                rows.len(),
                source.finalize().to_hex(),
                plan.retained_bytes,
                plan.peak_bytes
            );
            assert!(plan.peak_bytes >= plan.retained_bytes);
        }
    }
}
