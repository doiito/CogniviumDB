use super::*;

#[test]
fn streaming_query_posting_admission_rejects_before_data_reads_and_releases_scratch() {
    let mut opened = publish_and_open(PagedFullTextCompression::Raw);
    let config = serde_json::from_slice::<PagedFullTextConfig>(&opened.normalized).unwrap();
    let scratch = memory::query_scratch(&config, 1).unwrap();
    opened.provider.resources.query_memory = PagedFullTextQueryMemory::isolated(scratch + 1);
    let range = opened
        .store
        .open_range(
            &opened.manifest.body.seed.key,
            &opened.manifest.manifest_digest,
        )
        .unwrap();
    let index = opened
        .provider
        .open_range(opened.descriptor, &opened.normalized, range)
        .unwrap();
    let before = opened.provider.metrics_snapshot();
    let error = index
        .search(
            &query(
                "tenant-a",
                &["database"],
                FullTextMode::Any,
                index.watermark().delta_seq,
            ),
            &mut budget(),
        )
        .unwrap_err();
    assert_eq!(error.code, "INDEX_QUERY_MEMORY");
    assert_eq!(
        opened.provider.metrics_snapshot().data_reads,
        before.data_reads
    );
    assert_eq!(
        opened.provider.metrics_snapshot().documents_examined,
        before.documents_examined
    );
    let memory = opened.provider.resources.query_memory.snapshot();
    assert_eq!(memory.memory.used, 0);
    assert_eq!(memory.rejections, 1);
}

fn eager_index(deltas: &[IndexDelta]) -> Box<dyn MutableIndex> {
    let provider = Bm25IndexProvider::new(ProviderId::parse("builtin.bm25").unwrap(), analyzers());
    let normalized = provider.normalize_config(b"{}").unwrap();
    let descriptor = IndexDescriptor {
        id: IndexId::parse("streaming-eager-oracle").unwrap(),
        provider: provider.provider_id(),
        domain: Domain::Claim,
        capabilities: provider.capabilities(),
        format: FormatVersion { major: 1, minor: 0 },
        generation: Generation(1),
        config_digest: provider.validate(&normalized).unwrap(),
    };
    let mut builder = provider.create(descriptor, &normalized).unwrap();
    builder.ingest(deltas).unwrap();
    builder.finish().unwrap().index
}

#[test]
fn streaming_queries_match_eager_bits_for_repeated_chinese_overlay_and_all_codecs() {
    let deltas = (0..288)
        .map(|ordinal| {
            delta(
                ordinal + 1,
                if ordinal % 7 == 0 {
                    "tenant-b"
                } else {
                    "tenant-a"
                },
                &format!("doc-{ordinal:06}-{}", "x".repeat(224)),
                "知识管理",
            )
        })
        .collect::<Vec<_>>();
    for compression in [
        PagedFullTextCompression::Raw,
        PagedFullTextCompression::AdaptiveLz4Fast,
        PagedFullTextCompression::AdaptiveZstdLevel1,
    ] {
        let (provider, normalized, descriptor) = provider(compression);
        let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
        builder.ingest(&deltas).unwrap();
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
        let paged = provider.open_range(descriptor, &normalized, range).unwrap();
        let eager = eager_index(&deltas);
        for with_overlay in [false, true] {
            if with_overlay {
                let mut deletion = deltas[1].clone();
                deletion.commit_seq = CommitSeq(289);
                deletion.operation = DeltaOperation::Delete;
                let mut replacement = deltas[2].clone();
                replacement.commit_seq = CommitSeq(290);
                replacement.text = Some("知识".to_owned());
                let changes = [
                    deletion,
                    replacement,
                    delta(291, "tenant-a", "new-document", "知识管理 知识管理"),
                ];
                paged.apply(&changes).unwrap();
                eager.apply(&changes).unwrap();
                output.index.apply(&changes).unwrap();
            }
            for tenant in ["tenant-a", "tenant-b", "absent-tenant"] {
                for mode in [FullTextMode::Any, FullTextMode::All, FullTextMode::Phrase] {
                    for terms in [["知", "识"], ["知识", "管理"], ["知", "知"]] {
                        let query = query(tenant, &terms, mode, paged.watermark().delta_seq);
                        let expected = eager.search(&query, &mut budget()).unwrap();
                        let actual = paged.search(&query, &mut budget()).unwrap();
                        let memory = output.index.search(&query, &mut budget()).unwrap();
                        assert_eq!(observed(&actual), observed(&expected));
                        assert_eq!(observed(&memory), observed(&expected));
                        if tenant != "absent-tenant" && terms == ["知", "识"] {
                            assert!(!actual.ids.is_empty());
                        }
                    }
                }
            }
            assert_eq!(provider.resources.query_memory.snapshot().memory.used, 0);
        }
    }
}

#[test]
fn bounded_ranking_charges_every_candidate_before_phrase_filtering() {
    let deltas = (0..37)
        .map(|i| {
            let text = if i == 11 || i == 35 {
                "alpha beta"
            } else {
                "beta alpha"
            };
            delta(i + 1, "tenant-a", &format!("doc-{i:02}"), text)
        })
        .collect::<Vec<_>>();
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
    builder.ingest(&deltas).unwrap();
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
    let paged = provider.open_range(descriptor, &normalized, range).unwrap();
    let eager = eager_index(&deltas);
    for mode in [FullTextMode::Any, FullTextMode::All, FullTextMode::Phrase] {
        let request = IndexQuery::FullText {
            tenant: TenantId::parse("tenant-a").unwrap(),
            terms: vec!["alpha".into(), "beta".into()],
            mode,
            limit: 3,
            snapshot: paged.watermark().delta_seq,
        };
        let expected = eager.search(&request, &mut budget()).unwrap();
        let mut short = ResourceBudget::new(36, 1 << 26, Deadline::after(Duration::from_secs(10)));
        let error = paged.search(&request, &mut short).unwrap_err();
        assert_eq!(error.code, "BUDGET_EXCEEDED");
        assert_eq!(provider.query_memory_snapshot().memory.used, 0);
        let mut exact = ResourceBudget::new(37, 1 << 26, Deadline::after(Duration::from_secs(10)));
        let actual = paged.search(&request, &mut exact).unwrap();
        assert_eq!(observed(&actual), observed(&expected));
        assert_eq!(exact.remaining_candidates(), 0);
        assert_eq!(provider.query_memory_snapshot().memory.used, 0);
        if mode == FullTextMode::Phrase {
            assert_eq!(actual.scores.len(), 2);
            assert_eq!(actual.scores[0].id.as_str(), "doc-11");
            assert_eq!(actual.scores[1].id.as_str(), "doc-35");
        } else {
            assert_eq!(actual.scores.len(), 3);
            assert_eq!(actual.scores[0].id.as_str(), "doc-00");
        }
    }
}

#[test]
fn streaming_query_keeps_late_corruption_and_budget_errors_ahead_of_future_source_commit() {
    let (provider, normalized, descriptor) = provider(PagedFullTextCompression::Raw);
    let deltas = (0..1_200)
        .map(|ordinal| {
            delta(
                ordinal + 1,
                "tenant-a",
                &format!("doc-{ordinal:06}-{}", "x".repeat(224)),
                "database",
            )
        })
        .collect::<Vec<_>>();
    let mut builder = provider.create(descriptor.clone(), &normalized).unwrap();
    builder.ingest(&deltas).unwrap();
    let mut output = builder.finish().unwrap();
    let root = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
    let store = LocalArtifactStore::open(root.path()).unwrap();
    let mut watermark = output.index.watermark();
    watermark.base_seq = CommitSeq(1);
    watermark.delta_seq = CommitSeq(1);
    let manifest = store
        .publish_streaming(
            seed(&descriptor, watermark),
            output.artifact_producer.take().unwrap(),
        )
        .unwrap();
    let range = store
        .open_range(&manifest.body.seed.key, &manifest.manifest_digest)
        .unwrap();
    let config = serde_json::from_slice::<PagedFullTextConfig>(&normalized).unwrap();
    let directory =
        DirectoryIndex::open(range.files[DIRECTORY_FILE].source.clone(), &config).unwrap();
    let mut caller = budget();
    let entry = directory
        .lookup(
            &EntryKey::term("tenant-a", "database"),
            &mut ReadBudget::new(&mut caller, u64::MAX),
            &provider.resources.metrics,
        )
        .unwrap()
        .unwrap();
    assert!(entry.page_count > 1);
    assert!(entry.data_end - entry.data_start > 256 * 1024);
    let valid = provider
        .open_range(descriptor.clone(), &normalized, range)
        .unwrap();
    let request = query("tenant-a", &["database"], FullTextMode::Any, CommitSeq(1));
    let error = valid.search(&request, &mut budget()).unwrap_err();
    assert!(error.message.contains("source commit"));
    assert_eq!(provider.resources.query_memory.snapshot().memory.used, 0);
    let before = provider.metrics_snapshot();
    let mut capped = ResourceBudget::new(
        1_000_000,
        300 * 1024,
        Deadline::after(Duration::from_secs(10)),
    );
    assert_eq!(
        valid.search(&request, &mut capped).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert!(provider.metrics_snapshot().documents_examined > before.documents_examined);
    assert_eq!(provider.resources.query_memory.snapshot().memory.used, 0);

    let mut files = store
        .open(&manifest.body.seed.key, &manifest.manifest_digest)
        .unwrap()
        .files;
    files.get_mut(DATA_FILE).unwrap()[entry.data_end as usize - 1] ^= 0x80;
    let mut descriptor = descriptor;
    descriptor.generation = Generation(2);
    let manifest = store.publish(seed(&descriptor, watermark), files).unwrap();
    let range = store
        .open_range(&manifest.body.seed.key, &manifest.manifest_digest)
        .unwrap();
    let damaged = provider.open_range(descriptor, &normalized, range).unwrap();
    let error = damaged.search(&request, &mut budget()).unwrap_err();
    assert_eq!(error.code, "PAGED_FULLTEXT_CORRUPT");
    assert!(error.message.contains("checksum"));
    assert_eq!(provider.resources.query_memory.snapshot().memory.used, 0);
}
