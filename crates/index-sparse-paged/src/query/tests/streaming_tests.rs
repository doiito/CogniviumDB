use super::*;
use crate::BufferedSparseArtifact;
use crate::posting_page::{
    decode_posting_page, encode_posting_page, posting_page_chain_crc, posting_page_total_bytes,
};

fn artifact(documents: &[SparseDocument]) -> BufferedSparseArtifact {
    build_buffered_sparse_artifact(
        &identity(),
        Digest::blake3(b"config"),
        CommitSeq(10),
        documents,
        build_limits(),
    )
    .unwrap()
}

fn sources(artifact: &BufferedSparseArtifact, postings: Vec<u8>) -> SparseArtifactSources {
    let mut posting_file = range_file(artifact.postings.clone());
    // Keep the bound metadata while injecting physical source corruption, as a
    // real file can change after publication. Open does not scan posting data.
    posting_file.source = Arc::new(Bytes {
        bytes: postings,
        reads: AtomicU64::new(0),
    });
    SparseArtifactSources {
        meta: range_file(artifact.meta.clone()),
        terms: range_file(artifact.term_directory.clone()),
        postings: posting_file,
        documents: range_file(artifact.documents.clone()),
    }
}

fn open(sources: SparseArtifactSources, memory: &PagedSparseQueryMemory) -> PagedSparseBase {
    PagedSparseBase::open(
        sources,
        &identity(),
        &Digest::blake3(b"config"),
        CommitSeq(10),
        query_limits(),
        memory.clone(),
        &mut budget(100),
    )
    .unwrap()
}

fn resident(documents: Vec<SparseDocument>, watermark: CommitSeq) -> ResidentSparseIndex {
    let limits = SparseIndexLimits {
        maximum_documents: 100,
        maximum_entries_per_document: 32,
        maximum_total_entries: 1_000,
        maximum_query_non_zero: 32,
        maximum_result_limit: 100,
    };
    let table = WeightedPostingTable::build(identity(), watermark, limits, documents).unwrap();
    ResidentSparseIndex::open(Arc::new(table), limits).unwrap()
}

#[test]
fn streaming_query_preserves_f64_bits_tenants_and_overlay() {
    let tiny = f32::EPSILON * 0.5;
    let documents = vec![
        document("a", "doc-0", &[(1, 1.0), (2, tiny), (3, tiny)]),
        document("a", "doc-1", &[(1, 1.0)]),
        document("a", "doc-2", &[(1, 0.5), (2, 0.5)]),
        document("b", "hidden", &[(1, 100.0)]),
    ];
    let artifact = artifact(&documents);
    let memory = PagedSparseQueryMemory::isolated(4 * 1024 * 1024);
    let base = open(sources(&artifact, artifact.postings.clone()), &memory);
    let query = embedding(&[(1, 1.0), (2, 1.0), (3, 1.0)]);
    let oracle = resident(documents.clone(), CommitSeq(10));
    for tenant in ["a", "b", "absent"] {
        let tenant = TenantId::parse(tenant).unwrap();
        let hits = base
            .search(&tenant, &query, 10, CommitSeq(10), &mut budget(100))
            .unwrap();
        assert_eq!(
            hits,
            oracle
                .search(&tenant, &query, 10, CommitSeq(10), &mut budget(100))
                .unwrap()
        );
        if tenant.as_str() == "a" {
            assert_eq!(hits[0].resource_id.as_str(), "doc-0");
            assert_eq!(hits[0].score.to_bits(), (1.0 + f32::EPSILON).to_bits());
        }
    }
    let changed = BTreeSet::from([
        ResourceId::parse("doc-0").unwrap(),
        ResourceId::parse("doc-1").unwrap(),
        ResourceId::parse("inserted").unwrap(),
    ]);
    let overlay = BTreeMap::from([(
        1,
        vec![
            PagedWeightedPosting {
                resource_id: ResourceId::parse("doc-0").unwrap(),
                source_commit: CommitSeq(11),
                weight: 0.25,
            },
            PagedWeightedPosting {
                resource_id: ResourceId::parse("inserted").unwrap(),
                source_commit: CommitSeq(11),
                weight: 2.0,
            },
        ],
    )]);
    let mut replacement = document("a", "doc-0", &[(1, 0.25)]);
    replacement.source_commit = CommitSeq(11);
    let mut inserted = document("a", "inserted", &[(1, 2.0)]);
    inserted.source_commit = CommitSeq(11);
    let oracle = resident(
        vec![
            replacement,
            documents[2].clone(),
            documents[3].clone(),
            inserted,
        ],
        CommitSeq(11),
    );
    let tenant = TenantId::parse("a").unwrap();
    let hits = base
        .search_merged(
            &tenant,
            &query,
            10,
            CommitSeq(11),
            CommitSeq(11),
            &changed,
            &overlay,
            None,
            &mut budget(100),
        )
        .unwrap();
    assert_eq!(
        hits,
        oracle
            .search(&tenant, &query, 10, CommitSeq(11), &mut budget(100))
            .unwrap()
    );
    assert_eq!(memory.snapshot().memory.used, 0);
}

fn common_term_artifact() -> BufferedSparseArtifact {
    artifact(
        &(0..6)
            .map(|ordinal| document("a", &format!("doc-{ordinal:02}"), &[(1, 1.0)]))
            .collect::<Vec<_>>(),
    )
}

#[test]
fn streaming_query_late_checksum_precedes_candidate_failure_and_releases_memory() {
    let artifact = common_term_artifact();
    let memory = PagedSparseQueryMemory::isolated(4 * 1024 * 1024);
    let valid = open(sources(&artifact, artifact.postings.clone()), &memory);
    let tenant = TenantId::parse("a").unwrap();
    let query = embedding(&[(1, 1.0)]);
    assert_eq!(
        valid
            .search(&tenant, &query, 10, CommitSeq(10), &mut budget(1))
            .unwrap_err()
            .code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(valid.sources.postings.source.usage().read_calls, 1);
    assert_eq!(memory.snapshot().memory.used, 0);
    let mut damaged = artifact.postings.clone();
    *damaged.last_mut().unwrap() ^= 1;
    let damaged = open(sources(&artifact, damaged), &memory);
    let error = damaged
        .search(&tenant, &query, 10, CommitSeq(10), &mut budget(1))
        .unwrap_err();
    assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
    assert_eq!(error.message, "weighted posting page payload CRC mismatch");
    assert_eq!(damaged.sources.postings.source.usage().read_calls, 1);
    assert_eq!(memory.snapshot().memory.used, 0);
}

#[test]
fn streaming_scrub_late_checksum_precedes_document_witness_failure() {
    let artifact = common_term_artifact();
    let memory = PagedSparseQueryMemory::isolated(4 * 1024 * 1024);
    let valid = open(sources(&artifact, artifact.postings.clone()), &memory);
    let report = valid.semantic_scrub(&mut budget(100)).unwrap();
    assert_eq!(report.checked_entries, 6);
    assert!(report.checked_pages >= 3);
    assert_eq!(report, valid.semantic_scrub(&mut budget(100)).unwrap());
    assert_eq!(memory.snapshot().memory.used, 0);

    let mut inconsistent = Vec::new();
    let mut position = 0;
    let mut previous_crc = 0;
    while position < artifact.postings.len() {
        let length = posting_page_total_bytes(&artifact.postings[position..]).unwrap();
        let mut page = decode_posting_page(
            &artifact.postings[position..position + length],
            build_limits().postings.page,
        )
        .unwrap();
        if position == 0 {
            page.postings[0].source_commit = CommitSeq(8);
        }
        page.identity.previous_page_crc = previous_crc;
        let encoded =
            encode_posting_page(&page.identity, &page.postings, build_limits().postings.page)
                .unwrap();
        assert_eq!(encoded.len(), length);
        previous_crc = posting_page_chain_crc(&encoded);
        inconsistent.extend_from_slice(&encoded);
        position += length;
    }
    let bad_witness = open(sources(&artifact, inconsistent.clone()), &memory);
    let error = bad_witness.semantic_scrub(&mut budget(100)).unwrap_err();
    assert!(error.message.contains("posting commit"), "{error:?}");
    assert_eq!(memory.snapshot().memory.used, 0);
    *inconsistent.last_mut().unwrap() ^= 1;
    let both = open(sources(&artifact, inconsistent), &memory);
    let error = both.semantic_scrub(&mut budget(100)).unwrap_err();
    assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
    assert_eq!(error.message, "weighted posting page payload CRC mismatch");
    assert_eq!(memory.snapshot().memory.used, 0);
}
