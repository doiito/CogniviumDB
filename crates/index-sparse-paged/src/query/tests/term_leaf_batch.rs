use super::*;
use crate::source_io::PagedSparseReadBudget;
use crate::term_directory::TermKey;
use std::sync::atomic::AtomicBool;

mod query_run;
mod scrub_run;

#[derive(Debug)]
struct Measured {
    data: Vec<u8>,
    calls: AtomicU64,
    bytes: AtomicU64,
    damage_last: AtomicBool,
}

impl Measured {
    fn reset(&self) -> (u64, u64) {
        (
            self.calls.swap(0, Ordering::Relaxed),
            self.bytes.swap(0, Ordering::Relaxed),
        )
    }
}

impl ArtifactByteSource for Measured {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }
    fn read_exact_at(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        let start = offset as usize;
        let end = start + out.len();
        out.copy_from_slice(
            self.data
                .get(start..end)
                .ok_or(io::ErrorKind::UnexpectedEof)?,
        );
        if end == self.data.len() && self.damage_last.load(Ordering::Relaxed) {
            *out.last_mut().unwrap() ^= 1;
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(out.len() as u64, Ordering::Relaxed);
        Ok(())
    }
}

fn ordered(leaf_page_bytes: u32) -> (PagedSparseBase, Arc<Measured>, SparseEmbedding) {
    let terms: Vec<_> = (0..32).map(|i| (i, 1.0)).collect();
    let mut build = build_limits();
    build.postings.directory.leaf_page_bytes = leaf_page_bytes;
    let artifact = build_buffered_sparse_artifact(
        &identity(),
        Digest::blake3(b"config"),
        CommitSeq(10),
        &[document("a", "x", &terms)],
        build,
    )
    .unwrap();
    let mut limits = query_limits();
    limits.terms = build.postings.directory;
    let mut directory = range_file(artifact.term_directory.clone());
    let source = Arc::new(Measured {
        data: artifact.term_directory,
        calls: AtomicU64::new(0),
        bytes: AtomicU64::new(0),
        damage_last: AtomicBool::new(false),
    });
    directory.source = source.clone();
    let base = PagedSparseBase::open(
        SparseArtifactSources {
            terms: directory,
            postings: range_file(artifact.postings),
            documents: range_file(artifact.documents),
            meta: range_file(artifact.meta),
        },
        &identity(),
        &Digest::blake3(b"config"),
        CommitSeq(10),
        limits,
        PagedSparseQueryMemory::isolated(2 * 1024 * 1024),
        &mut budget(100),
    )
    .unwrap();
    assert_eq!(source.reset().0, 2);
    (base, source, embedding(&terms))
}

#[test]
fn ordered_terms_reduce_leaf_reads_and_preserve_charges() {
    let tenant = TenantId::parse("a").unwrap();
    for (page, leaves) in [(256, 11), (4096, 1)] {
        let (base, source, query) = ordered(page);
        let mut caller = budget(100);
        let mut reference = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let mut posting_bytes = 0;
        let point_start = base.sources.postings.source.usage().read_calls;
        for e in &query.entries {
            let key = TermKey {
                tenant: tenant.clone(),
                term_id: e.term_id,
            };
            let extent = base.terms.lookup(&key, &mut reference).unwrap().unwrap();
            posting_bytes += extent.length;
            base.postings
                .visit_verified(&key, &extent, &mut reference, |_, _| {})
                .unwrap();
        }
        let (old_calls, old_bytes) = source.reset();
        assert_eq!(old_calls, 32);
        assert_eq!(old_bytes + posting_bytes, reference.consumed_provider_io());
        let before = base.sources.postings.source.usage().read_calls;
        assert_eq!(before - point_start, 32);
        let mut caller = budget(100);
        let initial = caller.remaining_io_bytes();
        let hits = base
            .search(&tenant, &query, 10, CommitSeq(10), &mut caller)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].resource_id.as_str(), "x");
        assert_eq!(hits[0].score.to_bits(), 32.0_f32.to_bits());
        let (new_calls, new_bytes) = source.reset();
        assert_eq!(new_calls, leaves);
        assert_eq!(new_bytes, leaves * 48 + 32 * 55);
        assert_eq!(
            initial - caller.remaining_io_bytes(),
            old_bytes + posting_bytes
        );
        assert_eq!(
            base.sources.postings.source.usage().read_calls - before,
            leaves
        );
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
        println!(
            "page={page} old_calls={old_calls} old_bytes={old_bytes} new_calls={new_calls} new_bytes={new_bytes} posting_bytes={posting_bytes}"
        );
    }
}

#[test]
fn repeated_request_checks_damage_in_last_leaf_and_releases_memory() {
    let (base, source, query) = ordered(256);
    let tenant = TenantId::parse("a").unwrap();
    let run = || base.search(&tenant, &query, 10, CommitSeq(10), &mut budget(100));
    let valid = run().unwrap();
    let reads = source.reset();
    source.damage_last.store(true, Ordering::Relaxed);
    let mut caller = budget(100);
    let error = base
        .search(&tenant, &query, 10, CommitSeq(10), &mut caller)
        .unwrap_err();
    assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
    assert_eq!(error.message, "term directory leaf root CRC mismatch");
    assert_eq!(caller.remaining_candidates(), 100);
    assert_eq!(source.reset(), reads);
    assert_eq!(base.query_memory.snapshot().memory.used, 0);
    source.damage_last.store(false, Ordering::Relaxed);
    assert_eq!(run().unwrap(), valid);
    assert_eq!(source.reset(), reads);
}

#[test]
fn tenant_bound_cursor_matches_exact_lookup_for_gaps_and_misses() {
    let base = PagedSparseBase::open(
        fixture_sources(),
        &identity(),
        &Digest::blake3(b"config"),
        CommitSeq(10),
        query_limits(),
        PagedSparseQueryMemory::isolated(2 * 1024 * 1024),
        &mut budget(100),
    )
    .unwrap();
    for name in ["a", "aa", "b", "z"] {
        let tenant = TenantId::parse(name).unwrap();
        let mut left = budget(100);
        let mut right = budget(100);
        let mut single = PagedSparseReadBudget::new(&mut left, 1024 * 1024).unwrap();
        let mut grouped = PagedSparseReadBudget::new(&mut right, 1024 * 1024).unwrap();
        let mut cursor = base.terms.query_cursor(&tenant);
        for term_id in [0, 1, 2, 4, 7, 8, 127] {
            let key = TermKey {
                tenant: tenant.clone(),
                term_id,
            };
            let expected = base.terms.lookup(&key, &mut single).unwrap();
            assert_eq!(cursor.lookup(term_id, &mut grouped).unwrap(), expected);
            assert_eq!(cursor.key(), &key);
            assert_eq!(
                single.consumed_provider_io(),
                grouped.consumed_provider_io()
            );
        }
    }
}

#[test]
fn second_term_charges_both_budgets_before_postings() {
    let (mut base, source, query) = ordered(4096);
    let tenant = TenantId::parse("a").unwrap();
    let mut caller = budget(100);
    let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
    let first = base
        .terms
        .lookup(
            &TermKey {
                tenant: tenant.clone(),
                term_id: 0,
            },
            &mut request,
        )
        .unwrap()
        .unwrap();
    let leaf = source.reset().1;
    let short = leaf * 2 + first.length - 1;
    for (local, global) in [(short, 1024 * 1024), (1024 * 1024, short)] {
        base.limits.maximum_query_io_bytes = local;
        let mut caller = ResourceBudget::new(100, global, Deadline::after(Duration::from_secs(2)));
        let before = base.sources.postings.source.usage().read_calls;
        let err = base
            .search(&tenant, &query, 10, CommitSeq(10), &mut caller)
            .unwrap_err();
        assert_eq!(err.code, "BUDGET_EXCEEDED");
        assert_eq!(caller.remaining_io_bytes(), global - leaf - first.length);
        assert_eq!(source.reset(), (1, leaf));
        assert_eq!(base.sources.postings.source.usage().read_calls - before, 1);
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
    }
}
