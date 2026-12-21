use super::*;
use cognivium_index_api::ArtifactRangeReuse;
use std::sync::atomic::AtomicBool;

// Model a sealed backend. Only this source can interpret the retained bytes.
#[derive(Debug)]
struct Replay {
    source: Arc<dyn ArtifactByteSource>,
    reads: AtomicU64,
    replays: AtomicU64,
    denied: AtomicBool,
    corrupt_cold: AtomicBool,
    corrupt_hot: AtomicBool,
}

#[test]
fn rejects_corrupt_captures_rechecks_sealed_replay_and_does_not_retry_denial() {
    for term in [true, false] {
        let (base, terms, postings) = setup();
        let source = if term { &terms } else { &postings };
        source.corrupt_cold.store(true, Ordering::Relaxed);
        let err = search(&base, &mut budget(100)).unwrap_err();
        assert_eq!(err.code, "PAGED_SPARSE_CORRUPT", "{err:?}");
        let (cold, hot) = source.counts();
        source.corrupt_cold.store(false, Ordering::Relaxed);
        let reference = search(&base, &mut budget(100)).unwrap();
        assert_eq!(
            source.counts(),
            (cold + 1, hot),
            "failed capture was published"
        );
        source.corrupt_hot.store(true, Ordering::Relaxed);
        assert_eq!(
            search(&base, &mut budget(100)).unwrap_err().code,
            "PAGED_SPARSE_CORRUPT"
        );
        source.corrupt_hot.store(false, Ordering::Relaxed);
        source.denied.store(true, Ordering::Relaxed);
        assert_eq!(
            search(&base, &mut budget(100)).unwrap_err().code,
            "PAGED_SPARSE_IO"
        );
        assert_eq!(source.counts(), (cold + 1, hot + 2));
        source.denied.store(false, Ordering::Relaxed);
        assert_eq!(search(&base, &mut budget(100)).unwrap(), reference);
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
    }
}

#[test]
fn exact_ranges_exclude_other_term_lengths_tenants_and_unverified_sources() {
    let (base, terms, postings) = setup();
    let expected = search(&base, &mut budget(100)).unwrap();
    let single = |tenant| {
        base.search(
            &TenantId::parse(tenant).unwrap(),
            &embedding(&[(1, 2.)]),
            10,
            CommitSeq(10),
            &mut budget(100),
        )
        .unwrap()
    };
    assert_eq!(single("a")[0].score, 6.);
    assert_eq!(single("b")[0].resource_id.as_str(), "hidden");
    assert_eq!(postings.counts(), (3, 0));
    assert_eq!(search(&base, &mut budget(100)).unwrap(), expected);
    assert_eq!(postings.counts(), (3, 1));
    let before = (terms.counts(), postings.counts());
    base.semantic_scrub(&mut budget(10_000)).unwrap();
    assert!(terms.counts().0 > before.0.0 && postings.counts().0 > before.1.0);
    let old = PagedSparseBase::open(
        fixture_sources(),
        &identity(),
        &Digest::blake3(b"config"),
        CommitSeq(10),
        query_limits(),
        base.query_memory.clone(),
        &mut budget(100),
    )
    .unwrap();
    assert_eq!(old.sources.reuse_bytes(query_limits()), 0);
    assert!(old.term_cache.is_none() && old.posting_cache.is_none());
    let extra = base.sources.reuse_bytes(query_limits());
    assert!(extra > 0 && extra < 2 * 1024 * 1024);
    assert_eq!(
        base.resident_memory_bytes().unwrap(),
        old.resident_memory_bytes().unwrap() + extra
    );
    assert_eq!(search(&old, &mut budget(100)).unwrap(), expected);
}

#[test]
fn contended_or_cancelled_captures_never_block_or_publish_unverified_bytes() {
    let (base, terms, _) = setup();
    let cache = base.term_cache.as_ref().unwrap();
    let mut held = Vec::new();
    let mut caller = budget(100);
    let mut b = PagedSparseReadBudget::new(&mut caller, 1_000_000).unwrap();
    for i in 0..4 {
        let (_, pending) = cache.read(i, 8, &mut b).unwrap();
        held.push(pending.unwrap());
    }
    let (cold, hot) = terms.counts();
    let (_, pending) = cache.read(0, 8, &mut b).unwrap();
    assert!(pending.is_none());
    assert_eq!(terms.counts(), (cold + 1, hot));
    drop(held);
    let (_, pending) = cache.read(0, 8, &mut b).unwrap();
    pending.unwrap().publish();
    let (_, pending) = cache.read(0, 8, &mut b).unwrap();
    assert!(pending.is_none());
    assert_eq!(terms.counts(), (cold + 2, hot + 1));
    let expected = search(&base, &mut budget(100)).unwrap();
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                for _ in 0..20 {
                    assert_eq!(search(&base, &mut budget(100)).unwrap(), expected);
                }
            });
        }
    });
    assert_eq!(base.query_memory.snapshot().memory.used, 0);
}

impl Replay {
    fn wrap(file: &mut ArtifactRangeFile) -> Arc<Self> {
        let wrapper = Arc::new(Self {
            source: file.source.clone(),
            reads: AtomicU64::new(0),
            replays: AtomicU64::new(0),
            denied: AtomicBool::new(false),
            corrupt_cold: AtomicBool::new(false),
            corrupt_hot: AtomicBool::new(false),
        });
        file.source = wrapper.clone();
        wrapper
    }
    fn counts(&self) -> (u64, u64) {
        (
            self.reads.load(Ordering::Relaxed),
            self.replays.load(Ordering::Relaxed),
        )
    }
}
impl ArtifactByteSource for Replay {
    fn len(&self) -> u64 {
        self.source.len()
    }
    fn read_exact_at(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.source.read_exact_at(offset, out)?;
        if self.corrupt_cold.load(Ordering::Relaxed) {
            *out.last_mut().unwrap() ^= 1;
        }
        Ok(())
    }
    fn range_reuse(&self) -> Option<&dyn ArtifactRangeReuse> {
        Some(self)
    }
}
impl ArtifactRangeReuse for Replay {
    fn entry_capacity(&self, n: usize) -> Option<usize> {
        Some(n + 8)
    }
    fn capture(&self, offset: u64, out: &mut [u8], entry: &mut [u8]) -> io::Result<usize> {
        self.read_exact_at(offset, out)?;
        entry[..8].copy_from_slice(&offset.to_le_bytes());
        for (x, y) in entry[8..].iter_mut().zip(out.iter()) {
            *x = !*y;
        }
        Ok(out.len() + 8)
    }
    fn replay(
        &self,
        offset: u64,
        out: &mut [u8],
        entry: &[u8],
        deadline: Deadline,
    ) -> io::Result<()> {
        self.replays.fetch_add(1, Ordering::Relaxed);
        deadline.check().unwrap();
        if self.denied.load(Ordering::Relaxed) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        assert_eq!(entry.len(), out.len() + 8);
        assert_eq!(entry[..8], offset.to_le_bytes());
        for (x, y) in out.iter_mut().zip(&entry[8..]) {
            *x = !*y;
        }
        if self.corrupt_hot.load(Ordering::Relaxed) {
            *out.last_mut().unwrap() ^= 1;
        }
        Ok(())
    }
}

fn setup() -> (PagedSparseBase, Arc<Replay>, Arc<Replay>) {
    let mut sources = fixture_sources();
    let terms = Replay::wrap(&mut sources.terms);
    let postings = Replay::wrap(&mut sources.postings);
    let base = PagedSparseBase::open(
        sources,
        &identity(),
        &Digest::blake3(b"config"),
        CommitSeq(10),
        query_limits(),
        PagedSparseQueryMemory::isolated(64 * 1024 * 1024),
        &mut budget(100),
    )
    .unwrap();
    (base, terms, postings)
}

fn search(base: &PagedSparseBase, b: &mut ResourceBudget) -> Result<Vec<SparseSearchHit>> {
    base.search(
        &TenantId::parse("a")?,
        &embedding(&[(1, 2.), (7, 1.)]),
        10,
        CommitSeq(10),
        b,
    )
}

#[test]
fn warm_replay_charges_full_ranges_while_avoiding_backend_calls() {
    let (base, terms, postings) = setup();
    // Replaying a sealed range never grants permission to retain derived plaintext.
    let request = cognivium_index_api::sparse::SparseIndexQuery {
        tenant: TenantId::parse("a").unwrap(),
        embedding: embedding(&[(1, 2.)]),
        limit: 10,
        snapshot: CommitSeq(10),
    };
    assert_eq!(
        base.prepare_terms(
            &request,
            &BTreeSet::new(),
            &BTreeMap::new(),
            &mut budget(100)
        )
        .unwrap_err()
        .code,
        "UNSUPPORTED_CAPABILITY"
    );
    let (t0, p0) = (terms.counts(), postings.counts());
    let mut cold = budget(100);
    let expected = search(&base, &mut cold).unwrap();
    assert_eq!(expected.len(), 2);
    assert_eq!(terms.counts(), (t0.0 + 1, 0));
    assert_eq!(postings.counts(), (p0.0 + 1, 0));
    let bytes = budget(100).remaining_io_bytes() - cold.remaining_io_bytes();
    for _ in 0..10 {
        let mut hot = budget(100);
        assert_eq!(search(&base, &mut hot).unwrap(), expected);
        assert_eq!(hot.remaining_candidates(), cold.remaining_candidates());
        assert_eq!(hot.remaining_io_bytes(), cold.remaining_io_bytes());
    }
    eprintln!(
        "cold_bytes={bytes} baseline=({t0:?},{p0:?}) terms={:?} postings={:?}",
        terms.counts(),
        postings.counts()
    );
    assert_eq!(terms.counts(), (t0.0 + 1, 10));
    assert_eq!(postings.counts(), (p0.0 + 1, 10));
    let mut short = ResourceBudget::new(100, bytes - 1, budget(1).deadline());
    assert_eq!(
        search(&base, &mut short).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(base.query_memory.snapshot().memory.used, 0);
}
