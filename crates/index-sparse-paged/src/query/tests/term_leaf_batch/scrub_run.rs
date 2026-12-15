use super::*;
use crate::term_directory::TermDirectoryEntry;
use std::sync::Mutex;

#[derive(Debug)]
pub(super) struct Observed {
    bytes: Vec<u8>,
    reads: Mutex<Vec<(u64, usize)>>,
    fail: bool,
}

impl Observed {
    pub(super) fn take(&self) -> Vec<(u64, usize)> {
        std::mem::take(&mut *self.reads.lock().unwrap())
    }
}

impl ArtifactByteSource for Observed {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
    fn read_exact_at(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.reads.lock().unwrap().push((offset, out.len()));
        if self.fail {
            return Err(io::Error::other(StableError::new(
                "SCRUB_SOURCE",
                "injected run failure",
            )));
        }
        let start = offset as usize;
        out.copy_from_slice(&self.bytes[start..start + out.len()]);
        Ok(())
    }
}

pub(super) fn fixture(page: u32, damage: bool, fail: bool) -> (PagedSparseBase, Arc<Observed>) {
    let (mut base, _, _) = ordered(page);
    let mut bytes = vec![0; base.meta.postings.length as usize];
    base.sources
        .postings
        .source
        .read_exact_at(0, &mut bytes)
        .unwrap();
    if damage {
        *bytes.last_mut().unwrap() ^= 1;
    }
    let source = Arc::new(Observed {
        bytes,
        reads: Mutex::default(),
        fail,
    });
    base.sources.postings.source = source.clone();
    base.postings =
        PostingExtentReader::open(source.clone(), source.len(), base.limits.postings).unwrap();
    (base, source)
}

pub(super) fn total_exact(reads: &[(u64, usize)]) -> u64 {
    let mut end = 0;
    for &(start, len) in reads {
        assert_eq!(start, end);
        end += len as u64;
    }
    end
}

#[test]
fn same_bytes_and_witnesses_fewer_posting_reads() {
    for (page, expected) in [(256, 11), (4096, 1)] {
        let (base, source) = fixture(page, false, false);
        let mut caller = budget(100);
        let mut reference = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        base.terms
            .visit_entries(&mut reference, |entry, b| {
                base.postings
                    .visit_verified(&entry.key, &entry.extent, b, |_, _| {})
                    .map(|_| ())
            })
            .unwrap();
        let single = source.take();
        assert_eq!(single.len(), 32);
        assert_eq!(total_exact(&single), base.meta.postings.length);
        let mut caller = budget(100);
        let start = caller.remaining_io_bytes();
        let report = base.semantic_scrub(&mut caller).unwrap();
        let reads = source.take();
        let bytes = total_exact(&reads);
        assert_eq!(reads.len(), expected);
        assert_eq!(bytes, base.meta.postings.length);
        assert_eq!(report.checked_bytes, start - caller.remaining_io_bytes());
        assert_eq!(report.checked_entries, 1);
        assert_eq!(report.checked_pages, expected as u64 + 1 + 32);
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
        println!(
            "scrub_page={page} single_calls={} grouped_calls={} posting_bytes={bytes} verified_bytes={}",
            single.len(),
            reads.len(),
            report.checked_bytes
        );
    }
}

#[test]
fn short_budget_keeps_the_last_unpayable_extent_unread() {
    let (base, source) = fixture(4096, false, false);
    let full = base.semantic_scrub(&mut budget(100)).unwrap();
    let all = source.take();
    assert_eq!(all.len(), 1);
    let mut caller = ResourceBudget::new(
        100,
        full.checked_bytes - 1,
        Deadline::after(Duration::from_secs(2)),
    );
    assert_eq!(
        base.semantic_scrub(&mut caller).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    let last = source.len() / 32;
    assert_eq!(source.take(), [(0, (source.len() - last) as usize)]);
    assert_eq!(caller.remaining_io_bytes(), last - 1);
    assert_eq!(base.query_memory.snapshot().memory.used, 0);
}

#[test]
fn late_crc_or_source_failure_is_terminal_and_releases_the_reservation() {
    for (damage, fail, code) in [
        (true, false, "PAGED_SPARSE_CORRUPT"),
        (false, true, "SCRUB_SOURCE"),
    ] {
        let (base, source) = fixture(4096, damage, fail);
        let error = base.semantic_scrub(&mut budget(100)).unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(source.take(), [(0, source.len() as usize)]);
        assert_eq!(base.query_memory.snapshot().memory.used, 0);
    }
}

fn first_pair(base: &PagedSparseBase) -> Vec<TermDirectoryEntry> {
    let mut entries = vec![];
    let mut caller = budget(100);
    let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
    base.terms
        .visit_entries(&mut request, |entry, _| {
            if entries.len() < 2 {
                entries.push(entry.clone());
            }
            Ok(())
        })
        .unwrap();
    entries
}

#[test]
fn truncated_extent_never_borrows_the_next_page() {
    let (base, source) = fixture(4096, false, false);
    let mut pair = first_pair(&base);
    pair[0].extent.length -= 1;
    pair[1].extent.offset -= 1;
    pair[1].extent.length += 1;
    let mut caller = budget(100);
    let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
    let error = base
        .postings
        .scrub_reader(128)
        .visit_verified(&pair[0], &pair[1..], &mut request, |_, _| {
            panic!("invalid extent reached the visitor")
        })
        .unwrap_err();
    assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
    assert_eq!(source.take(), [(0, 164)]);
}

#[test]
fn read_plan_respects_tenant_shape_ordinal_and_byte_limits() {
    let (base, small) = fixture(4096, false, false);
    let pair = first_pair(&base);
    let first = &pair[0];
    let one = first.extent.length;
    let cap = 256 * 1024;
    let mut bytes = small.bytes.clone();
    bytes.resize(cap + 1, 0);
    let source = Arc::new(Observed {
        bytes,
        reads: Mutex::default(),
        fail: false,
    });
    // Only consume the real first page. Synthetic successors probe how far
    // the reader may fetch before it starts to decode a successor.
    let check = |second: TermDirectoryEntry, max: u64, provider: u64, expected: u64| {
        let mut limits = base.limits.postings;
        limits.maximum_extent_bytes = max;
        let reader = PostingExtentReader::open(source.clone(), source.len(), limits).unwrap();
        let mut caller = budget(100);
        let mut request = PagedSparseReadBudget::new(&mut caller, provider).unwrap();
        reader
            .scrub_reader(128)
            .visit_verified(first, &[second], &mut request, |_, _| {})
            .unwrap();
        assert_eq!(source.take(), [(0, expected as usize)]);
        assert_eq!(request.consumed_provider_io(), expected);
    };
    let maximum = base.limits.postings.maximum_extent_bytes;
    let mut boundary = pair[1].clone();
    boundary.extent.length = cap as u64 - one;
    check(boundary.clone(), maximum, maximum, cap as u64);
    boundary.extent.length += 1;
    check(boundary, maximum, maximum, one);
    check(pair[1].clone(), one, maximum, one);
    check(pair[1].clone(), maximum, one, one);
    for case in 0..6 {
        let mut second = pair[1].clone();
        match case {
            0 => second.key.tenant = TenantId::parse("b").unwrap(),
            1 => second.key.term_id = 128,
            2 => second.extent.offset += 1,
            3 => second.extent.first_page_ordinal += 1,
            4 => second.extent.page_count = 0,
            _ => second.extent.posting_count = 0,
        }
        check(second, maximum, maximum, one);
    }
}
