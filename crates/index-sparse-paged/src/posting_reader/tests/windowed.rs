use super::*;
use std::sync::Mutex;

const PAGE_LIMIT: usize = 32 * 1024;
const FRAME: usize = 64 * 1024;
const WINDOW: usize = 4 * FRAME + PAGE_LIMIT;
const RECORDS: usize = 256;
const PAGES: usize = 36;

#[derive(Debug)]
struct Observed {
    bytes: Vec<u8>,
    reads: Mutex<Vec<(u64, usize)>>,
    fail_call: Option<usize>,
}

impl ArtifactByteSource for Observed {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, at: u64, output: &mut [u8]) -> io::Result<()> {
        assert!(output.iter().all(|&b| b == 0));
        let mut reads = self.reads.lock().unwrap();
        reads.push((at, output.len()));
        if self.fail_call == Some(reads.len()) {
            return Err(io::Error::other(StableError::new(
                "TEST_WINDOW_IO",
                "late source failure",
            )));
        }
        let start = at as usize;
        output.copy_from_slice(&self.bytes[start..start + output.len()]);
        Ok(())
    }
}

struct Sample {
    data: Vec<u8>,
    page_bytes: usize,
    key: TermKey,
    extent: PostingExtent,
    limits: PostingExtentReadLimits,
}

impl Sample {
    fn new() -> Self {
        let mut limits = limits();
        limits.page.maximum_page_bytes = PAGE_LIMIT as u32;
        limits.page.maximum_resource_id_bytes = 128;
        limits.page.maximum_records = RECORDS as u32;
        limits.maximum_pages = PAGES as u32;
        limits.maximum_postings = (RECORDS * PAGES) as u32;
        limits.maximum_extent_bytes = 32 * 1024 * 1024;
        let (_, key, mut extent) = fixture();
        let mut data = Vec::new();
        let mut previous_page_crc = extent.first_previous_page_crc;
        let mut page_bytes = 0;
        let suffix = "x".repeat(78);
        for index in 0..PAGES {
            let postings: Vec<_> = (index * RECORDS..(index + 1) * RECORDS)
                .map(|i| posting(&format!("doc-{i:08}-{suffix}"), (i + 1) as f32 / 13.0))
                .collect();
            let page = encode_posting_page(
                &PostingPageIdentity {
                    tenant: key.tenant.clone(),
                    term_id: key.term_id,
                    page_ordinal: extent.first_page_ordinal + index as u64,
                    previous_page_crc,
                    continuation: index != 0,
                },
                &postings,
                limits.page,
            )
            .unwrap();
            if index == 0 {
                extent.first_resource_id = postings[0].resource_id.clone();
                page_bytes = page.len();
            }
            assert_eq!(page.len(), page_bytes);
            extent.last_resource_id = postings.last().unwrap().resource_id.clone();
            previous_page_crc = posting_page_chain_crc(&page);
            data.extend_from_slice(&page);
        }
        extent.page_count = PAGES as u32;
        extent.posting_count = (RECORDS * PAGES) as u32;
        extent.length = data.len() as u64;
        Self {
            data,
            page_bytes,
            key,
            extent,
            limits,
        }
    }

    fn open(
        &self,
        phase: usize,
        fail_call: Option<usize>,
    ) -> (PostingExtentReader, PostingExtent, Arc<Observed>) {
        let mut bytes = vec![0xad; phase];
        bytes.extend_from_slice(&self.data);
        bytes.extend_from_slice(&[0xba; 79]);
        let mut extent = self.extent.clone();
        extent.offset = phase as u64;
        let source = Arc::new(Observed {
            bytes,
            reads: Mutex::default(),
            fail_call,
        });
        let reader = PostingExtentReader::open(source.clone(), source.len(), self.limits).unwrap();
        (reader, extent, source)
    }
}

fn complete_reads(source: &Observed, extent: &PostingExtent) -> Vec<(u64, usize)> {
    let reads = std::mem::take(&mut *source.reads.lock().unwrap());
    assert!(reads.len() >= 3);
    let mut next = extent.offset;
    for (i, &(offset, len)) in reads.iter().enumerate() {
        assert_eq!(offset, next);
        assert!((1..=WINDOW).contains(&len));
        next += len as u64;
        if i + 1 != reads.len() {
            assert_eq!(next % FRAME as u64, 0);
        }
    }
    assert_eq!(next, extent.offset + extent.length);
    reads
}

#[test]
fn scrub_run_keeps_original_window_for_large_single_extent() {
    let sample = Sample::new();
    let (reader, extent, source) = sample.open(FRAME - 1, None);
    let mut caller = caller_budget(extent.length);
    let mut budget = PagedSparseReadBudget::new(&mut caller, extent.length).unwrap();
    let entry = crate::term_directory::TermDirectoryEntry {
        key: sample.key,
        extent,
    };
    let mut records = 0;
    let result = reader
        .scrub_reader(u32::MAX)
        .visit_verified(&entry, &[], &mut budget, |_, _| records += 1)
        .unwrap();
    assert_eq!(result.page_count, PAGES as u32);
    assert_eq!(records, PAGES * RECORDS);
    assert_eq!(budget.remaining_provider_io(), 0);
    complete_reads(&source, &entry.extent);
}

#[test]
fn sequential_boundaries_and_split_headers_match_complete_read() {
    let s = Sample::new();
    let split = 10 * s.page_bytes + 13;
    let header_phase = split.next_multiple_of(FRAME) - split;
    for phase in [0, 1, FRAME - 1, header_phase] {
        let (reader, extent, source) = s.open(phase, None);
        let mut caller = caller_budget(2 * extent.length);
        let mut budget = PagedSparseReadBudget::new(&mut caller, 2 * extent.length).unwrap();
        let full = reader.read_verified(&s.key, &extent, &mut budget).unwrap();
        assert_eq!(
            std::mem::take(&mut *source.reads.lock().unwrap()),
            [(extent.offset, s.data.len())]
        );
        let mut visited = 0;
        let summary = reader
            .visit_verified(&s.key, &extent, &mut budget, |posting, remaining| {
                assert_eq!(remaining.remaining_provider_io(), 0);
                assert_eq!(posting, full.postings[visited]);
                assert_eq!(
                    posting.weight.to_bits(),
                    full.postings[visited].weight.to_bits()
                );
                visited += 1;
            })
            .unwrap();
        assert_eq!(summary.page_count, full.page_count);
        assert_eq!(summary.final_page_crc, full.final_page_crc);
        assert_eq!(visited, RECORDS * PAGES);
        assert_eq!(caller.remaining_io_bytes(), 0);
        let reads = complete_reads(&source, &extent);
        if phase == header_phase {
            assert_eq!(reads[0].1, split);
        }
        let max_request = reads.iter().map(|r| r.1).max().unwrap();
        eprintln!(
            "phase={phase} bytes={} window={WINDOW} calls={} largest_request={max_request} postings={visited}",
            extent.length,
            reads.len()
        );
    }
}

#[test]
fn full_precharge_refuses_short_budgets_before_source_access() {
    let s = Sample::new();
    let (reader, extent, source) = s.open(1, None);
    for (c, p) in [
        (extent.length - 1, extent.length),
        (extent.length, extent.length - 1),
    ] {
        let mut caller = caller_budget(c);
        let mut budget = PagedSparseReadBudget::new(&mut caller, p).unwrap();
        let error = reader
            .visit_verified(&s.key, &extent, &mut budget, |_, _| panic!("visited"))
            .unwrap_err();
        assert_eq!(error.code, "BUDGET_EXCEEDED");
        assert_eq!(budget.remaining_provider_io(), p);
        assert_eq!(caller.remaining_io_bytes(), c);
        assert!(source.reads.lock().unwrap().is_empty());
    }
}

#[test]
fn source_error_outranks_earlier_parse_error_without_retry() {
    let mut s = Sample::new();
    s.data[0] ^= 1;
    let (reader, extent, source) = s.open(3, Some(3));
    let mut caller = caller_budget(extent.length);
    let mut budget = PagedSparseReadBudget::new(&mut caller, extent.length).unwrap();
    let error = reader
        .visit_verified(&s.key, &extent, &mut budget, |_, _| panic!("visited"))
        .unwrap_err();
    assert_eq!(error.code, "TEST_WINDOW_IO");
    assert_eq!(source.reads.lock().unwrap().len(), 3);
    assert_eq!(budget.remaining_provider_io(), 0);
    assert_eq!(caller.remaining_io_bytes(), 0);
}

#[test]
fn late_corruption_and_refill_failure_abort_tentative_visits() {
    let mut s = Sample::new();
    *s.data.last_mut().unwrap() ^= 1;
    for fail in [None, Some(2)] {
        let (reader, extent, source) = s.open(1, fail);
        let mut caller = caller_budget(extent.length);
        let mut budget = PagedSparseReadBudget::new(&mut caller, extent.length).unwrap();
        let mut seen = 0;
        let error = reader
            .visit_verified(&s.key, &extent, &mut budget, |_, _| seen += 1)
            .unwrap_err();
        assert!(seen > 0 && seen < RECORDS * PAGES);
        assert_eq!(budget.consumed_provider_io(), extent.length);
        if let Some(n) = fail {
            assert_eq!(error.code, "TEST_WINDOW_IO");
            assert_eq!(source.reads.lock().unwrap().len(), n);
        } else {
            assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
            complete_reads(&source, &extent);
        }
    }
}

#[test]
fn oversized_page_keeps_original_error_and_reads_to_extent_end() {
    let mut s = Sample::new();
    s.data[44..48].copy_from_slice(&(PAGE_LIMIT as u32 * 11).to_le_bytes());
    let (reader, extent, source) = s.open(FRAME - 1, None);
    let mut caller = caller_budget(2 * extent.length);
    let mut budget = PagedSparseReadBudget::new(&mut caller, 2 * extent.length).unwrap();
    let original = reader.read(&s.key, &extent, &mut budget).unwrap_err();
    source.reads.lock().unwrap().clear();
    let error = reader
        .visit_verified(&s.key, &extent, &mut budget, |_, _| panic!("visited"))
        .unwrap_err();
    assert_eq!(error, original);
    complete_reads(&source, &extent);
}
