use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use serde::{Deserialize, Serialize};

use crate::posting_page::{
    PagedWeightedPosting, PostingPageLimits, decode_posting_page, posting_page_chain_crc,
    posting_page_total_bytes,
};
use crate::source_io::PagedSparseReadBudget;
use crate::term_directory::{PostingExtent, PostingSpan, TermKey};

mod runs;
mod scan;
mod scrub;
mod window;
use window::{ExtentBytes, ReadMode};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PostingExtentReadLimits {
    pub page: PostingPageLimits,
    pub maximum_extent_bytes: u64,
    pub maximum_pages: u32,
    pub maximum_postings: u32,
}

impl PostingExtentReadLimits {
    pub fn validate(self) -> Result<Self> {
        self.page.validate()?;
        if self.maximum_extent_bytes == 0
            || self.maximum_extent_bytes > usize::MAX as u64
            || self.maximum_pages == 0
            || self.maximum_postings == 0
        {
            return Err(limit("posting extent read limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug)]
pub struct PostingExtentReader {
    source: Arc<dyn ArtifactByteSource>,
    postings_bytes: u64,
    limits: PostingExtentReadLimits,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct VerifiedPostingExtent {
    pub(crate) postings: Vec<PagedWeightedPosting>,
    pub(crate) page_count: u32,
    pub(crate) final_page_crc: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VerifiedPostingSummary {
    pub(crate) page_count: u32,
    pub(crate) final_page_crc: u32,
}

impl PostingExtentReader {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        expected_postings_bytes: u64,
        limits: PostingExtentReadLimits,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        if source.len() != expected_postings_bytes {
            return Err(corrupt("posting file length does not match its directory"));
        }
        Ok(Self {
            source,
            postings_bytes: expected_postings_bytes,
            limits,
        })
    }

    pub fn read(
        &self,
        key: &TermKey,
        extent: &PostingExtent,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<Vec<PagedWeightedPosting>> {
        self.read_verified(key, extent, budget)
            .map(|verified| verified.postings)
    }

    pub(crate) fn read_verified(
        &self,
        key: &TermKey,
        extent: &PostingExtent,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<VerifiedPostingExtent> {
        let mut bytes = self.read_extent(extent, budget, ReadMode::Complete)?;
        let mut postings = Vec::new();
        postings
            .try_reserve_exact(extent.posting_count as usize)
            .map_err(|_| limit("posting result allocation failed"))?;
        let summary = self.scan_extent(key, extent, &mut bytes, budget, |posting, _| {
            postings.push(posting);
        })?;
        Ok(VerifiedPostingExtent {
            postings,
            page_count: summary.page_count,
            final_page_crc: summary.final_page_crc,
        })
    }

    /// Visit only into temporary state: the remaining extent can still fail.
    /// Callers must discard visited results unless the complete scan succeeds.
    pub(crate) fn visit_verified(
        &self,
        key: &TermKey,
        extent: &PostingExtent,
        budget: &mut PagedSparseReadBudget<'_>,
        visitor: impl FnMut(PagedWeightedPosting, &PagedSparseReadBudget<'_>),
    ) -> Result<VerifiedPostingSummary> {
        let mut bytes = self.read_extent(extent, budget, ReadMode::Windowed)?;
        let result = self.scan_extent(key, extent, &mut bytes, budget, visitor);
        if result.is_err() {
            // The original whole-extent read reported source failures before
            // parser errors. Never retry a failed read or renew its budget.
            bytes.finish_reads(budget)?;
        }
        result
    }

    fn read_extent(
        &self,
        extent: &PostingExtent,
        budget: &mut PagedSparseReadBudget<'_>,
        mode: ReadMode,
    ) -> Result<ExtentBytes<'_>> {
        let length = self.extent_length(extent.span())?;
        ExtentBytes::read(
            &*self.source,
            extent.offset,
            length,
            self.limits.page.maximum_page_bytes as usize,
            mode,
            budget,
        )
    }

    fn extent_length(&self, extent: PostingSpan) -> Result<usize> {
        let end = extent
            .offset
            .checked_add(extent.length)
            .ok_or_else(|| corrupt("posting extent overflows"))?;
        if extent.length == 0
            || extent.length > self.limits.maximum_extent_bytes
            || end > self.postings_bytes
            || extent.page_count == 0
            || extent.page_count > self.limits.maximum_pages
            || extent.posting_count == 0
            || extent.posting_count > self.limits.maximum_postings
        {
            return Err(limit("posting extent shape exceeds its read contract"));
        }
        usize::try_from(extent.length)
            .map_err(|_| limit("posting extent length does not fit this architecture"))
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_types::{CommitSeq, ResourceId, TenantId};

    use super::*;
    use crate::{PostingPageIdentity, encode_posting_page};

    mod windowed;

    #[derive(Debug)]
    struct BytesSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
    }

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let source = self
                .bytes
                .get(start..start + output.len())
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
            output.copy_from_slice(source);
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    fn limits() -> PostingExtentReadLimits {
        PostingExtentReadLimits {
            page: PostingPageLimits {
                maximum_page_bytes: 512,
                maximum_records: 8,
                maximum_tenant_bytes: 32,
                maximum_resource_id_bytes: 64,
            },
            maximum_extent_bytes: 4_096,
            maximum_pages: 8,
            maximum_postings: 64,
        }
    }

    fn posting(id: &str, weight: f32) -> PagedWeightedPosting {
        PagedWeightedPosting {
            resource_id: ResourceId::parse(id).unwrap(),
            source_commit: CommitSeq(4),
            weight,
        }
    }

    fn fixture() -> (Vec<u8>, TermKey, PostingExtent) {
        let tenant = TenantId::parse("tenant-a").unwrap();
        let first = vec![posting("doc-a", 1.0), posting("doc-b", 2.0)];
        let first_page = encode_posting_page(
            &PostingPageIdentity {
                tenant: tenant.clone(),
                term_id: 9,
                page_ordinal: 40,
                previous_page_crc: 123,
                continuation: false,
            },
            &first,
            limits().page,
        )
        .unwrap();
        let second = vec![posting("doc-c", 3.0), posting("doc-d", 4.0)];
        let second_page = encode_posting_page(
            &PostingPageIdentity {
                tenant: tenant.clone(),
                term_id: 9,
                page_ordinal: 41,
                previous_page_crc: posting_page_chain_crc(&first_page),
                continuation: true,
            },
            &second,
            limits().page,
        )
        .unwrap();
        let mut bytes = first_page;
        bytes.extend_from_slice(&second_page);
        let extent = PostingExtent {
            offset: 0,
            length: bytes.len() as u64,
            posting_count: 4,
            page_count: 2,
            first_page_ordinal: 40,
            first_previous_page_crc: 123,
            first_resource_id: ResourceId::parse("doc-a").unwrap(),
            last_resource_id: ResourceId::parse("doc-d").unwrap(),
        };
        (bytes, TermKey { tenant, term_id: 9 }, extent)
    }

    fn caller_budget(io: u64) -> ResourceBudget {
        ResourceBudget::new(100, io, Deadline::after(Duration::from_secs(2)))
    }

    #[test]
    fn coalesced_extent_validates_every_page_and_returns_stable_order() {
        let (bytes, key, extent) = fixture();
        let source = Arc::new(BytesSource {
            bytes: bytes.clone(),
            calls: AtomicU64::new(0),
        });
        let reader =
            PostingExtentReader::open(source.clone(), bytes.len() as u64, limits()).unwrap();
        let mut caller = caller_budget(bytes.len() as u64);
        let mut request = PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap();
        let postings = reader.read(&key, &extent, &mut request).unwrap();
        assert_eq!(
            postings
                .iter()
                .map(|posting| posting.resource_id.as_str())
                .collect::<Vec<_>>(),
            ["doc-a", "doc-b", "doc-c", "doc-d"]
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert_eq!(request.remaining_provider_io(), 0);
    }

    #[test]
    fn budget_chain_identity_count_and_damage_fail_closed() {
        let (bytes, key, extent) = fixture();
        let make_reader = |bytes: Vec<u8>| {
            PostingExtentReader::open(
                Arc::new(BytesSource {
                    bytes: bytes.clone(),
                    calls: AtomicU64::new(0),
                }),
                bytes.len() as u64,
                limits(),
            )
            .unwrap()
        };
        let mut caller = caller_budget(bytes.len() as u64);
        let mut too_small =
            PagedSparseReadBudget::new(&mut caller, bytes.len() as u64 - 1).unwrap();
        assert_eq!(
            make_reader(bytes.clone())
                .read(&key, &extent, &mut too_small)
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );
        let mut wrong = extent.clone();
        wrong.first_previous_page_crc += 1;
        let mut caller = caller_budget(bytes.len() as u64);
        let mut request = PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap();
        assert!(
            make_reader(bytes.clone())
                .read(&key, &wrong, &mut request)
                .is_err()
        );
        let mut wrong = extent.clone();
        wrong.posting_count -= 1;
        let mut caller = caller_budget(bytes.len() as u64);
        let mut request = PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap();
        assert!(
            make_reader(bytes.clone())
                .read(&key, &wrong, &mut request)
                .is_err()
        );
        let mut damaged = bytes.clone();
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        let mut caller = caller_budget(bytes.len() as u64);
        let mut request = PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap();
        assert!(
            make_reader(damaged)
                .read(&key, &extent, &mut request)
                .is_err()
        );
    }

    #[test]
    fn streaming_reader_keeps_bits_summary_order_and_one_source_read() {
        let (bytes, key, extent) = fixture();
        let first_page_bytes = posting_page_total_bytes(&bytes).unwrap();
        let expected_crc = posting_page_chain_crc(&bytes[first_page_bytes..]);
        let source = Arc::new(BytesSource {
            bytes: bytes.clone(),
            calls: AtomicU64::new(0),
        });
        let reader =
            PostingExtentReader::open(source.clone(), bytes.len() as u64, limits()).unwrap();
        let mut caller = caller_budget(bytes.len() as u64);
        let collected = reader
            .read(
                &key,
                &extent,
                &mut PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap(),
            )
            .unwrap();
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        let mut caller = caller_budget(bytes.len() as u64);
        let mut request = PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap();
        let mut visited = Vec::new();
        let summary = reader
            .visit_verified(&key, &extent, &mut request, |posting, _| {
                visited.push(posting)
            })
            .unwrap();
        assert_eq!(visited, collected);
        assert_eq!(
            visited
                .iter()
                .map(|posting| (
                    posting.resource_id.as_str(),
                    posting.source_commit,
                    posting.weight.to_bits()
                ))
                .collect::<Vec<_>>(),
            [
                ("doc-a", CommitSeq(4), 1.0_f32.to_bits()),
                ("doc-b", CommitSeq(4), 2.0_f32.to_bits()),
                ("doc-c", CommitSeq(4), 3.0_f32.to_bits()),
                ("doc-d", CommitSeq(4), 4.0_f32.to_bits())
            ]
        );
        assert_eq!(
            summary,
            VerifiedPostingSummary {
                page_count: 2,
                final_page_crc: expected_crc
            }
        );
        assert_eq!(request.remaining_provider_io(), 0);
        assert_eq!(source.calls.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn streaming_reader_rejects_late_checksum_after_tentative_visits() {
        let (mut bytes, key, extent) = fixture();
        *bytes.last_mut().unwrap() ^= 1;
        let source = Arc::new(BytesSource {
            bytes: bytes.clone(),
            calls: AtomicU64::new(0),
        });
        let reader =
            PostingExtentReader::open(source.clone(), bytes.len() as u64, limits()).unwrap();
        let mut caller = caller_budget(bytes.len() as u64);
        let mut request = PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap();
        let mut visited = 0;
        let error = reader
            .visit_verified(&key, &extent, &mut request, |_, _| visited += 1)
            .unwrap_err();
        assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
        assert_eq!(error.message, "weighted posting page payload CRC mismatch");
        assert_eq!(visited, 2);
        assert_eq!(request.remaining_provider_io(), 0);
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn streaming_reader_rejects_caller_and_provider_caps_before_io_or_visits() {
        let (bytes, key, extent) = fixture();
        let length = bytes.len() as u64;
        for (caller_io, provider_io) in [(length - 1, length), (length, length - 1)] {
            let source = Arc::new(BytesSource {
                bytes: bytes.clone(),
                calls: AtomicU64::new(0),
            });
            let reader = PostingExtentReader::open(source.clone(), length, limits()).unwrap();
            let mut caller = caller_budget(caller_io);
            let mut request = PagedSparseReadBudget::new(&mut caller, provider_io).unwrap();
            let mut visited = 0;
            let error = reader
                .visit_verified(&key, &extent, &mut request, |_, _| visited += 1)
                .unwrap_err();
            assert_eq!(error.code, "BUDGET_EXCEEDED");
            assert_eq!(visited, 0);
            assert_eq!(source.calls.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn streaming_reader_retains_extent_identity_chain_count_and_fence_rejections() {
        let (bytes, key, extent) = fixture();
        let mut cases = Vec::new();
        let mut wrong = extent.clone();
        wrong.page_count += 1;
        cases.push((key.clone(), wrong));
        let mut wrong = extent.clone();
        wrong.posting_count -= 1;
        cases.push((key.clone(), wrong));
        let mut wrong = extent.clone();
        wrong.first_page_ordinal += 1;
        cases.push((key.clone(), wrong));
        let mut wrong = extent.clone();
        wrong.first_previous_page_crc += 1;
        cases.push((key.clone(), wrong));
        let mut wrong = extent.clone();
        wrong.first_resource_id = ResourceId::parse("doc-0").unwrap();
        cases.push((key.clone(), wrong));
        let mut wrong = extent.clone();
        wrong.last_resource_id = ResourceId::parse("doc-z").unwrap();
        cases.push((key.clone(), wrong));
        let mut wrong = key.clone();
        wrong.tenant = TenantId::parse("tenant-b").unwrap();
        cases.push((wrong, extent.clone()));
        let mut wrong = key.clone();
        wrong.term_id += 1;
        cases.push((wrong, extent));
        // Valid per-page payloads can still repeat or regress across pages.
        let first_page_bytes = posting_page_total_bytes(&bytes).unwrap();
        for id in ["doc-a", "doc-b"] {
            let mut second =
                decode_posting_page(&bytes[first_page_bytes..], limits().page).unwrap();
            second.postings[0].resource_id = ResourceId::parse(id).unwrap();
            let encoded =
                encode_posting_page(&second.identity, &second.postings, limits().page).unwrap();
            let mut reordered = bytes[..first_page_bytes].to_vec();
            reordered.extend_from_slice(&encoded);
            let (_, key, extent) = fixture();
            let source = Arc::new(BytesSource {
                bytes: reordered.clone(),
                calls: AtomicU64::new(0),
            });
            let reader =
                PostingExtentReader::open(source, reordered.len() as u64, limits()).unwrap();
            let mut caller = caller_budget(reordered.len() as u64);
            let mut request =
                PagedSparseReadBudget::new(&mut caller, reordered.len() as u64).unwrap();
            let mut visited = 0;
            let error = reader
                .visit_verified(&key, &extent, &mut request, |_, _| visited += 1)
                .unwrap_err();
            assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
            assert_eq!(error.message, "posting IDs are not increasing across pages");
            assert_eq!(visited, 2);
        }
        for (key, extent) in cases {
            let source = Arc::new(BytesSource {
                bytes: bytes.clone(),
                calls: AtomicU64::new(0),
            });
            let reader =
                PostingExtentReader::open(source.clone(), bytes.len() as u64, limits()).unwrap();
            let mut caller = caller_budget(bytes.len() as u64);
            let legacy = reader
                .read(
                    &key,
                    &extent,
                    &mut PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap(),
                )
                .unwrap_err();
            let mut caller = caller_budget(bytes.len() as u64);
            let streamed = reader
                .visit_verified(
                    &key,
                    &extent,
                    &mut PagedSparseReadBudget::new(&mut caller, bytes.len() as u64).unwrap(),
                    |_, _| {},
                )
                .unwrap_err();
            assert_eq!(streamed.code, "PAGED_SPARSE_CORRUPT");
            assert_eq!(streamed.code, legacy.code);
            assert_eq!(streamed.message, legacy.message);
            assert_eq!(streamed.retryable, legacy.retryable);
            assert_eq!(source.calls.load(Ordering::Relaxed), 2);
        }
    }
}
