use std::sync::Arc;

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactByteSource;
use serde::{Deserialize, Serialize};

use crate::posting_page::{
    PagedWeightedPosting, PostingPageLimits, decode_posting_page, posting_page_chain_crc,
    posting_page_total_bytes,
};
use crate::source_io::{PagedSparseReadBudget, read_source};
use crate::term_directory::{PostingExtent, TermKey};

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
        let length = usize::try_from(extent.length)
            .map_err(|_| limit("posting extent length does not fit this architecture"))?;
        let bytes = read_source(&*self.source, extent.offset, length, budget)?;
        let mut postings = Vec::new();
        postings
            .try_reserve_exact(extent.posting_count as usize)
            .map_err(|_| limit("posting result allocation failed"))?;
        let mut position = 0_usize;
        let mut previous_crc = extent.first_previous_page_crc;
        let mut expected_ordinal = extent.first_page_ordinal;
        for page_index in 0..extent.page_count {
            budget.check_deadline()?;
            let remaining = bytes
                .get(position..)
                .ok_or_else(|| corrupt("posting page offset is outside its extent"))?;
            let page_bytes = posting_page_total_bytes(remaining)?;
            let end = position
                .checked_add(page_bytes)
                .ok_or_else(|| corrupt("posting page range overflows"))?;
            let page_slice = bytes
                .get(position..end)
                .ok_or_else(|| corrupt("posting page is truncated inside its extent"))?;
            let page = decode_posting_page(page_slice, self.limits.page)?;
            if page.identity.tenant != key.tenant
                || page.identity.term_id != key.term_id
                || page.identity.page_ordinal != expected_ordinal
                || page.identity.previous_page_crc != previous_crc
                || page.identity.continuation != (page_index != 0)
            {
                return Err(corrupt("posting page identity or chain is invalid"));
            }
            if postings.last().is_some_and(|last: &PagedWeightedPosting| {
                last.resource_id >= page.postings[0].resource_id
            }) {
                return Err(corrupt("posting IDs are not increasing across pages"));
            }
            postings.extend(page.postings);
            previous_crc = posting_page_chain_crc(page_slice);
            expected_ordinal = expected_ordinal
                .checked_add(1)
                .ok_or_else(|| corrupt("posting page ordinal overflows"))?;
            position = end;
        }
        if position != bytes.len()
            || postings.len() != extent.posting_count as usize
            || postings.first().map(|value| &value.resource_id) != Some(&extent.first_resource_id)
            || postings.last().map(|value| &value.resource_id) != Some(&extent.last_resource_id)
        {
            return Err(corrupt(
                "posting extent count, length or fences are inconsistent",
            ));
        }
        Ok(VerifiedPostingExtent {
            postings,
            page_count: extent.page_count,
            final_page_crc: previous_crc,
        })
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
}
