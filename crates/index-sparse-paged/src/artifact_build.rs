use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

use crate::posting_page::{
    PagedWeightedPosting, PostingPageIdentity, PostingPageLimits, encode_posting_page,
    posting_page_chain_crc, posting_page_overhead, posting_record_encoded_bytes,
};
use crate::term_directory::{
    PostingExtent, TermDirectoryEntry, TermDirectoryLimits, TermKey, build_term_directory,
};

#[derive(Debug, Clone, PartialEq)]
pub struct TermPostingList {
    pub key: TermKey,
    pub postings: Vec<PagedWeightedPosting>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct PostingArtifactBuildLimits {
    pub page: PostingPageLimits,
    pub directory: TermDirectoryLimits,
    pub maximum_terms: u64,
    pub maximum_total_postings: u64,
    pub maximum_postings_bytes: u64,
}

impl PostingArtifactBuildLimits {
    pub fn validate(self) -> Result<Self> {
        self.page.validate()?;
        self.directory.validate()?;
        if self.maximum_terms == 0
            || self.maximum_terms > self.directory.maximum_entries
            || self.maximum_total_postings == 0
            || self.maximum_postings_bytes == 0
            || self.maximum_postings_bytes > usize::MAX as u64
        {
            return Err(limit("buffered posting artifact limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferedPostingArtifact {
    pub term_directory: Vec<u8>,
    pub postings: Vec<u8>,
    pub term_count: u64,
    pub posting_count: u64,
    pub page_count: u64,
}

/// Builds the two query-path files for a bounded input. Production-scale
/// generations use the separately governed external builder defined by
/// ADR-0282; this function intentionally fails once its buffered caps are hit.
pub fn build_buffered_posting_artifact(
    lists: &[TermPostingList],
    limits: PostingArtifactBuildLimits,
) -> Result<BufferedPostingArtifact> {
    let limits = limits.validate()?;
    if lists.len() as u64 > limits.maximum_terms {
        return Err(limit("buffered posting term count exceeds its limit"));
    }
    let mut directory_entries = Vec::new();
    directory_entries
        .try_reserve_exact(lists.len())
        .map_err(|_| limit("buffered term directory allocation failed"))?;
    let mut postings_file = Vec::new();
    let mut total_postings = 0_u64;
    let mut page_ordinal = 0_u64;
    let mut previous_page_crc = 0_u32;
    let mut previous_key: Option<&TermKey> = None;

    for list in lists {
        if previous_key.is_some_and(|key| key >= &list.key) || list.postings.is_empty() {
            return Err(limit("buffered term posting lists are not canonical"));
        }
        let posting_count = u32::try_from(list.postings.len())
            .map_err(|_| limit("term posting count exceeds u32"))?;
        if list.postings.windows(2).any(|pair| {
            pair[0].resource_id >= pair[1].resource_id
                || !pair[0].weight.is_finite()
                || pair[0].weight <= 0.0
        }) || list
            .postings
            .last()
            .is_some_and(|posting| !posting.weight.is_finite() || posting.weight <= 0.0)
        {
            return Err(limit(
                "buffered postings must have increasing IDs and finite positive weights",
            ));
        }
        total_postings = total_postings
            .checked_add(list.postings.len() as u64)
            .ok_or_else(|| limit("buffered posting count overflows"))?;
        if total_postings > limits.maximum_total_postings {
            return Err(limit("buffered posting count exceeds its limit"));
        }
        let extent_offset = postings_file.len() as u64;
        let first_page_ordinal = page_ordinal;
        let first_previous_page_crc = previous_page_crc;
        let mut page_count = 0_u32;
        let mut start = 0_usize;
        while start < list.postings.len() {
            let identity = PostingPageIdentity {
                tenant: list.key.tenant.clone(),
                term_id: list.key.term_id,
                page_ordinal,
                previous_page_crc,
                continuation: start != 0,
            };
            let mut encoded_bytes = posting_page_overhead(&identity)?;
            let mut end = start;
            while end < list.postings.len() && end - start < limits.page.maximum_records as usize {
                let next = posting_record_encoded_bytes(&list.postings[end])?;
                let Some(candidate_bytes) = encoded_bytes.checked_add(next) else {
                    return Err(limit("buffered posting page length overflows"));
                };
                if candidate_bytes > limits.page.maximum_page_bytes as usize {
                    break;
                }
                encoded_bytes = candidate_bytes;
                end += 1;
            }
            if end == start {
                return Err(limit("one weighted posting cannot fit a page"));
            }
            let page = encode_posting_page(&identity, &list.postings[start..end], limits.page)?;
            let next_file_bytes = (postings_file.len() as u64)
                .checked_add(page.len() as u64)
                .ok_or_else(|| limit("buffered posting file length overflows"))?;
            if next_file_bytes > limits.maximum_postings_bytes {
                return Err(limit("buffered posting file exceeds its byte limit"));
            }
            postings_file
                .try_reserve(page.len())
                .map_err(|_| limit("buffered posting file allocation failed"))?;
            postings_file.extend_from_slice(&page);
            previous_page_crc = posting_page_chain_crc(&page);
            page_ordinal = page_ordinal
                .checked_add(1)
                .ok_or_else(|| limit("buffered posting page ordinal overflows"))?;
            page_count = page_count
                .checked_add(1)
                .ok_or_else(|| limit("buffered term page count overflows"))?;
            start = end;
        }
        let extent_length = (postings_file.len() as u64)
            .checked_sub(extent_offset)
            .ok_or_else(|| limit("buffered posting extent underflows"))?;
        directory_entries.push(TermDirectoryEntry {
            key: list.key.clone(),
            extent: PostingExtent {
                offset: extent_offset,
                length: extent_length,
                posting_count,
                page_count,
                first_page_ordinal,
                first_previous_page_crc,
                first_resource_id: list.postings[0].resource_id.clone(),
                last_resource_id: list.postings[list.postings.len() - 1].resource_id.clone(),
            },
        });
        previous_key = Some(&list.key);
    }
    let term_directory = build_term_directory(&directory_entries, limits.directory)?;
    Ok(BufferedPostingArtifact {
        term_directory,
        postings: postings_file,
        term_count: lists.len() as u64,
        posting_count: total_postings,
        page_count: page_ordinal,
    })
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;
    use std::time::Duration;

    use cognivium_common::{Deadline, ResourceBudget};
    use cognivium_index_api::ArtifactByteSource;
    use cognivium_types::{CommitSeq, ResourceId, TenantId};

    use super::*;
    use crate::{
        PagedSparseReadBudget, PostingExtentReadLimits, PostingExtentReader, TermDirectory,
    };

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let value = self
                .0
                .get(start..start + output.len())
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
            output.copy_from_slice(value);
            Ok(())
        }
    }

    fn limits() -> PostingArtifactBuildLimits {
        PostingArtifactBuildLimits {
            page: PostingPageLimits {
                maximum_page_bytes: 256,
                maximum_records: 2,
                maximum_tenant_bytes: 32,
                maximum_resource_id_bytes: 64,
            },
            directory: TermDirectoryLimits {
                leaf_page_bytes: 256,
                maximum_root_bytes: 16 * 1024,
                maximum_entries: 100,
                maximum_leaves: 100,
                maximum_tenant_bytes: 32,
                maximum_resource_id_bytes: 64,
                maximum_directory_bytes: 1024 * 1024,
            },
            maximum_terms: 100,
            maximum_total_postings: 1_000,
            maximum_postings_bytes: 1024 * 1024,
        }
    }

    fn posting(id: &str, weight: f32) -> PagedWeightedPosting {
        PagedWeightedPosting {
            resource_id: ResourceId::parse(id).unwrap(),
            source_commit: CommitSeq(8),
            weight,
        }
    }

    fn list(tenant: &str, term_id: u32, ids: &[&str]) -> TermPostingList {
        TermPostingList {
            key: TermKey {
                tenant: TenantId::parse(tenant).unwrap(),
                term_id,
            },
            postings: ids
                .iter()
                .enumerate()
                .map(|(index, id)| posting(id, index as f32 + 1.0))
                .collect(),
        }
    }

    #[test]
    fn buffered_pair_routes_and_reads_multi_page_terms_exactly() {
        let lists = [
            list("a", 1, &["a-1", "a-2", "a-3"]),
            list("a", 9, &["b-1"]),
            list("b", 1, &["hidden"]),
        ];
        let artifact = build_buffered_posting_artifact(&lists, limits()).unwrap();
        assert_eq!(artifact.term_count, 3);
        assert_eq!(artifact.posting_count, 5);
        assert_eq!(artifact.page_count, 4);
        let mut caller =
            ResourceBudget::new(100, 1024 * 1024, Deadline::after(Duration::from_secs(2)));
        let mut budget = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let directory = TermDirectory::open(
            Arc::new(Bytes(artifact.term_directory)),
            limits().directory,
            &mut budget,
        )
        .unwrap();
        let key = TermKey {
            tenant: TenantId::parse("a").unwrap(),
            term_id: 1,
        };
        let extent = directory.lookup(&key, &mut budget).unwrap().unwrap();
        assert_eq!(extent.page_count, 2);
        let reader = PostingExtentReader::open(
            Arc::new(Bytes(artifact.postings)),
            directory.postings_bytes(),
            PostingExtentReadLimits {
                page: limits().page,
                maximum_extent_bytes: 1024 * 1024,
                maximum_pages: 100,
                maximum_postings: 1_000,
            },
        )
        .unwrap();
        let found = reader.read(&key, &extent, &mut budget).unwrap();
        assert_eq!(
            found
                .iter()
                .map(|value| value.resource_id.as_str())
                .collect::<Vec<_>>(),
            ["a-1", "a-2", "a-3"]
        );
    }

    #[test]
    fn unordered_duplicate_oversize_and_capacity_fail_before_success() {
        let duplicate = [list("a", 1, &["a"]), list("a", 1, &["b"])];
        assert!(build_buffered_posting_artifact(&duplicate, limits()).is_err());
        let unsorted = [list("b", 1, &["a"]), list("a", 1, &["b"])];
        assert!(build_buffered_posting_artifact(&unsorted, limits()).is_err());
        let across_pages = [list("a", 1, &["a", "z", "b"])];
        assert!(build_buffered_posting_artifact(&across_pages, limits()).is_err());
        let mut small = limits();
        small.maximum_total_postings = 1;
        assert!(build_buffered_posting_artifact(&[list("a", 1, &["a", "b"])], small).is_err());
        let mut small = limits();
        small.maximum_postings_bytes = 1;
        assert!(build_buffered_posting_artifact(&[list("a", 1, &["a"])], small).is_err());
    }
}
