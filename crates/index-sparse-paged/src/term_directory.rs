use std::sync::Arc;

use cognivium_common::{Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_types::{ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use crate::source_io::{PagedSparseReadBudget, read_source};

mod query_leaf;

const FILE_MAGIC: &[u8; 8] = b"CVSPTD01";
const LEAF_MAGIC: &[u8; 8] = b"CVSPTL01";
const FORMAT_MAJOR: u16 = 1;
const FORMAT_MINOR: u16 = 0;
const FILE_HEADER_BYTES: usize = 72;
const FILE_HEADER_CRC_OFFSET: usize = 64;
const LEAF_HEADER_BYTES: usize = 48;
const LEAF_HEADER_CRC_OFFSET: usize = 40;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TermDirectoryLimits {
    pub leaf_page_bytes: u32,
    pub maximum_root_bytes: u32,
    pub maximum_entries: u64,
    pub maximum_leaves: u32,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
    pub maximum_directory_bytes: u64,
}

impl TermDirectoryLimits {
    pub fn validate(self) -> Result<Self> {
        if !(256..=4 * 1024 * 1024).contains(&self.leaf_page_bytes)
            || self.maximum_root_bytes == 0
            || self.maximum_root_bytes > 4 * 1024 * 1024
            || self.maximum_entries == 0
            || self.maximum_leaves == 0
            || self.maximum_tenant_bytes == 0
            || self.maximum_tenant_bytes > 4_096
            || self.maximum_resource_id_bytes == 0
            || self.maximum_resource_id_bytes > 4_096
            || self.maximum_directory_bytes < FILE_HEADER_BYTES as u64
        {
            return Err(limit("term directory limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct TermKey {
    pub tenant: TenantId,
    pub term_id: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostingExtent {
    pub offset: u64,
    pub length: u64,
    pub posting_count: u32,
    pub page_count: u32,
    pub first_page_ordinal: u64,
    pub first_previous_page_crc: u32,
    pub first_resource_id: ResourceId,
    pub last_resource_id: ResourceId,
}

/// Fixed fields needed to bound a read before decoding the ID fences.
#[derive(Debug, Clone, Copy)]
pub(crate) struct PostingSpan {
    pub(crate) offset: u64,
    pub(crate) length: u64,
    pub(crate) posting_count: u32,
    pub(crate) page_count: u32,
    pub(crate) first_page_ordinal: u64,
}

impl PostingExtent {
    pub(crate) fn span(&self) -> PostingSpan {
        PostingSpan {
            offset: self.offset,
            length: self.length,
            posting_count: self.posting_count,
            page_count: self.page_count,
            first_page_ordinal: self.first_page_ordinal,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TermDirectoryEntry {
    pub key: TermKey,
    pub extent: PostingExtent,
}

#[derive(Debug, Clone)]
struct RootEntry {
    page_ordinal: u64,
    offset: u64,
    length: u32,
    entry_count: u32,
    leaf_crc: u32,
    first_key: TermKey,
    last_key: TermKey,
    first_posting_offset: u64,
    last_posting_end: u64,
}

#[derive(Debug)]
struct BuiltLeaf {
    bytes: Vec<u8>,
    first_key: TermKey,
    last_key: TermKey,
    first_posting_offset: u64,
    last_posting_end: u64,
    entry_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TermLeafDescriptor {
    pub(crate) length: u32,
    pub(crate) crc: u32,
    pub(crate) first_key: TermKey,
    pub(crate) last_key: TermKey,
    pub(crate) first_posting_offset: u64,
    pub(crate) last_posting_end: u64,
    pub(crate) entry_count: u32,
}

pub(crate) fn term_entry_encoded_bytes(entry: &TermDirectoryEntry) -> Result<usize> {
    encoded_entry_bytes(entry)
}

pub(crate) fn encode_term_leaf_page(
    entries: &[TermDirectoryEntry],
    ordinal: u64,
    limits: TermDirectoryLimits,
) -> Result<(Vec<u8>, TermLeafDescriptor)> {
    let mut leaves = Vec::with_capacity(1);
    finish_leaf(&mut leaves, entries, ordinal, limits.validate()?)?;
    let leaf = leaves.pop().expect("finish_leaf emits one leaf");
    let descriptor = TermLeafDescriptor {
        length: checked_u32(leaf.bytes.len(), "leaf length")?,
        crc: checksum::hash(&leaf.bytes),
        first_key: leaf.first_key,
        last_key: leaf.last_key,
        first_posting_offset: leaf.first_posting_offset,
        last_posting_end: leaf.last_posting_end,
        entry_count: leaf.entry_count,
    };
    Ok((leaf.bytes, descriptor))
}

pub(crate) fn encode_term_directory_prefix(
    leaves: &[TermLeafDescriptor],
    entry_count: u64,
    postings_bytes: u64,
    limits: TermDirectoryLimits,
) -> Result<(Vec<u8>, u64)> {
    let limits = limits.validate()?;
    if leaves.len() > limits.maximum_leaves as usize
        || (entry_count == 0) != leaves.is_empty()
        || leaves
            .iter()
            .map(|leaf| u64::from(leaf.entry_count))
            .sum::<u64>()
            != entry_count
    {
        return Err(limit("streamed term directory leaf shape is invalid"));
    }
    let root_bytes = leaves.iter().try_fold(0_usize, |total, leaf| {
        total
            .checked_add(encoded_root_bytes(&leaf.first_key, &leaf.last_key)?)
            .ok_or_else(|| limit("term directory root length overflows"))
    })?;
    if root_bytes > limits.maximum_root_bytes as usize {
        return Err(limit("term directory root exceeds its byte limit"));
    }
    let leaves_offset = (FILE_HEADER_BYTES as u64)
        .checked_add(root_bytes as u64)
        .ok_or_else(|| limit("term directory leaf offset overflows"))?;
    let file_bytes = leaves.iter().try_fold(leaves_offset, |total, leaf| {
        total
            .checked_add(u64::from(leaf.length))
            .ok_or_else(|| limit("term directory file length overflows"))
    })?;
    if file_bytes > limits.maximum_directory_bytes {
        return Err(limit("term directory file exceeds its byte limit"));
    }
    let mut root = Vec::with_capacity(root_bytes);
    let mut offset = leaves_offset;
    for (ordinal, leaf) in leaves.iter().enumerate() {
        put_u64(&mut root, ordinal as u64);
        put_u64(&mut root, offset);
        put_u32(&mut root, leaf.length);
        put_u32(&mut root, leaf.entry_count);
        put_u32(&mut root, leaf.crc);
        encode_key(&mut root, &leaf.first_key)?;
        encode_key(&mut root, &leaf.last_key)?;
        put_u64(&mut root, leaf.first_posting_offset);
        put_u64(&mut root, leaf.last_posting_end);
        offset = offset
            .checked_add(u64::from(leaf.length))
            .ok_or_else(|| limit("term directory leaf offset overflows"))?;
    }
    let mut output = Vec::with_capacity(FILE_HEADER_BYTES + root.len());
    output.extend_from_slice(FILE_MAGIC);
    put_u16(&mut output, FORMAT_MAJOR);
    put_u16(&mut output, FORMAT_MINOR);
    put_u32(&mut output, FILE_HEADER_BYTES as u32);
    put_u64(&mut output, entry_count);
    put_u32(&mut output, checked_u32(leaves.len(), "leaf count")?);
    put_u32(&mut output, limits.leaf_page_bytes);
    put_u32(&mut output, checked_u32(root.len(), "root length")?);
    put_u32(&mut output, checksum::hash(&root));
    put_u64(&mut output, leaves_offset);
    put_u64(&mut output, file_bytes);
    put_u64(&mut output, postings_bytes);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    output.extend_from_slice(&root);
    let crc = calculate_crc_with_zero(&output[..FILE_HEADER_BYTES], FILE_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut output, FILE_HEADER_CRC_OFFSET, crc)?;
    Ok((output, file_bytes))
}

#[derive(Debug)]
pub struct TermDirectory {
    source: Arc<dyn ArtifactByteSource>,
    roots: Vec<RootEntry>,
    limits: TermDirectoryLimits,
    entry_count: u64,
    postings_bytes: u64,
}

fn verify_leaf_checksum(leaf: &[u8], root: &RootEntry) -> Result<()> {
    if checksum::hash(leaf) != root.leaf_crc {
        return Err(corrupt("term directory leaf root CRC mismatch"));
    }
    Ok(())
}

impl TermDirectory {
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        limits: TermDirectoryLimits,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        if source.len() < FILE_HEADER_BYTES as u64 || source.len() > limits.maximum_directory_bytes
        {
            return Err(corrupt("term directory file length is invalid"));
        }
        let header = read_source(&*source, 0, FILE_HEADER_BYTES, budget)?;
        if header.get(..8) != Some(FILE_MAGIC) {
            return Err(corrupt("term directory magic is invalid"));
        }
        if read_u16(&header, 8)? != FORMAT_MAJOR || read_u16(&header, 10)? != FORMAT_MINOR {
            return Err(incompatible("term directory version is unsupported"));
        }
        if read_usize_u32(&header, 12)? != FILE_HEADER_BYTES {
            return Err(corrupt("term directory header length is invalid"));
        }
        let entry_count = read_u64(&header, 16)?;
        let leaf_count = read_usize_u32(&header, 24)?;
        let leaf_page_bytes = read_u32(&header, 28)?;
        let root_bytes = read_usize_u32(&header, 32)?;
        let root_crc = read_u32(&header, 36)?;
        let leaves_offset = read_u64(&header, 40)?;
        let file_bytes = read_u64(&header, 48)?;
        let postings_bytes = read_u64(&header, 56)?;
        let header_crc = read_u32(&header, FILE_HEADER_CRC_OFFSET)?;
        if read_u32(&header, 68)? != 0
            || calculate_crc_with_zero(&header, FILE_HEADER_CRC_OFFSET)? != header_crc
            || leaf_page_bytes != limits.leaf_page_bytes
            || entry_count > limits.maximum_entries
            || leaf_count > limits.maximum_leaves as usize
            || root_bytes > limits.maximum_root_bytes as usize
            || leaves_offset
                != (FILE_HEADER_BYTES as u64)
                    .checked_add(root_bytes as u64)
                    .ok_or_else(|| corrupt("term directory root offset overflows"))?
            || file_bytes != source.len()
            || (entry_count == 0) != (leaf_count == 0)
            || (leaf_count == 0) != (root_bytes == 0)
        {
            return Err(corrupt("term directory header contract is invalid"));
        }
        let root = read_source(&*source, FILE_HEADER_BYTES as u64, root_bytes, budget)?;
        if checksum::hash(&root) != root_crc {
            return Err(corrupt("term directory root CRC mismatch"));
        }
        let roots = decode_roots(&root, leaf_count, limits)?;
        validate_roots(
            &roots,
            entry_count,
            leaves_offset,
            file_bytes,
            postings_bytes,
            limits,
        )?;
        Ok(Self {
            source,
            roots,
            limits,
            entry_count,
            postings_bytes,
        })
    }

    pub const fn entry_count(&self) -> u64 {
        self.entry_count
    }

    pub const fn postings_bytes(&self) -> u64 {
        self.postings_bytes
    }

    pub fn resident_memory_bytes(&self) -> Result<u64> {
        let mut bytes = (self.roots.capacity() as u64)
            .checked_mul(std::mem::size_of::<RootEntry>() as u64)
            .ok_or_else(|| limit("term directory resident memory overflows"))?;
        for root in &self.roots {
            bytes = bytes
                .checked_add(root.first_key.tenant.allocation_bytes() as u64)
                .and_then(|value| value.checked_add(root.last_key.tenant.allocation_bytes() as u64))
                .ok_or_else(|| limit("term directory resident memory overflows"))?;
        }
        Ok(bytes.saturating_add(256))
    }

    fn root_for(&self, key: &TermKey) -> Result<Option<&RootEntry>> {
        validate_key(key, self.limits)?;
        let index = self.roots.partition_point(|root| root.last_key < *key);
        Ok(self.roots.get(index).filter(|root| key >= &root.first_key))
    }

    fn read_leaf(
        &self,
        root: &RootEntry,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<Vec<u8>> {
        let leaf = read_source(&*self.source, root.offset, root.length as usize, budget)?;
        verify_leaf_checksum(&leaf, root)?;
        Ok(leaf)
    }

    pub fn lookup(
        &self,
        key: &TermKey,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<Option<PostingExtent>> {
        let Some(root) = self.root_for(key)? else {
            return Ok(None);
        };
        let leaf = self.read_leaf(root, budget)?;
        let entries = decode_leaf(&leaf, root, self.limits)?;
        match entries.binary_search_by(|entry| entry.key.cmp(key)) {
            Ok(found) => Ok(Some(entries[found].extent.clone())),
            Err(_) => Ok(None),
        }
    }

    /// Visits every canonical entry while retaining at most one decoded leaf.
    /// Root fences, leaf CRCs and cross-leaf key order are revalidated during
    /// the pass so callers can use this as a deep-scrub primitive.
    pub fn visit_entries(
        &self,
        budget: &mut PagedSparseReadBudget<'_>,
        mut visitor: impl FnMut(&TermDirectoryEntry, &mut PagedSparseReadBudget<'_>) -> Result<()>,
    ) -> Result<u64> {
        self.visit_with_following(budget, |entry, _, budget| visitor(entry, budget))
    }

    /// The suffix is limited to the same fully verified leaf.
    pub(crate) fn visit_with_following(
        &self,
        budget: &mut PagedSparseReadBudget<'_>,
        mut visitor: impl FnMut(
            &TermDirectoryEntry,
            &[TermDirectoryEntry],
            &mut PagedSparseReadBudget<'_>,
        ) -> Result<()>,
    ) -> Result<u64> {
        let mut previous_key: Option<TermKey> = None;
        let mut visited = 0_u64;
        for root in &self.roots {
            budget.check_deadline()?;
            let leaf = self.read_leaf(root, budget)?;
            let mut entries = decode_leaf(&leaf, root, self.limits)?.into_iter();
            while let Some(entry) = entries.next() {
                if previous_key.as_ref().is_some_and(|key| key >= &entry.key) {
                    return Err(corrupt(
                        "term directory entries are not increasing across leaves",
                    ));
                }
                visitor(&entry, entries.as_slice(), budget)?;
                previous_key = Some(entry.key);
                visited = visited
                    .checked_add(1)
                    .ok_or_else(|| corrupt("term directory visited count overflows"))?;
            }
        }
        if visited != self.entry_count {
            return Err(corrupt("term directory visited count is inconsistent"));
        }
        Ok(self.roots.len() as u64)
    }
}

pub fn build_term_directory(
    entries: &[TermDirectoryEntry],
    limits: TermDirectoryLimits,
) -> Result<Vec<u8>> {
    let limits = limits.validate()?;
    validate_entries(entries, limits, 0)?;
    let mut leaves = Vec::<BuiltLeaf>::new();
    let mut page_entries = Vec::new();
    let mut payload_bytes = 0_usize;
    for entry in entries {
        let encoded_bytes = encoded_entry_bytes(entry)?;
        if LEAF_HEADER_BYTES
            .checked_add(encoded_bytes)
            .is_none_or(|bytes| bytes > limits.leaf_page_bytes as usize)
        {
            return Err(limit("one term directory entry cannot fit a leaf page"));
        }
        if !page_entries.is_empty()
            && LEAF_HEADER_BYTES
                .checked_add(payload_bytes)
                .and_then(|bytes| bytes.checked_add(encoded_bytes))
                .is_none_or(|bytes| bytes > limits.leaf_page_bytes as usize)
        {
            let page_ordinal = leaves.len() as u64;
            finish_leaf(&mut leaves, &page_entries, page_ordinal, limits)?;
            page_entries.clear();
            payload_bytes = 0;
        }
        page_entries.push(entry.clone());
        payload_bytes = payload_bytes
            .checked_add(encoded_bytes)
            .ok_or_else(|| limit("term directory leaf payload overflows"))?;
    }
    if !page_entries.is_empty() {
        let page_ordinal = leaves.len() as u64;
        finish_leaf(&mut leaves, &page_entries, page_ordinal, limits)?;
    }
    if leaves.len() > limits.maximum_leaves as usize {
        return Err(limit("term directory leaf count exceeds its limit"));
    }
    let root_bytes = leaves.iter().try_fold(0_usize, |total, leaf| {
        total
            .checked_add(encoded_root_bytes(&leaf.first_key, &leaf.last_key)?)
            .ok_or_else(|| limit("term directory root length overflows"))
    })?;
    if root_bytes > limits.maximum_root_bytes as usize {
        return Err(limit("term directory root exceeds its byte limit"));
    }
    let leaves_offset = (FILE_HEADER_BYTES as u64)
        .checked_add(root_bytes as u64)
        .ok_or_else(|| limit("term directory leaf offset overflows"))?;
    let file_bytes = leaves.iter().try_fold(leaves_offset, |total, leaf| {
        total
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("term directory file length overflows"))
    })?;
    if file_bytes > limits.maximum_directory_bytes {
        return Err(limit("term directory file exceeds its byte limit"));
    }
    let mut root = Vec::new();
    root.try_reserve_exact(root_bytes)
        .map_err(|_| limit("term directory root allocation failed"))?;
    let mut next_offset = leaves_offset;
    for (ordinal, leaf) in leaves.iter().enumerate() {
        put_u64(&mut root, ordinal as u64);
        put_u64(&mut root, next_offset);
        put_u32(&mut root, checked_u32(leaf.bytes.len(), "leaf length")?);
        put_u32(&mut root, leaf.entry_count);
        put_u32(&mut root, checksum::hash(&leaf.bytes));
        encode_key(&mut root, &leaf.first_key)?;
        encode_key(&mut root, &leaf.last_key)?;
        put_u64(&mut root, leaf.first_posting_offset);
        put_u64(&mut root, leaf.last_posting_end);
        next_offset = next_offset
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("term directory leaf offset overflows"))?;
    }
    debug_assert_eq!(root.len(), root_bytes);
    let mut output = Vec::new();
    output
        .try_reserve_exact(file_bytes as usize)
        .map_err(|_| limit("term directory file allocation failed"))?;
    output.extend_from_slice(FILE_MAGIC);
    put_u16(&mut output, FORMAT_MAJOR);
    put_u16(&mut output, FORMAT_MINOR);
    put_u32(&mut output, FILE_HEADER_BYTES as u32);
    put_u64(&mut output, entries.len() as u64);
    put_u32(&mut output, checked_u32(leaves.len(), "leaf count")?);
    put_u32(&mut output, limits.leaf_page_bytes);
    put_u32(&mut output, checked_u32(root.len(), "root length")?);
    put_u32(&mut output, checksum::hash(&root));
    put_u64(&mut output, leaves_offset);
    put_u64(&mut output, file_bytes);
    let postings_bytes = entries.last().map_or(0, |entry| {
        entry.extent.offset.saturating_add(entry.extent.length)
    });
    put_u64(&mut output, postings_bytes);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    debug_assert_eq!(output.len(), FILE_HEADER_BYTES);
    output.extend_from_slice(&root);
    for leaf in leaves {
        output.extend_from_slice(&leaf.bytes);
    }
    let header_crc = calculate_crc_with_zero(&output[..FILE_HEADER_BYTES], FILE_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut output, FILE_HEADER_CRC_OFFSET, header_crc)?;
    debug_assert_eq!(output.len() as u64, file_bytes);
    Ok(output)
}

fn finish_leaf(
    leaves: &mut Vec<BuiltLeaf>,
    entries: &[TermDirectoryEntry],
    page_ordinal: u64,
    limits: TermDirectoryLimits,
) -> Result<()> {
    let first = entries
        .first()
        .ok_or_else(|| limit("term directory leaf cannot be empty"))?;
    let last = entries.last().expect("non-empty checked");
    let payload_bytes = entries.iter().try_fold(0_usize, |total, entry| {
        total
            .checked_add(encoded_entry_bytes(entry)?)
            .ok_or_else(|| limit("term directory leaf payload overflows"))
    })?;
    let total_bytes = LEAF_HEADER_BYTES
        .checked_add(payload_bytes)
        .ok_or_else(|| limit("term directory leaf length overflows"))?;
    if total_bytes > limits.leaf_page_bytes as usize {
        return Err(limit("term directory leaf exceeds its byte limit"));
    }
    let mut leaf = Vec::new();
    leaf.try_reserve_exact(total_bytes)
        .map_err(|_| limit("term directory leaf allocation failed"))?;
    leaf.extend_from_slice(LEAF_MAGIC);
    put_u16(&mut leaf, FORMAT_MAJOR);
    put_u16(&mut leaf, FORMAT_MINOR);
    put_u32(&mut leaf, LEAF_HEADER_BYTES as u32);
    put_u64(&mut leaf, page_ordinal);
    put_u32(&mut leaf, checked_u32(entries.len(), "leaf entry count")?);
    put_u32(&mut leaf, checked_u32(payload_bytes, "leaf payload")?);
    put_u32(&mut leaf, 0);
    put_u32(&mut leaf, 0);
    put_u32(&mut leaf, 0);
    put_u32(&mut leaf, 0);
    debug_assert_eq!(leaf.len(), LEAF_HEADER_BYTES);
    let payload_start = leaf.len();
    for entry in entries {
        encode_entry(&mut leaf, entry)?;
    }
    let payload_crc = checksum::hash(&leaf[payload_start..]);
    overwrite_u32(&mut leaf, 32, payload_crc)?;
    overwrite_u32(&mut leaf, 36, payload_crc)?;
    let header_crc = calculate_crc_with_zero(&leaf[..LEAF_HEADER_BYTES], LEAF_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut leaf, LEAF_HEADER_CRC_OFFSET, header_crc)?;
    leaves.push(BuiltLeaf {
        bytes: leaf,
        first_key: first.key.clone(),
        last_key: last.key.clone(),
        first_posting_offset: first.extent.offset,
        last_posting_end: last
            .extent
            .offset
            .checked_add(last.extent.length)
            .ok_or_else(|| limit("posting extent end overflows"))?,
        entry_count: entries.len() as u32,
    });
    Ok(())
}

fn decode_roots(bytes: &[u8], count: usize, limits: TermDirectoryLimits) -> Result<Vec<RootEntry>> {
    let mut cursor = Cursor::new(bytes);
    let mut roots = Vec::new();
    roots
        .try_reserve_exact(count)
        .map_err(|_| limit("term directory root allocation failed"))?;
    for _ in 0..count {
        roots.push(RootEntry {
            page_ordinal: cursor.u64()?,
            offset: cursor.u64()?,
            length: cursor.u32()?,
            entry_count: cursor.u32()?,
            leaf_crc: cursor.u32()?,
            first_key: cursor.key(limits)?,
            last_key: cursor.key(limits)?,
            first_posting_offset: cursor.u64()?,
            last_posting_end: cursor.u64()?,
        });
    }
    if !cursor.finished() {
        return Err(corrupt("term directory root has trailing bytes"));
    }
    Ok(roots)
}

fn validate_roots(
    roots: &[RootEntry],
    entry_count: u64,
    leaves_offset: u64,
    file_bytes: u64,
    postings_bytes: u64,
    limits: TermDirectoryLimits,
) -> Result<()> {
    let mut expected_leaf_offset = leaves_offset;
    let mut expected_posting_offset = 0_u64;
    let mut counted_entries = 0_u64;
    let mut previous_last: Option<&TermKey> = None;
    for (ordinal, root) in roots.iter().enumerate() {
        validate_key(&root.first_key, limits)?;
        validate_key(&root.last_key, limits)?;
        let leaf_end = root
            .offset
            .checked_add(u64::from(root.length))
            .ok_or_else(|| corrupt("term directory leaf extent overflows"))?;
        if root.page_ordinal != ordinal as u64
            || root.offset != expected_leaf_offset
            || root.length as usize > limits.leaf_page_bytes as usize
            || root.length as usize <= LEAF_HEADER_BYTES
            || root.entry_count == 0
            || root.first_key > root.last_key
            || previous_last.is_some_and(|key| key >= &root.first_key)
            || root.first_posting_offset != expected_posting_offset
            || root.last_posting_end <= root.first_posting_offset
            || leaf_end > file_bytes
        {
            return Err(corrupt("term directory root entry is invalid"));
        }
        counted_entries = counted_entries
            .checked_add(u64::from(root.entry_count))
            .ok_or_else(|| corrupt("term directory entry count overflows"))?;
        expected_leaf_offset = leaf_end;
        expected_posting_offset = root.last_posting_end;
        previous_last = Some(&root.last_key);
    }
    if counted_entries != entry_count
        || expected_leaf_offset != file_bytes
        || expected_posting_offset != postings_bytes
        || (roots.is_empty() && postings_bytes != 0)
    {
        return Err(corrupt("term directory root totals are inconsistent"));
    }
    Ok(())
}

fn leaf_payload<'a>(bytes: &'a [u8], root: &RootEntry) -> Result<&'a [u8]> {
    if bytes.len() < LEAF_HEADER_BYTES || bytes.get(..8) != Some(LEAF_MAGIC) {
        return Err(corrupt("term directory leaf magic or length is invalid"));
    }
    if read_u16(bytes, 8)? != FORMAT_MAJOR || read_u16(bytes, 10)? != FORMAT_MINOR {
        return Err(incompatible("term directory leaf version is unsupported"));
    }
    let header_bytes = read_usize_u32(bytes, 12)?;
    let page_ordinal = read_u64(bytes, 16)?;
    let entry_count = read_usize_u32(bytes, 24)?;
    let payload_bytes = read_usize_u32(bytes, 28)?;
    let encoded_crc = read_u32(bytes, 32)?;
    let decoded_crc = read_u32(bytes, 36)?;
    let header_crc = read_u32(bytes, LEAF_HEADER_CRC_OFFSET)?;
    if read_u32(bytes, 44)? != 0
        || header_bytes != LEAF_HEADER_BYTES
        || page_ordinal != root.page_ordinal
        || entry_count != root.entry_count as usize
        || header_bytes.checked_add(payload_bytes) != Some(bytes.len())
        || calculate_crc_with_zero(&bytes[..LEAF_HEADER_BYTES], LEAF_HEADER_CRC_OFFSET)?
            != header_crc
    {
        return Err(corrupt("term directory leaf header is invalid"));
    }
    let payload = &bytes[LEAF_HEADER_BYTES..];
    if !crate::raw_crc::matches(payload, encoded_crc, decoded_crc) {
        return Err(corrupt("term directory leaf payload CRC mismatch"));
    }
    Ok(payload)
}

fn decode_leaf(
    bytes: &[u8],
    root: &RootEntry,
    limits: TermDirectoryLimits,
) -> Result<Vec<TermDirectoryEntry>> {
    let payload = leaf_payload(bytes, root)?;
    let entry_count = root.entry_count as usize;
    let mut cursor = Cursor::new(payload);
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(entry_count)
        .map_err(|_| limit("term directory leaf decode allocation failed"))?;
    for _ in 0..entry_count {
        entries.push(cursor.entry(limits)?);
    }
    if !cursor.finished() {
        return Err(corrupt("term directory leaf has trailing bytes"));
    }
    validate_entries(&entries, limits, root.first_posting_offset)
        .map_err(|error| corrupt(error.message))?;
    let first = entries
        .first()
        .ok_or_else(|| corrupt("term directory leaf is empty"))?;
    let last = entries.last().expect("non-empty checked");
    let last_end = last
        .extent
        .offset
        .checked_add(last.extent.length)
        .ok_or_else(|| corrupt("posting extent end overflows"))?;
    if first.key != root.first_key
        || last.key != root.last_key
        || first.extent.offset != root.first_posting_offset
        || last_end != root.last_posting_end
    {
        return Err(corrupt("term directory leaf does not match its root fence"));
    }
    Ok(entries)
}

fn validate_entries(
    entries: &[TermDirectoryEntry],
    limits: TermDirectoryLimits,
    first_posting_offset: u64,
) -> Result<()> {
    if entries.len() as u64 > limits.maximum_entries {
        return Err(limit("term directory entry count exceeds its limit"));
    }
    let mut previous_key: Option<&TermKey> = None;
    let mut expected_posting_offset = first_posting_offset;
    for entry in entries {
        expected_posting_offset =
            validate_entry(entry, previous_key, expected_posting_offset, limits)?;
        previous_key = Some(&entry.key);
    }
    Ok(())
}

fn validate_entry(
    entry: &TermDirectoryEntry,
    previous_key: Option<&TermKey>,
    expected_posting_offset: u64,
    limits: TermDirectoryLimits,
) -> Result<u64> {
    validate_key(&entry.key, limits)?;
    validate_id(&entry.extent.first_resource_id, limits)?;
    validate_id(&entry.extent.last_resource_id, limits)?;
    let end = entry
        .extent
        .offset
        .checked_add(entry.extent.length)
        .ok_or_else(|| limit("posting extent end overflows"))?;
    if previous_key.is_some_and(|key| key >= &entry.key)
        || entry.extent.offset != expected_posting_offset
        || entry.extent.length == 0
        || entry.extent.posting_count == 0
        || entry.extent.page_count == 0
        || entry.extent.first_resource_id > entry.extent.last_resource_id
    {
        return Err(limit("term directory entries are not canonical"));
    }
    Ok(end)
}

fn validate_key(key: &TermKey, limits: TermDirectoryLimits) -> Result<()> {
    validate_bytes(
        key.tenant.as_str().len(),
        limits.maximum_tenant_bytes,
        "tenant",
    )
}

fn validate_id(id: &ResourceId, limits: TermDirectoryLimits) -> Result<()> {
    validate_bytes(
        id.as_str().len(),
        limits.maximum_resource_id_bytes,
        "resource ID",
    )
}

fn encoded_entry_bytes(entry: &TermDirectoryEntry) -> Result<usize> {
    encoded_key_bytes(&entry.key)
        .checked_add(8 + 8 + 4 + 4 + 8 + 4 + 4 + entry.extent.first_resource_id.as_str().len())
        .and_then(|bytes| {
            bytes
                .checked_add(4)
                .and_then(|value| value.checked_add(entry.extent.last_resource_id.as_str().len()))
        })
        .ok_or_else(|| limit("term directory entry length overflows"))
}

fn encoded_root_bytes(first: &TermKey, last: &TermKey) -> Result<usize> {
    28_usize
        .checked_add(encoded_key_bytes(first))
        .and_then(|bytes| bytes.checked_add(encoded_key_bytes(last)))
        .and_then(|bytes| bytes.checked_add(16))
        .ok_or_else(|| limit("term directory root entry length overflows"))
}

fn encoded_key_bytes(key: &TermKey) -> usize {
    4_usize
        .saturating_add(key.tenant.as_str().len())
        .saturating_add(4)
}

fn encode_entry(output: &mut Vec<u8>, entry: &TermDirectoryEntry) -> Result<()> {
    encode_key(output, &entry.key)?;
    put_u64(output, entry.extent.offset);
    put_u64(output, entry.extent.length);
    put_u32(output, entry.extent.posting_count);
    put_u32(output, entry.extent.page_count);
    put_u64(output, entry.extent.first_page_ordinal);
    put_u32(output, entry.extent.first_previous_page_crc);
    encode_string(output, entry.extent.first_resource_id.as_str())?;
    encode_string(output, entry.extent.last_resource_id.as_str())?;
    Ok(())
}

fn encode_key(output: &mut Vec<u8>, key: &TermKey) -> Result<()> {
    encode_string(output, key.tenant.as_str())?;
    put_u32(output, key.term_id);
    Ok(())
}

fn encode_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    put_u32(output, checked_u32(value.len(), "string length")?);
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

fn calculate_crc_with_zero(bytes: &[u8], offset: usize) -> Result<u32> {
    if offset.checked_add(4).is_none_or(|end| end > bytes.len()) {
        return Err(corrupt("CRC field is outside its header"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..offset]);
    hasher.update(&[0; 4]);
    hasher.update(&bytes[offset + 4..]);
    Ok(hasher.finalize())
}

fn validate_bytes(actual: usize, maximum: u32, field: &str) -> Result<()> {
    if actual == 0 || actual > maximum as usize {
        return Err(limit(format!("term directory {field} length is invalid")));
    }
    Ok(())
}

fn checked_u32(value: usize, field: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(format!("term directory {field} exceeds u32")))
}

fn put_u16(output: &mut Vec<u8>, value: u16) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u32(output: &mut Vec<u8>, value: u32) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn put_u64(output: &mut Vec<u8>, value: u64) {
    output.extend_from_slice(&value.to_le_bytes());
}

fn overwrite_u32(output: &mut [u8], offset: usize, value: u32) -> Result<()> {
    output
        .get_mut(offset..offset.saturating_add(4))
        .ok_or_else(|| corrupt("term directory patch is outside its buffer"))?
        .copy_from_slice(&value.to_le_bytes());
    Ok(())
}

fn read_u16(bytes: &[u8], offset: usize) -> Result<u16> {
    Ok(u16::from_le_bytes(read_array(bytes, offset)?))
}

fn read_u32(bytes: &[u8], offset: usize) -> Result<u32> {
    Ok(u32::from_le_bytes(read_array(bytes, offset)?))
}

fn read_u64(bytes: &[u8], offset: usize) -> Result<u64> {
    Ok(u64::from_le_bytes(read_array(bytes, offset)?))
}

fn read_usize_u32(bytes: &[u8], offset: usize) -> Result<usize> {
    usize::try_from(read_u32(bytes, offset)?)
        .map_err(|_| corrupt("term directory value does not fit this architecture"))
}

fn read_array<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset.saturating_add(N))
        .ok_or_else(|| corrupt("term directory is truncated"))?
        .try_into()
        .map_err(|_| corrupt("term directory field width is invalid"))
}

struct Cursor<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, position: 0 }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| corrupt("term directory cursor overflows"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("term directory payload is truncated"))?;
        self.position = end;
        Ok(value)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| corrupt("term directory u32 is truncated"))?,
        ))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| corrupt("term directory u64 is truncated"))?,
        ))
    }

    fn string(&mut self, maximum: u32, field: &str) -> Result<&'a str> {
        let length = usize::try_from(self.u32()?)
            .map_err(|_| corrupt("term directory string length is invalid"))?;
        if length == 0 || length > maximum as usize {
            return Err(corrupt(format!("term directory {field} length is invalid")));
        }
        std::str::from_utf8(self.take(length)?)
            .map_err(|_| corrupt(format!("term directory {field} is not UTF-8")))
    }

    fn key(&mut self, limits: TermDirectoryLimits) -> Result<TermKey> {
        let tenant = self.string(limits.maximum_tenant_bytes, "tenant")?;
        Ok(TermKey {
            tenant: TenantId::parse(tenant)
                .map_err(|_| corrupt("term directory tenant is invalid"))?,
            term_id: self.u32()?,
        })
    }

    fn span(&mut self) -> Result<PostingSpan> {
        Ok(PostingSpan {
            offset: self.u64()?,
            length: self.u64()?,
            posting_count: self.u32()?,
            page_count: self.u32()?,
            first_page_ordinal: self.u64()?,
        })
    }

    fn entry(&mut self, limits: TermDirectoryLimits) -> Result<TermDirectoryEntry> {
        let key = self.key(limits)?;
        let PostingSpan {
            offset,
            length,
            posting_count,
            page_count,
            first_page_ordinal,
        } = self.span()?;
        let first_previous_page_crc = self.u32()?;
        let first_resource_id = self.string(limits.maximum_resource_id_bytes, "resource ID")?;
        let first_resource_id = ResourceId::parse(first_resource_id)
            .map_err(|_| corrupt("term directory resource ID is invalid"))?;
        let last_resource_id = self.string(limits.maximum_resource_id_bytes, "resource ID")?;
        let last_resource_id = ResourceId::parse(last_resource_id)
            .map_err(|_| corrupt("term directory resource ID is invalid"))?;
        Ok(TermDirectoryEntry {
            key,
            extent: PostingExtent {
                offset,
                length,
                posting_count,
                page_count,
                first_page_ordinal,
                first_previous_page_crc,
                first_resource_id,
                last_resource_id,
            },
        })
    }

    fn finished(&self) -> bool {
        self.position == self.bytes.len()
    }
}

fn corrupt(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_CORRUPT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_SPARSE_LIMIT", message)
}

fn incompatible(message: impl Into<String>) -> StableError {
    StableError::new("INCOMPATIBLE_FORMAT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use cognivium_common::{Deadline, Digest, ResourceBudget};

    use super::*;

    #[derive(Debug)]
    struct BytesSource {
        bytes: Vec<u8>,
        calls: AtomicU64,
        bytes_read: AtomicU64,
    }

    impl ArtifactByteSource for BytesSource {
        fn len(&self) -> u64 {
            self.bytes.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::other("range overflow"))?;
            let source = self
                .bytes
                .get(start..end)
                .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
            output.copy_from_slice(source);
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.bytes_read
                .fetch_add(output.len() as u64, Ordering::Relaxed);
            Ok(())
        }
    }

    fn limits() -> TermDirectoryLimits {
        TermDirectoryLimits {
            leaf_page_bytes: 256,
            maximum_root_bytes: 16 * 1024,
            maximum_entries: 1_000,
            maximum_leaves: 100,
            maximum_tenant_bytes: 32,
            maximum_resource_id_bytes: 64,
            maximum_directory_bytes: 1024 * 1024,
        }
    }

    fn entry(tenant: &str, term_id: u32, offset: u64) -> TermDirectoryEntry {
        TermDirectoryEntry {
            key: TermKey {
                tenant: TenantId::parse(tenant).unwrap(),
                term_id,
            },
            extent: PostingExtent {
                offset,
                length: 100,
                posting_count: 2,
                page_count: 1,
                first_page_ordinal: u64::from(term_id),
                first_previous_page_crc: 0,
                first_resource_id: ResourceId::parse(format!("doc-{term_id:03}-a")).unwrap(),
                last_resource_id: ResourceId::parse(format!("doc-{term_id:03}-z")).unwrap(),
            },
        }
    }

    fn fixture_entries() -> Vec<TermDirectoryEntry> {
        (0..12)
            .map(|term_id| entry("tenant-a", term_id, u64::from(term_id) * 100))
            .collect()
    }

    fn caller_budget(io: u64) -> ResourceBudget {
        ResourceBudget::new(100, io, Deadline::after(Duration::from_secs(2)))
    }

    #[test]
    fn single_pass_crc_preserves_both_term_leaf_fields() {
        let source = Arc::new(BytesSource {
            bytes: build_term_directory(&fixture_entries(), limits()).unwrap(),
            calls: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        });
        let mut caller = caller_budget(1024 * 1024);
        let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let directory = TermDirectory::open(source.clone(), limits(), &mut request).unwrap();
        for root in &directory.roots {
            let start = root.offset as usize;
            let leaf = &source.bytes[start..start + root.length as usize];
            assert_eq!(checksum::hash(leaf), root.leaf_crc);
            crate::raw_crc::tests::check_fields(
                leaf,
                LEAF_HEADER_BYTES,
                LEAF_HEADER_CRC_OFFSET,
                "term directory leaf payload CRC mismatch",
                |bytes| decode_leaf(bytes, root, limits()).map(|_| ()),
            );
        }
        assert!(directory.roots.len() > 1);
    }

    #[test]
    fn term_leaf_batch_rejects_resigned_damage_in_unrequested_entries() {
        let entries = &fixture_entries()[..2];
        let mut caller = caller_budget(1024 * 1024);
        let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let original = TermDirectory::open(
            Arc::new(BytesSource {
                bytes: build_term_directory(entries, limits()).unwrap(),
                calls: AtomicU64::new(0),
                bytes_read: AtomicU64::new(0),
            }),
            limits(),
            &mut request,
        )
        .unwrap();
        assert_eq!(original.roots.len(), 1);
        for case in 0..5 {
            let mut altered = entries.to_vec();
            match case {
                0 => altered[1].extent.offset += 1,
                1 => altered[1].key.term_id = 0,
                2 => altered[1].extent.length += 1,
                3 => altered[1].key.term_id += 1,
                _ => {
                    altered[0].extent.page_count = 0;
                    altered[1].extent.last_resource_id = ResourceId::parse("bad").unwrap();
                }
            }
            let (mut bytes, _) = encode_term_leaf_page(&altered, 0, limits()).unwrap();
            if case == 4 {
                // Invalid UTF-8 late in the page takes precedence over the
                // earlier semantic defect, even after all CRCs are resealed.
                *bytes.last_mut().unwrap() = 0xff;
                let crc = checksum::hash(&bytes[LEAF_HEADER_BYTES..]);
                overwrite_u32(&mut bytes, 32, crc).unwrap();
                overwrite_u32(&mut bytes, 36, crc).unwrap();
                let header =
                    calculate_crc_with_zero(&bytes[..LEAF_HEADER_BYTES], LEAF_HEADER_CRC_OFFSET)
                        .unwrap();
                overwrite_u32(&mut bytes, LEAF_HEADER_CRC_OFFSET, header).unwrap();
            }
            let mut root = original.roots[0].clone();
            root.offset = 0;
            root.length = bytes.len() as u32;
            root.leaf_crc = checksum::hash(&bytes);
            let directory = TermDirectory {
                roots: vec![root],
                limits: limits(),
                entry_count: 2,
                postings_bytes: 200,
                source: Arc::new(BytesSource {
                    bytes,
                    calls: AtomicU64::new(0),
                    bytes_read: AtomicU64::new(0),
                }),
            };
            let key = &entries[0].key;
            let error = directory.lookup(key, &mut request).unwrap_err();
            assert_eq!(error.code, "PAGED_SPARSE_CORRUPT");
            if case == 4 {
                assert!(error.message.contains("UTF-8"));
            }
            let mut cursor = directory.query_cursor(&key.tenant);
            assert_eq!(cursor.lookup(key.term_id, &mut request).unwrap_err(), error);
        }
    }

    #[test]
    fn small_root_routes_one_leaf_and_has_a_stable_golden() {
        let bytes = build_term_directory(&fixture_entries(), limits()).unwrap();
        assert_eq!(
            Digest::blake3(&bytes).value,
            "94466f8d279f7141d304052c26071c4c8d1134447fe51f5806454822ffe9b25a"
        );
        let source = Arc::new(BytesSource {
            bytes,
            calls: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        });
        let mut caller = caller_budget(1024 * 1024);
        let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let directory = TermDirectory::open(source.clone(), limits(), &mut request).unwrap();
        assert_eq!(directory.entry_count(), 12);
        assert_eq!(directory.postings_bytes(), 1_200);
        let open_calls = source.calls.load(Ordering::Relaxed);
        assert_eq!(open_calls, 2);
        let found = directory
            .lookup(
                &TermKey {
                    tenant: TenantId::parse("tenant-a").unwrap(),
                    term_id: 7,
                },
                &mut request,
            )
            .unwrap()
            .unwrap();
        assert_eq!(found.offset, 700);
        assert_eq!(source.calls.load(Ordering::Relaxed), open_calls + 1);
        assert!(
            directory
                .lookup(
                    &TermKey {
                        tenant: TenantId::parse("tenant-b").unwrap(),
                        term_id: 7,
                    },
                    &mut request,
                )
                .unwrap()
                .is_none()
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), open_calls + 1);
    }

    #[test]
    fn empty_directory_never_reads_a_leaf() {
        let bytes = build_term_directory(&[], limits()).unwrap();
        let source = Arc::new(BytesSource {
            bytes,
            calls: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        });
        let mut caller = caller_budget(72);
        let mut request = PagedSparseReadBudget::new(&mut caller, 72).unwrap();
        let directory = TermDirectory::open(source.clone(), limits(), &mut request).unwrap();
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
        assert!(
            directory
                .lookup(
                    &TermKey {
                        tenant: TenantId::parse("tenant-a").unwrap(),
                        term_id: 1,
                    },
                    &mut request,
                )
                .unwrap()
                .is_none()
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn ordering_extent_budget_and_damage_fail_closed() {
        let mut entries = fixture_entries();
        entries.swap(0, 1);
        assert!(build_term_directory(&entries, limits()).is_err());
        let mut entries = fixture_entries();
        entries[1].extent.offset += 1;
        assert!(build_term_directory(&entries, limits()).is_err());

        let bytes = build_term_directory(&fixture_entries(), limits()).unwrap();
        let source = Arc::new(BytesSource {
            bytes: bytes.clone(),
            calls: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
        });
        let mut caller = caller_budget(1024 * 1024);
        let mut too_small = PagedSparseReadBudget::new(&mut caller, 71).unwrap();
        assert_eq!(
            TermDirectory::open(source, limits(), &mut too_small)
                .unwrap_err()
                .code,
            "BUDGET_EXCEEDED"
        );

        for offset in [8, 36, FILE_HEADER_BYTES, bytes.len() - 1] {
            let mut damaged = bytes.clone();
            damaged[offset] ^= 1;
            let source = Arc::new(BytesSource {
                bytes: damaged,
                calls: AtomicU64::new(0),
                bytes_read: AtomicU64::new(0),
            });
            let mut caller = caller_budget(1024 * 1024);
            let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
            let opened = TermDirectory::open(source, limits(), &mut request);
            if offset < FILE_HEADER_BYTES + read_usize_u32(&bytes, 32).unwrap() {
                assert!(opened.is_err());
            } else {
                let directory = opened.unwrap();
                assert!(
                    directory
                        .lookup(
                            &TermKey {
                                tenant: TenantId::parse("tenant-a").unwrap(),
                                term_id: 11,
                            },
                            &mut request,
                        )
                        .is_err()
                );
            }
        }
    }
}
