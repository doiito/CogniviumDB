//! Bounded `(tenant, resource)` directory for learned-sparse document metadata.

use std::sync::Arc;

use cognivium_common::{Digest, Result, StableError, checksum};
use cognivium_index_api::ArtifactByteSource;
use cognivium_index_sparse_core::SparseDocumentKey;
use cognivium_types::{CommitSeq, ResourceId, TenantId};
use serde::{Deserialize, Serialize};

use crate::source_io::{PagedSparseReadBudget, read_source};

const FILE_MAGIC: &[u8; 8] = b"CVSPDD01";
const LEAF_MAGIC: &[u8; 8] = b"CVSPDL01";
const FORMAT_MAJOR: u16 = 1;
const FORMAT_MINOR: u16 = 0;
const FILE_HEADER_BYTES: usize = 80;
const FILE_HEADER_CRC_OFFSET: usize = 72;
const LEAF_HEADER_BYTES: usize = 48;
const LEAF_HEADER_CRC_OFFSET: usize = 40;
const DIGEST_BYTES: usize = 32;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DocumentDirectoryLimits {
    pub leaf_page_bytes: u32,
    pub maximum_root_bytes: u32,
    pub maximum_entries: u64,
    pub maximum_leaves: u32,
    pub maximum_tenant_bytes: u32,
    pub maximum_resource_id_bytes: u32,
    pub maximum_directory_bytes: u64,
    pub maximum_total_sparse_entries: u64,
}

impl DocumentDirectoryLimits {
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
            || self.maximum_total_sparse_entries == 0
        {
            return Err(limit("document directory limits are invalid"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DocumentDirectoryEntry {
    pub key: SparseDocumentKey,
    pub source_commit: CommitSeq,
    pub sparse_entry_count: u32,
    pub sparse_digest: Digest,
}

#[derive(Debug, Clone)]
struct RootEntry {
    page_ordinal: u64,
    offset: u64,
    length: u32,
    entry_count: u32,
    leaf_crc: u32,
    first_key: SparseDocumentKey,
    last_key: SparseDocumentKey,
    sparse_entry_count: u64,
}

#[derive(Debug)]
struct BuiltLeaf {
    bytes: Vec<u8>,
    first_key: SparseDocumentKey,
    last_key: SparseDocumentKey,
    entry_count: u32,
    sparse_entry_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DocumentLeafDescriptor {
    pub(crate) length: u32,
    pub(crate) crc: u32,
    pub(crate) first_key: SparseDocumentKey,
    pub(crate) last_key: SparseDocumentKey,
    pub(crate) entry_count: u32,
    pub(crate) sparse_entry_count: u64,
}

pub(crate) fn document_entry_encoded_bytes(entry: &DocumentDirectoryEntry) -> Result<usize> {
    encoded_entry_bytes(entry)
}

pub(crate) fn encode_document_leaf_page(
    entries: &[DocumentDirectoryEntry],
    ordinal: u64,
    limits: DocumentDirectoryLimits,
) -> Result<(Vec<u8>, DocumentLeafDescriptor)> {
    let mut leaves = Vec::with_capacity(1);
    finish_leaf(&mut leaves, entries, ordinal, limits.validate()?)?;
    let leaf = leaves.pop().expect("finish_leaf emits one leaf");
    let descriptor = DocumentLeafDescriptor {
        length: checked_u32(leaf.bytes.len(), "leaf length")?,
        crc: checksum::hash(&leaf.bytes),
        first_key: leaf.first_key,
        last_key: leaf.last_key,
        entry_count: leaf.entry_count,
        sparse_entry_count: leaf.sparse_entry_count,
    };
    Ok((leaf.bytes, descriptor))
}

pub(crate) fn encode_document_directory_prefix(
    leaves: &[DocumentLeafDescriptor],
    entry_count: u64,
    total_sparse_entries: u64,
    limits: DocumentDirectoryLimits,
) -> Result<(Vec<u8>, u64)> {
    let limits = limits.validate()?;
    if leaves.len() > limits.maximum_leaves as usize
        || (entry_count == 0) != leaves.is_empty()
        || leaves
            .iter()
            .map(|leaf| u64::from(leaf.entry_count))
            .sum::<u64>()
            != entry_count
        || leaves
            .iter()
            .map(|leaf| leaf.sparse_entry_count)
            .sum::<u64>()
            != total_sparse_entries
    {
        return Err(limit("streamed document directory leaf shape is invalid"));
    }
    let root_bytes = leaves.iter().try_fold(0_usize, |total, leaf| {
        total
            .checked_add(encoded_root_bytes(&leaf.first_key, &leaf.last_key)?)
            .ok_or_else(|| limit("document directory root length overflows"))
    })?;
    if root_bytes > limits.maximum_root_bytes as usize {
        return Err(limit("document directory root exceeds its byte limit"));
    }
    let leaves_offset = (FILE_HEADER_BYTES as u64)
        .checked_add(root_bytes as u64)
        .ok_or_else(|| limit("document directory leaf offset overflows"))?;
    let file_bytes = leaves.iter().try_fold(leaves_offset, |total, leaf| {
        total
            .checked_add(u64::from(leaf.length))
            .ok_or_else(|| limit("document directory file length overflows"))
    })?;
    if file_bytes > limits.maximum_directory_bytes {
        return Err(limit("document directory file exceeds its byte limit"));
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
        put_u64(&mut root, leaf.sparse_entry_count);
        offset = offset
            .checked_add(u64::from(leaf.length))
            .ok_or_else(|| limit("document directory leaf offset overflows"))?;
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
    put_u64(&mut output, total_sparse_entries);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    output.extend_from_slice(&root);
    let crc = calculate_crc_with_zero(&output[..FILE_HEADER_BYTES], FILE_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut output, FILE_HEADER_CRC_OFFSET, crc)?;
    Ok((output, file_bytes))
}

#[derive(Debug)]
pub struct DocumentDirectory {
    source: Arc<dyn ArtifactByteSource>,
    roots: Vec<RootEntry>,
    limits: DocumentDirectoryLimits,
    entry_count: u64,
    total_sparse_entries: u64,
}

impl DocumentDirectory {
    /// Opens the header and small root only. Leaf pages remain demand-paged.
    pub fn open(
        source: Arc<dyn ArtifactByteSource>,
        limits: DocumentDirectoryLimits,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<Self> {
        let limits = limits.validate()?;
        if source.len() < FILE_HEADER_BYTES as u64 || source.len() > limits.maximum_directory_bytes
        {
            return Err(corrupt("document directory file length is invalid"));
        }
        let header = read_source(&*source, 0, FILE_HEADER_BYTES, budget)?;
        if header.get(..8) != Some(FILE_MAGIC) {
            return Err(corrupt("document directory magic is invalid"));
        }
        if read_u16(&header, 8)? != FORMAT_MAJOR || read_u16(&header, 10)? != FORMAT_MINOR {
            return Err(incompatible("document directory version is unsupported"));
        }
        let entry_count = read_u64(&header, 16)?;
        let leaf_count = read_usize_u32(&header, 24)?;
        let leaf_page_bytes = read_u32(&header, 28)?;
        let root_bytes = read_usize_u32(&header, 32)?;
        let root_crc = read_u32(&header, 36)?;
        let leaves_offset = read_u64(&header, 40)?;
        let file_bytes = read_u64(&header, 48)?;
        let total_sparse_entries = read_u64(&header, 56)?;
        let header_crc = read_u32(&header, FILE_HEADER_CRC_OFFSET)?;
        if read_u32(&header, 64)? != 0
            || read_u32(&header, 68)? != 0
            || read_u32(&header, 76)? != 0
            || calculate_crc_with_zero(&header, FILE_HEADER_CRC_OFFSET)? != header_crc
            || leaf_page_bytes != limits.leaf_page_bytes
            || entry_count > limits.maximum_entries
            || total_sparse_entries > limits.maximum_total_sparse_entries
            || leaf_count > limits.maximum_leaves as usize
            || root_bytes > limits.maximum_root_bytes as usize
            || leaves_offset != FILE_HEADER_BYTES as u64 + root_bytes as u64
            || file_bytes != source.len()
            || (entry_count == 0) != (leaf_count == 0)
            || (leaf_count == 0) != (root_bytes == 0)
        {
            return Err(corrupt("document directory header contract is invalid"));
        }
        let root = read_source(&*source, FILE_HEADER_BYTES as u64, root_bytes, budget)?;
        if checksum::hash(&root) != root_crc {
            return Err(corrupt("document directory root CRC mismatch"));
        }
        let roots = decode_roots(&root, leaf_count, limits)?;
        validate_roots(
            &roots,
            entry_count,
            total_sparse_entries,
            leaves_offset,
            file_bytes,
            limits,
        )?;
        Ok(Self {
            source,
            roots,
            limits,
            entry_count,
            total_sparse_entries,
        })
    }

    pub const fn entry_count(&self) -> u64 {
        self.entry_count
    }

    pub const fn total_sparse_entries(&self) -> u64 {
        self.total_sparse_entries
    }

    pub fn resident_memory_bytes(&self) -> Result<u64> {
        let mut bytes = (self.roots.capacity() as u64)
            .checked_mul(std::mem::size_of::<RootEntry>() as u64)
            .ok_or_else(|| limit("document directory resident memory overflows"))?;
        for root in &self.roots {
            for key in [&root.first_key, &root.last_key] {
                bytes = bytes
                    .checked_add(key.tenant.allocation_bytes() as u64)
                    .and_then(|value| value.checked_add(key.resource_id.allocation_bytes() as u64))
                    .ok_or_else(|| limit("document directory resident memory overflows"))?;
            }
        }
        Ok(bytes.saturating_add(256))
    }

    /// Reads at most one leaf page for a canonical document key.
    pub fn lookup(
        &self,
        key: &SparseDocumentKey,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<Option<DocumentDirectoryEntry>> {
        validate_key(key, self.limits)?;
        let index = self.roots.partition_point(|root| root.last_key < *key);
        let Some(root) = self.roots.get(index) else {
            return Ok(None);
        };
        if key < &root.first_key {
            return Ok(None);
        }
        let leaf = read_source(&*self.source, root.offset, root.length as usize, budget)?;
        if checksum::hash(&leaf) != root.leaf_crc {
            return Err(corrupt("document directory leaf root CRC mismatch"));
        }
        let entries = decode_leaf(&leaf, root, self.limits)?;
        match entries.binary_search_by(|entry| entry.key.cmp(key)) {
            Ok(index) => Ok(Some(entries[index].clone())),
            Err(_) => Ok(None),
        }
    }

    /// Visits every canonical document while retaining at most one decoded
    /// leaf. The pass repeats leaf CRC, root-fence and cross-leaf order checks.
    pub fn visit_entries(
        &self,
        budget: &mut PagedSparseReadBudget<'_>,
        mut visitor: impl FnMut(&DocumentDirectoryEntry, &mut PagedSparseReadBudget<'_>) -> Result<()>,
    ) -> Result<u64> {
        let mut previous_key: Option<SparseDocumentKey> = None;
        let mut visited = 0_u64;
        for root in &self.roots {
            budget.check_deadline()?;
            let leaf = read_source(&*self.source, root.offset, root.length as usize, budget)?;
            if checksum::hash(&leaf) != root.leaf_crc {
                return Err(corrupt("document directory leaf root CRC mismatch"));
            }
            for entry in decode_leaf(&leaf, root, self.limits)? {
                if previous_key.as_ref().is_some_and(|key| key >= &entry.key) {
                    return Err(corrupt(
                        "document directory entries are not increasing across leaves",
                    ));
                }
                visitor(&entry, budget)?;
                previous_key = Some(entry.key);
                visited = visited
                    .checked_add(1)
                    .ok_or_else(|| corrupt("document directory visited count overflows"))?;
            }
        }
        if visited != self.entry_count {
            return Err(corrupt("document directory visited count is inconsistent"));
        }
        Ok(self.roots.len() as u64)
    }
}

pub fn build_document_directory(
    entries: &[DocumentDirectoryEntry],
    limits: DocumentDirectoryLimits,
) -> Result<Vec<u8>> {
    let limits = limits.validate()?;
    let total_sparse_entries = validate_entries(entries, limits)?;
    let mut leaves = Vec::new();
    let mut page_entries = Vec::new();
    let mut payload_bytes = 0_usize;
    for entry in entries {
        let encoded_bytes = encoded_entry_bytes(entry)?;
        if LEAF_HEADER_BYTES
            .checked_add(encoded_bytes)
            .is_none_or(|bytes| bytes > limits.leaf_page_bytes as usize)
        {
            return Err(limit("one document directory entry cannot fit a leaf page"));
        }
        if !page_entries.is_empty()
            && LEAF_HEADER_BYTES
                .checked_add(payload_bytes)
                .and_then(|bytes| bytes.checked_add(encoded_bytes))
                .is_none_or(|bytes| bytes > limits.leaf_page_bytes as usize)
        {
            let ordinal = leaves.len() as u64;
            finish_leaf(&mut leaves, &page_entries, ordinal, limits)?;
            page_entries.clear();
            payload_bytes = 0;
        }
        page_entries.push(entry.clone());
        payload_bytes = payload_bytes
            .checked_add(encoded_bytes)
            .ok_or_else(|| limit("document directory leaf payload overflows"))?;
    }
    if !page_entries.is_empty() {
        let ordinal = leaves.len() as u64;
        finish_leaf(&mut leaves, &page_entries, ordinal, limits)?;
    }
    if leaves.len() > limits.maximum_leaves as usize {
        return Err(limit("document directory leaf count exceeds its limit"));
    }
    let root_bytes = leaves.iter().try_fold(0_usize, |total, leaf| {
        total
            .checked_add(encoded_root_bytes(&leaf.first_key, &leaf.last_key)?)
            .ok_or_else(|| limit("document directory root length overflows"))
    })?;
    if root_bytes > limits.maximum_root_bytes as usize {
        return Err(limit("document directory root exceeds its byte limit"));
    }
    let leaves_offset = (FILE_HEADER_BYTES as u64)
        .checked_add(root_bytes as u64)
        .ok_or_else(|| limit("document directory leaf offset overflows"))?;
    let file_bytes = leaves.iter().try_fold(leaves_offset, |total, leaf| {
        total
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("document directory file length overflows"))
    })?;
    if file_bytes > limits.maximum_directory_bytes {
        return Err(limit("document directory file exceeds its byte limit"));
    }
    let mut root = Vec::new();
    root.try_reserve_exact(root_bytes)
        .map_err(|_| limit("document directory root allocation failed"))?;
    let mut offset = leaves_offset;
    for (ordinal, leaf) in leaves.iter().enumerate() {
        put_u64(&mut root, ordinal as u64);
        put_u64(&mut root, offset);
        put_u32(&mut root, checked_u32(leaf.bytes.len(), "leaf length")?);
        put_u32(&mut root, leaf.entry_count);
        put_u32(&mut root, checksum::hash(&leaf.bytes));
        encode_key(&mut root, &leaf.first_key)?;
        encode_key(&mut root, &leaf.last_key)?;
        put_u64(&mut root, leaf.sparse_entry_count);
        offset = offset
            .checked_add(leaf.bytes.len() as u64)
            .ok_or_else(|| limit("document directory leaf offset overflows"))?;
    }
    let mut output = Vec::new();
    output
        .try_reserve_exact(file_bytes as usize)
        .map_err(|_| limit("document directory allocation failed"))?;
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
    put_u64(&mut output, total_sparse_entries);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    put_u32(&mut output, 0);
    output.extend_from_slice(&root);
    for leaf in leaves {
        output.extend_from_slice(&leaf.bytes);
    }
    let crc = calculate_crc_with_zero(&output[..FILE_HEADER_BYTES], FILE_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut output, FILE_HEADER_CRC_OFFSET, crc)?;
    Ok(output)
}

fn finish_leaf(
    leaves: &mut Vec<BuiltLeaf>,
    entries: &[DocumentDirectoryEntry],
    ordinal: u64,
    limits: DocumentDirectoryLimits,
) -> Result<()> {
    let first = entries
        .first()
        .ok_or_else(|| limit("document leaf is empty"))?;
    let last = entries.last().expect("non-empty checked");
    let payload_bytes = entries.iter().try_fold(0_usize, |total, entry| {
        total
            .checked_add(encoded_entry_bytes(entry)?)
            .ok_or_else(|| limit("document leaf payload overflows"))
    })?;
    let total_bytes = LEAF_HEADER_BYTES
        .checked_add(payload_bytes)
        .ok_or_else(|| limit("document leaf length overflows"))?;
    if total_bytes > limits.leaf_page_bytes as usize {
        return Err(limit("document leaf exceeds its byte limit"));
    }
    let sparse_entry_count = entries.iter().try_fold(0_u64, |total, entry| {
        total
            .checked_add(u64::from(entry.sparse_entry_count))
            .ok_or_else(|| limit("document sparse entry total overflows"))
    })?;
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(total_bytes)
        .map_err(|_| limit("document leaf allocation failed"))?;
    bytes.extend_from_slice(LEAF_MAGIC);
    put_u16(&mut bytes, FORMAT_MAJOR);
    put_u16(&mut bytes, FORMAT_MINOR);
    put_u32(&mut bytes, LEAF_HEADER_BYTES as u32);
    put_u64(&mut bytes, ordinal);
    put_u32(&mut bytes, checked_u32(entries.len(), "leaf entry count")?);
    put_u32(&mut bytes, checked_u32(payload_bytes, "leaf payload")?);
    put_u32(&mut bytes, 0);
    put_u32(&mut bytes, 0);
    put_u32(&mut bytes, 0);
    put_u32(&mut bytes, 0);
    for entry in entries {
        encode_entry(&mut bytes, entry)?;
    }
    let payload_crc = checksum::hash(&bytes[LEAF_HEADER_BYTES..]);
    overwrite_u32(&mut bytes, 32, payload_crc)?;
    overwrite_u32(&mut bytes, 36, payload_crc)?;
    let header_crc = calculate_crc_with_zero(&bytes[..LEAF_HEADER_BYTES], LEAF_HEADER_CRC_OFFSET)?;
    overwrite_u32(&mut bytes, LEAF_HEADER_CRC_OFFSET, header_crc)?;
    leaves.push(BuiltLeaf {
        bytes,
        first_key: first.key.clone(),
        last_key: last.key.clone(),
        entry_count: entries.len() as u32,
        sparse_entry_count,
    });
    Ok(())
}

fn decode_roots(
    bytes: &[u8],
    count: usize,
    limits: DocumentDirectoryLimits,
) -> Result<Vec<RootEntry>> {
    let mut cursor = Cursor::new(bytes);
    let mut roots = Vec::new();
    roots
        .try_reserve_exact(count)
        .map_err(|_| limit("document root allocation failed"))?;
    for _ in 0..count {
        roots.push(RootEntry {
            page_ordinal: cursor.u64()?,
            offset: cursor.u64()?,
            length: cursor.u32()?,
            entry_count: cursor.u32()?,
            leaf_crc: cursor.u32()?,
            first_key: cursor.key(limits)?,
            last_key: cursor.key(limits)?,
            sparse_entry_count: cursor.u64()?,
        });
    }
    if !cursor.finished() {
        return Err(corrupt("document root has trailing bytes"));
    }
    Ok(roots)
}

fn validate_roots(
    roots: &[RootEntry],
    entry_count: u64,
    total_sparse_entries: u64,
    leaves_offset: u64,
    file_bytes: u64,
    limits: DocumentDirectoryLimits,
) -> Result<()> {
    let mut expected_offset = leaves_offset;
    let mut counted_entries = 0_u64;
    let mut counted_sparse = 0_u64;
    let mut previous_last: Option<&SparseDocumentKey> = None;
    for (ordinal, root) in roots.iter().enumerate() {
        validate_key(&root.first_key, limits)?;
        validate_key(&root.last_key, limits)?;
        let end = root
            .offset
            .checked_add(u64::from(root.length))
            .ok_or_else(|| corrupt("document leaf extent overflows"))?;
        if root.page_ordinal != ordinal as u64
            || root.offset != expected_offset
            || root.length as usize <= LEAF_HEADER_BYTES
            || root.length > limits.leaf_page_bytes
            || root.entry_count == 0
            || root.first_key > root.last_key
            || previous_last.is_some_and(|key| key >= &root.first_key)
            || end > file_bytes
        {
            return Err(corrupt("document root entry is invalid"));
        }
        counted_entries = counted_entries
            .checked_add(u64::from(root.entry_count))
            .ok_or_else(|| corrupt("document entry count overflows"))?;
        counted_sparse = counted_sparse
            .checked_add(root.sparse_entry_count)
            .ok_or_else(|| corrupt("document sparse entry count overflows"))?;
        expected_offset = end;
        previous_last = Some(&root.last_key);
    }
    if counted_entries != entry_count
        || counted_sparse != total_sparse_entries
        || expected_offset != file_bytes
    {
        return Err(corrupt("document root totals are inconsistent"));
    }
    Ok(())
}

fn decode_leaf(
    bytes: &[u8],
    root: &RootEntry,
    limits: DocumentDirectoryLimits,
) -> Result<Vec<DocumentDirectoryEntry>> {
    if bytes.len() < LEAF_HEADER_BYTES || bytes.get(..8) != Some(LEAF_MAGIC) {
        return Err(corrupt("document leaf magic or length is invalid"));
    }
    if read_u16(bytes, 8)? != FORMAT_MAJOR || read_u16(bytes, 10)? != FORMAT_MINOR {
        return Err(incompatible("document leaf version is unsupported"));
    }
    let header_bytes = read_usize_u32(bytes, 12)?;
    let ordinal = read_u64(bytes, 16)?;
    let entry_count = read_usize_u32(bytes, 24)?;
    let payload_bytes = read_usize_u32(bytes, 28)?;
    let encoded_crc = read_u32(bytes, 32)?;
    let decoded_crc = read_u32(bytes, 36)?;
    let header_crc = read_u32(bytes, LEAF_HEADER_CRC_OFFSET)?;
    if read_u32(bytes, 44)? != 0
        || header_bytes != LEAF_HEADER_BYTES
        || ordinal != root.page_ordinal
        || entry_count != root.entry_count as usize
        || header_bytes.checked_add(payload_bytes) != Some(bytes.len())
        || calculate_crc_with_zero(&bytes[..LEAF_HEADER_BYTES], LEAF_HEADER_CRC_OFFSET)?
            != header_crc
    {
        return Err(corrupt("document leaf header is invalid"));
    }
    let payload = &bytes[LEAF_HEADER_BYTES..];
    if !crate::raw_crc::matches(payload, encoded_crc, decoded_crc) {
        return Err(corrupt("document leaf payload CRC mismatch"));
    }
    let mut cursor = Cursor::new(payload);
    let mut entries = Vec::new();
    entries
        .try_reserve_exact(entry_count)
        .map_err(|_| limit("document leaf decode allocation failed"))?;
    for _ in 0..entry_count {
        entries.push(cursor.entry(limits)?);
    }
    if !cursor.finished() {
        return Err(corrupt("document leaf has trailing bytes"));
    }
    let sparse = validate_entries(&entries, limits).map_err(|error| corrupt(error.message))?;
    let first = entries
        .first()
        .ok_or_else(|| corrupt("document leaf is empty"))?;
    let last = entries.last().expect("non-empty checked");
    if first.key != root.first_key || last.key != root.last_key || sparse != root.sparse_entry_count
    {
        return Err(corrupt("document leaf does not match its root fence"));
    }
    Ok(entries)
}

fn validate_entries(
    entries: &[DocumentDirectoryEntry],
    limits: DocumentDirectoryLimits,
) -> Result<u64> {
    if entries.len() as u64 > limits.maximum_entries {
        return Err(limit("document entry count exceeds its limit"));
    }
    let mut previous: Option<&SparseDocumentKey> = None;
    let mut total = 0_u64;
    for entry in entries {
        validate_key(&entry.key, limits)?;
        validate_digest(&entry.sparse_digest)?;
        if previous.is_some_and(|key| key >= &entry.key) {
            return Err(limit("document directory entries are not canonical"));
        }
        total = total
            .checked_add(u64::from(entry.sparse_entry_count))
            .ok_or_else(|| limit("document sparse entry count overflows"))?;
        previous = Some(&entry.key);
    }
    if total > limits.maximum_total_sparse_entries {
        return Err(limit("document sparse entry total exceeds its limit"));
    }
    Ok(total)
}

fn validate_key(key: &SparseDocumentKey, limits: DocumentDirectoryLimits) -> Result<()> {
    validate_string(key.tenant.as_str(), limits.maximum_tenant_bytes, "tenant")?;
    validate_string(
        key.resource_id.as_str(),
        limits.maximum_resource_id_bytes,
        "resource ID",
    )
}

fn validate_digest(digest: &Digest) -> Result<[u8; DIGEST_BYTES]> {
    if digest.algorithm != "blake3" || digest.value.len() != DIGEST_BYTES * 2 {
        return Err(limit("document sparse digest is not canonical BLAKE3"));
    }
    let mut output = [0_u8; DIGEST_BYTES];
    for (index, byte) in output.iter_mut().enumerate() {
        let offset = index * 2;
        *byte = (hex(digest.value.as_bytes()[offset])? << 4)
            | hex(digest.value.as_bytes()[offset + 1])?;
    }
    Ok(output)
}

fn hex(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        _ => Err(limit(
            "document sparse digest must use lowercase hexadecimal",
        )),
    }
}

fn encoded_entry_bytes(entry: &DocumentDirectoryEntry) -> Result<usize> {
    encoded_key_bytes(&entry.key)
        .checked_add(8 + 4 + DIGEST_BYTES)
        .ok_or_else(|| limit("document entry length overflows"))
}

fn encoded_root_bytes(first: &SparseDocumentKey, last: &SparseDocumentKey) -> Result<usize> {
    28_usize
        .checked_add(encoded_key_bytes(first))
        .and_then(|value| value.checked_add(encoded_key_bytes(last)))
        .and_then(|value| value.checked_add(8))
        .ok_or_else(|| limit("document root entry length overflows"))
}

fn encoded_key_bytes(key: &SparseDocumentKey) -> usize {
    8_usize
        .saturating_add(key.tenant.as_str().len())
        .saturating_add(key.resource_id.as_str().len())
}

fn encode_entry(output: &mut Vec<u8>, entry: &DocumentDirectoryEntry) -> Result<()> {
    encode_key(output, &entry.key)?;
    put_u64(output, entry.source_commit.0);
    put_u32(output, entry.sparse_entry_count);
    output.extend_from_slice(&validate_digest(&entry.sparse_digest)?);
    Ok(())
}

fn encode_key(output: &mut Vec<u8>, key: &SparseDocumentKey) -> Result<()> {
    encode_string(output, key.tenant.as_str())?;
    encode_string(output, key.resource_id.as_str())
}

fn encode_string(output: &mut Vec<u8>, value: &str) -> Result<()> {
    put_u32(output, checked_u32(value.len(), "string length")?);
    output.extend_from_slice(value.as_bytes());
    Ok(())
}

fn validate_string(value: &str, maximum: u32, name: &str) -> Result<()> {
    if value.is_empty() || value.len() > maximum as usize {
        return Err(limit(format!(
            "document directory {name} length is invalid"
        )));
    }
    Ok(())
}

fn checked_u32(value: usize, name: &str) -> Result<u32> {
    u32::try_from(value).map_err(|_| limit(format!("document directory {name} exceeds u32")))
}

fn calculate_crc_with_zero(bytes: &[u8], offset: usize) -> Result<u32> {
    if offset.checked_add(4).is_none_or(|end| end > bytes.len()) {
        return Err(corrupt("document CRC field is outside its header"));
    }
    let mut hasher = checksum::Hasher::new();
    hasher.update(&bytes[..offset]);
    hasher.update(&[0; 4]);
    hasher.update(&bytes[offset + 4..]);
    Ok(hasher.finalize())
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
        .ok_or_else(|| corrupt("document patch is outside its buffer"))?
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
        .map_err(|_| corrupt("document value does not fit this architecture"))
}
fn read_array<const N: usize>(bytes: &[u8], offset: usize) -> Result<[u8; N]> {
    bytes
        .get(offset..offset.saturating_add(N))
        .ok_or_else(|| corrupt("document directory is truncated"))?
        .try_into()
        .map_err(|_| corrupt("document field width is invalid"))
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
            .ok_or_else(|| corrupt("document cursor overflows"))?;
        let value = self
            .bytes
            .get(self.position..end)
            .ok_or_else(|| corrupt("document payload is truncated"))?;
        self.position = end;
        Ok(value)
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .map_err(|_| corrupt("document u32 is truncated"))?,
        ))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?
                .try_into()
                .map_err(|_| corrupt("document u64 is truncated"))?,
        ))
    }
    fn string(&mut self, maximum: u32, name: &str) -> Result<&'a str> {
        let length = usize::try_from(self.u32()?)
            .map_err(|_| corrupt("document string length is invalid"))?;
        if length == 0 || length > maximum as usize {
            return Err(corrupt(format!("document {name} length is invalid")));
        }
        std::str::from_utf8(self.take(length)?)
            .map_err(|_| corrupt(format!("document {name} is not UTF-8")))
    }
    fn key(&mut self, limits: DocumentDirectoryLimits) -> Result<SparseDocumentKey> {
        let tenant = TenantId::parse(self.string(limits.maximum_tenant_bytes, "tenant")?)
            .map_err(|_| corrupt("document tenant is invalid"))?;
        let resource_id =
            ResourceId::parse(self.string(limits.maximum_resource_id_bytes, "resource ID")?)
                .map_err(|_| corrupt("document resource ID is invalid"))?;
        Ok(SparseDocumentKey {
            tenant,
            resource_id,
        })
    }
    fn entry(&mut self, limits: DocumentDirectoryLimits) -> Result<DocumentDirectoryEntry> {
        let key = self.key(limits)?;
        let source_commit = CommitSeq(self.u64()?);
        let sparse_entry_count = self.u32()?;
        let digest: [u8; DIGEST_BYTES] = self
            .take(DIGEST_BYTES)?
            .try_into()
            .map_err(|_| corrupt("document digest is truncated"))?;
        Ok(DocumentDirectoryEntry {
            key,
            source_commit,
            sparse_entry_count,
            sparse_digest: Digest::from_blake3_bytes(digest),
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

    use cognivium_common::{Deadline, ResourceBudget};

    use super::*;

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
            let end = start
                .checked_add(output.len())
                .ok_or_else(|| io::Error::other("range overflow"))?;
            output.copy_from_slice(
                self.bytes
                    .get(start..end)
                    .ok_or(io::ErrorKind::UnexpectedEof)?,
            );
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    fn limits() -> DocumentDirectoryLimits {
        DocumentDirectoryLimits {
            leaf_page_bytes: 256,
            maximum_root_bytes: 16 * 1024,
            maximum_entries: 1_000,
            maximum_leaves: 100,
            maximum_tenant_bytes: 32,
            maximum_resource_id_bytes: 64,
            maximum_directory_bytes: 1024 * 1024,
            maximum_total_sparse_entries: 100_000,
        }
    }

    fn entry(tenant: &str, id: usize) -> DocumentDirectoryEntry {
        DocumentDirectoryEntry {
            key: SparseDocumentKey {
                tenant: TenantId::parse(tenant).unwrap(),
                resource_id: ResourceId::parse(format!("doc-{id:03}")).unwrap(),
            },
            source_commit: CommitSeq(id as u64 + 10),
            sparse_entry_count: id as u32 + 1,
            sparse_digest: Digest::blake3(format!("embedding-{id}").as_bytes()),
        }
    }

    fn fixture() -> Vec<DocumentDirectoryEntry> {
        (0..12).map(|id| entry("tenant-a", id)).collect()
    }

    fn budget(io: u64) -> ResourceBudget {
        ResourceBudget::new(10, io, Deadline::after(Duration::from_secs(2)))
    }

    #[test]
    fn single_pass_crc_preserves_both_document_leaf_fields() {
        let source = Arc::new(BytesSource {
            bytes: build_document_directory(&fixture(), limits()).unwrap(),
            calls: AtomicU64::new(0),
        });
        let mut caller = budget(1024 * 1024);
        let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let directory = DocumentDirectory::open(source.clone(), limits(), &mut request).unwrap();
        for root in &directory.roots {
            let start = root.offset as usize;
            let leaf = &source.bytes[start..start + root.length as usize];
            assert_eq!(checksum::hash(leaf), root.leaf_crc);
            crate::raw_crc::tests::check_fields(
                leaf,
                LEAF_HEADER_BYTES,
                LEAF_HEADER_CRC_OFFSET,
                "document leaf payload CRC mismatch",
                |bytes| decode_leaf(bytes, root, limits()).map(|_| ()),
            );
        }
        assert!(directory.roots.len() > 1);
    }

    #[test]
    fn small_root_routes_one_leaf_and_is_deterministic() {
        let bytes = build_document_directory(&fixture(), limits()).unwrap();
        assert_eq!(
            Digest::blake3(&bytes).value,
            "1c49198cadef353c096bed75abaa8cc78e87f6c9be2659ae1383efbe5d63851e"
        );
        assert_eq!(
            bytes,
            build_document_directory(&fixture(), limits()).unwrap()
        );
        let source = Arc::new(BytesSource {
            bytes,
            calls: AtomicU64::new(0),
        });
        let mut caller = budget(1024 * 1024);
        let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
        let directory = DocumentDirectory::open(source.clone(), limits(), &mut request).unwrap();
        assert_eq!(directory.entry_count(), 12);
        assert_eq!(directory.total_sparse_entries(), 78);
        let open_calls = source.calls.load(Ordering::Relaxed);
        assert_eq!(open_calls, 2);
        let found = directory
            .lookup(&entry("tenant-a", 7).key, &mut request)
            .unwrap()
            .unwrap();
        assert_eq!(found.source_commit, CommitSeq(17));
        assert_eq!(source.calls.load(Ordering::Relaxed), open_calls + 1);
        assert!(
            directory
                .lookup(&entry("tenant-b", 7).key, &mut request)
                .unwrap()
                .is_none()
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), open_calls + 1);
    }

    #[test]
    fn empty_directory_and_contract_rejections_fail_closed() {
        let bytes = build_document_directory(&[], limits()).unwrap();
        let source = Arc::new(BytesSource {
            bytes,
            calls: AtomicU64::new(0),
        });
        let mut caller = budget(FILE_HEADER_BYTES as u64);
        let mut request =
            PagedSparseReadBudget::new(&mut caller, FILE_HEADER_BYTES as u64).unwrap();
        let directory = DocumentDirectory::open(source.clone(), limits(), &mut request).unwrap();
        assert!(
            directory
                .lookup(&entry("tenant-a", 0).key, &mut request)
                .unwrap()
                .is_none()
        );
        assert_eq!(source.calls.load(Ordering::Relaxed), 1);

        let mut entries = fixture();
        entries.swap(0, 1);
        assert!(build_document_directory(&entries, limits()).is_err());
        let mut entries = fixture();
        entries[0].sparse_digest.value.make_ascii_uppercase();
        assert!(build_document_directory(&entries, limits()).is_err());
        let mut entries = fixture();
        entries[1].key = entries[0].key.clone();
        assert!(build_document_directory(&entries, limits()).is_err());
    }

    #[test]
    fn budgets_and_corruption_are_detected_at_the_touched_layer() {
        let bytes = build_document_directory(&fixture(), limits()).unwrap();
        let source = Arc::new(BytesSource {
            bytes: bytes.clone(),
            calls: AtomicU64::new(0),
        });
        let mut caller = budget(1024 * 1024);
        let mut request =
            PagedSparseReadBudget::new(&mut caller, (FILE_HEADER_BYTES - 1) as u64).unwrap();
        assert_eq!(
            DocumentDirectory::open(source, limits(), &mut request)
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
            });
            let mut caller = budget(1024 * 1024);
            let mut request = PagedSparseReadBudget::new(&mut caller, 1024 * 1024).unwrap();
            match DocumentDirectory::open(source, limits(), &mut request) {
                Err(_) => {}
                Ok(directory) => assert!(
                    directory
                        .lookup(&entry("tenant-a", 11).key, &mut request)
                        .is_err()
                ),
            }
        }
    }
}
