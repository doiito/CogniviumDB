//! One ordered query, one tenant, one validated term leaf at a time.
use super::{
    Cursor, LEAF_HEADER_BYTES, PagedSparseReadBudget, PostingExtent, PostingSpan, Result,
    RootEntry, TenantId, TermDirectory, TermDirectoryLimits, TermKey, corrupt, leaf_payload, limit,
    validate_entry,
};
use crate::range_reuse::Cache;

pub(crate) struct QueryCursor<'a> {
    cache: Option<&'a Cache>,
    directory: &'a TermDirectory,
    key: TermKey,
    leaf: Option<QueryLeaf>,
}

struct QueryLeaf {
    ordinal: u64,
    bytes: Vec<u8>,
    // Term ID and offset into the payload, only for the query tenant.
    positions: Vec<(u32, u32)>,
}

impl TermDirectory {
    pub(crate) fn query_cursor(&self, tenant: &TenantId) -> QueryCursor<'_> {
        QueryCursor {
            cache: None,
            directory: self,
            key: TermKey {
                tenant: tenant.clone(),
                term_id: 0,
            },
            leaf: None,
        }
    }
}

impl<'source> QueryCursor<'source> {
    pub(crate) fn with_cache(mut self, cache: Option<&'source Cache>) -> Self {
        self.cache = cache;
        self
    }
    pub(crate) fn key(&self) -> &TermKey {
        &self.key
    }

    pub(crate) fn leaf_charge(&self) -> u64 {
        self.leaf.as_ref().map_or(0, |leaf| leaf.bytes.len() as u64)
    }

    /// Called only after a hit. Walk in lockstep: either an unrequested
    /// directory entry or a missing query term ends the run. This inspects
    /// already validated bytes without advancing the charged query cursor.
    pub(crate) fn following<'a>(
        &'a self,
        requested: impl Iterator<Item = u32> + 'a,
    ) -> impl Iterator<Item = (u32, PostingSpan)> + 'a {
        let leaf = self.leaf.as_ref();
        let positions = leaf.map_or(&[][..], |page| page.positions.as_slice());
        let start = positions.partition_point(|p| p.0 <= self.key.term_id);
        requested
            .zip(&positions[start..])
            .map_while(move |(id, &(stored, at))| {
                if id != stored {
                    return None;
                }
                let record = leaf?.record(at).ok()?;
                let mut cursor = Cursor::new(record);
                let tenant = cursor
                    .string(self.directory.limits.maximum_tenant_bytes, "tenant")
                    .ok()?;
                if tenant != self.key.tenant.as_str() || cursor.u32().ok()? != id {
                    return None;
                }
                Some((id, cursor.span().ok()?))
            })
    }

    pub(crate) fn lookup(
        &mut self,
        term_id: u32,
        budget: &mut PagedSparseReadBudget<'_>,
    ) -> Result<Option<PostingExtent>> {
        self.key.term_id = term_id;
        let Some(root) = self.directory.root_for(&self.key)? else {
            return Ok(None);
        };
        if let Some(leaf) = &self.leaf
            && leaf.ordinal == root.page_ordinal
        {
            // Preserve per-term provider and caller charges, including gaps.
            budget.consume_io(u64::from(root.length))?;
            return leaf.find(&self.key, self.directory.limits);
        }

        self.leaf = None;
        let (bytes, pending) = match self.cache.filter(|c| c.fits(root.length as usize)) {
            Some(cache) => {
                let read = cache.read(root.offset, root.length as usize, budget)?;
                super::verify_leaf_checksum(&read.0, root)?;
                read
            }
            None => (self.directory.read_leaf(root, budget)?, None),
        };
        let (leaf, first) = QueryLeaf::scan(bytes, root, self.directory.limits, &self.key)?;
        if let Some(pending) = pending {
            pending.publish();
        }
        self.leaf = Some(leaf);
        Ok(first)
    }
}

impl QueryLeaf {
    fn scan(
        bytes: Vec<u8>,
        root: &RootEntry,
        limits: TermDirectoryLimits,
        key: &TermKey,
    ) -> Result<(Self, Option<PostingExtent>)> {
        let payload = leaf_payload(&bytes, root)?;
        // 52 fixed bytes plus three nonempty strings. A forged entry count
        // must not determine allocation independently of the actual leaf.
        const MIN_ENTRY_BYTES: usize = 55;
        let mut positions = Vec::new();
        positions
            .try_reserve_exact((root.entry_count as usize).min(payload.len() / MIN_ENTRY_BYTES))
            .map_err(|_| limit("term directory leaf decode allocation failed"))?;
        let mut cursor = Cursor::new(payload);
        let mut previous = None;
        let mut end = root.first_posting_offset;
        let mut first_matches = false;
        let mut found = None;
        let mut semantic_error = None;
        for index in 0..root.entry_count {
            let offset = u32::try_from(cursor.position)
                .map_err(|_| corrupt("term directory leaf offset exceeds u32"))?;
            let entry = cursor.entry(limits)?;
            // As in decode_leaf, malformed fields and trailing bytes take
            // precedence over semantic errors anywhere in the same leaf.
            if semantic_error.is_some() {
                continue;
            }
            match validate_entry(&entry, previous.as_ref(), end, limits) {
                Ok(next) => end = next,
                Err(error) => {
                    semantic_error = Some(corrupt(error.message));
                    continue;
                }
            }
            if index == 0 {
                first_matches = entry.key == root.first_key;
            }
            if entry.key.tenant == key.tenant {
                positions.push((entry.key.term_id, offset));
                if &entry.key == key {
                    found = Some(entry.extent);
                }
            }
            previous = Some(entry.key);
        }
        if !cursor.finished() {
            return Err(corrupt("term directory leaf has trailing bytes"));
        }
        if let Some(error) = semantic_error {
            return Err(error);
        }
        if !first_matches
            || previous.as_ref() != Some(&root.last_key)
            || end != root.last_posting_end
        {
            return Err(corrupt("term directory leaf does not match its root fence"));
        }
        Ok((
            Self {
                ordinal: root.page_ordinal,
                bytes,
                positions,
            },
            found,
        ))
    }

    fn record(&self, offset: u32) -> Result<&[u8]> {
        self.bytes[LEAF_HEADER_BYTES..]
            .get(offset as usize..)
            .ok_or_else(|| corrupt("term directory position is invalid"))
    }

    fn find(&self, key: &TermKey, limits: TermDirectoryLimits) -> Result<Option<PostingExtent>> {
        let Ok(index) = self.positions.binary_search_by_key(&key.term_id, |p| p.0) else {
            return Ok(None);
        };
        let record = self.record(self.positions[index].1)?;
        let entry = Cursor::new(record).entry(limits)?;
        if &entry.key != key {
            return Err(corrupt("term directory position references another key"));
        }
        Ok(Some(entry.extent))
    }
}
