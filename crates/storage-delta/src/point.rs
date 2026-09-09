use std::collections::BTreeSet;

use cognivium_common::{Result, StableError};
use cognivium_storage_columnar::{LazyPhysicalRow, PhysicalRow, PointLookup, SegmentReader};
use cognivium_types::{CommitSeq, ResourceId};

use crate::DeltaSnapshot;

pub fn visible_row(
    base: Option<&SegmentReader>,
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    visible_row_sources(base, &[], delta, id, snapshot)
}

pub fn visible_row_sources(
    base: Option<&SegmentReader>,
    runs: &[&SegmentReader],
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    select_visible(
        base.into_iter().chain(runs.iter().copied()),
        delta,
        id,
        snapshot,
    )
}

pub fn visible_row_readers(
    readers: &[&SegmentReader],
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    select_visible(readers.iter().copied(), delta, id, snapshot)
}

fn select_visible<'a>(
    readers: impl Iterator<Item = &'a SegmentReader> + Clone,
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    let lookup = PointLookup::new(id);
    if readers
        .clone()
        .all(SegmentReader::point_working_set_fits_cache)
    {
        return select_cached(readers, delta, &lookup, snapshot);
    }
    if readers.size_hint().1 == Some(1)
        && delta.visible(id, snapshot).is_none()
        && let Some(reader) = readers.clone().next()
        && reader.point_candidate_group_count(id, snapshot) <= 1
    {
        return reader.visible_with_lookup(&lookup, snapshot);
    }
    let mut commits = BTreeSet::new();
    let mut visible: Option<LazyPhysicalRow> = None;
    for reader in readers {
        if let Some(candidate) = reader.visible_lazy_with_lookup(&lookup, snapshot)? {
            register_commit(&mut commits, candidate.header().commit_seq)?;
            if visible
                .as_ref()
                .is_none_or(|current| current.header().commit_seq < candidate.header().commit_seq)
            {
                visible = Some(candidate);
            }
        }
    }
    if let Some(candidate) = delta.visible(id, snapshot) {
        register_commit(&mut commits, candidate.commit_seq)?;
        if visible
            .as_ref()
            .is_none_or(|current| current.header().commit_seq < candidate.commit_seq)
        {
            return Ok(Some(candidate.clone()));
        }
    }
    visible.map(|row| row.materialize()).transpose()
}

fn select_cached<'a>(
    readers: impl Iterator<Item = &'a SegmentReader>,
    delta: &DeltaSnapshot,
    lookup: &PointLookup<'_>,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    let id = lookup.id();
    let mut readers = readers.peekable();
    let memory = delta.visible(id, snapshot);
    let Some(first) = readers.next() else {
        return Ok(memory.cloned());
    };
    // One source has no cross-source duplicate proof to allocate or maintain.
    if readers.peek().is_none() && memory.is_none() {
        return first.visible_with_lookup(lookup, snapshot);
    }
    let mut commits = BTreeSet::new();
    let mut visible: Option<PhysicalRow> = None;
    for reader in std::iter::once(first).chain(readers) {
        if let Some(candidate) = reader.visible_with_lookup(lookup, snapshot)? {
            register_commit(&mut commits, candidate.commit_seq)?;
            if visible
                .as_ref()
                .is_none_or(|current| current.commit_seq < candidate.commit_seq)
            {
                visible = Some(candidate);
            }
        }
    }
    if let Some(candidate) = memory {
        register_commit(&mut commits, candidate.commit_seq)?;
        if visible
            .as_ref()
            .is_none_or(|current| current.commit_seq < candidate.commit_seq)
        {
            visible = Some(candidate.clone());
        }
    }
    Ok(visible)
}

fn register_commit(commits: &mut BTreeSet<CommitSeq>, commit: CommitSeq) -> Result<()> {
    if !commits.insert(commit) {
        return Err(StableError::new(
            "DELTA_MERGE_CORRUPT",
            "MVCC key occurs in more than one point source",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
