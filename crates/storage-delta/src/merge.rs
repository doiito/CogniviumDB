use std::collections::BTreeMap;

use cognivium_common::Result;
use cognivium_storage_columnar::{PhysicalRow, RowOperation, SegmentReader};
use cognivium_types::{CommitSeq, ResourceId};

use crate::DeltaSnapshot;

pub fn visible_row(
    base: Option<&SegmentReader>,
    delta: &DeltaSnapshot,
    id: &ResourceId,
    snapshot: CommitSeq,
) -> Result<Option<PhysicalRow>> {
    let base_row = match base {
        Some(base) => base.visible(id, snapshot)?,
        None => None,
    };
    Ok(match (base_row, delta.visible(id, snapshot)) {
        (Some(base), Some(delta)) if base.commit_seq < delta.commit_seq => Some(delta.clone()),
        (Some(base), _) => Some(base),
        (None, Some(delta)) => Some(delta.clone()),
        (None, None) => None,
    })
}

pub fn visible_rows(
    base: Option<&SegmentReader>,
    delta: &DeltaSnapshot,
    snapshot: CommitSeq,
) -> Result<Vec<PhysicalRow>> {
    let mut rows = match base {
        Some(base) => base
            .visible_rows(snapshot)?
            .into_iter()
            .map(|row| (row.resource_id.clone(), row))
            .collect::<BTreeMap<_, _>>(),
        None => BTreeMap::new(),
    };
    rows.extend(delta.visible_rows(snapshot));
    Ok(rows.into_values().collect())
}

pub fn visible_puts_of_type(
    base: Option<&SegmentReader>,
    delta: &DeltaSnapshot,
    type_url: &str,
    snapshot: CommitSeq,
) -> Result<Vec<PhysicalRow>> {
    Ok(visible_rows(base, delta, snapshot)?
        .into_iter()
        .filter(|row| row.operation == RowOperation::Put && row.type_url == type_url)
        .collect())
}
