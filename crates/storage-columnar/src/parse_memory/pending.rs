//! Prepaid source metadata held until the caller has validated temporary rows.
use super::consumed::PreparedMetadata;
use super::{MetadataPlan, ParseAdmission, ParsedBlock, ParsedGroupMetadata};
use crate::model::{GroupMetadataFields, PhysicalRow};
use cognivium_common::{Result, StableError};

pub(crate) struct PendingGroupMetadata {
    pub(super) fields: GroupMetadataFields,
    prepared: PreparedMetadata,
}

impl std::fmt::Debug for PendingGroupMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingGroupMetadata")
            .field("fields", &self.fields)
            .finish_non_exhaustive()
    }
}

impl ParseAdmission<'_, '_> {
    pub(crate) fn metadata_from_rows(
        &mut self,
        rows: &[PhysicalRow],
        columns: Option<usize>,
        fields: impl FnOnce() -> GroupMetadataFields,
    ) -> Result<ParsedGroupMetadata> {
        MetadataPlan::with_rows(rows, |plan| {
            if self.directory.is_some() {
                let prepared = self.prepare_owned_metadata(plan, columns)?;
                // Layout/column allocations in the closure still follow admission.
                Ok(ParsedGroupMetadata::Pending(PendingGroupMetadata {
                    fields: fields(),
                    prepared,
                }))
            } else {
                let parts = self.materialize_metadata(plan, columns)?;
                Ok(parts.into_metadata(|hint, schema| fields().into_metadata(hint, schema)))
            }
        })
    }
}

impl ParsedBlock {
    pub(crate) fn take_source_metadata(&mut self) -> Result<ParsedGroupMetadata> {
        match self.metadata.take().ok_or_else(pending_error)? {
            ParsedGroupMetadata::Pending(pending) => {
                if self.rows.len() != pending.fields.row_count {
                    return Err(pending_error());
                }
                pending.prepared.validate_source_lengths(&self.rows)?;
                let parts = pending
                    .prepared
                    .consume_validated_rows(std::mem::take(&mut self.rows))?;
                Ok(parts.into_metadata(|hint, schema| pending.fields.into_metadata(hint, schema)))
            }
            ready => Ok(ready),
        }
    }
}

pub(super) fn pending_error() -> StableError {
    StableError::new(
        "COLUMNAR_CORRUPT",
        "source metadata requires its original validated rows",
    )
}

#[cfg(test)]
mod tests;
