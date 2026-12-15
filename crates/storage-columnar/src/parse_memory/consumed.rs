//! Metadata from validated row headers that the source parser is discarding.
use super::{
    AdmittedMetadataParts, MetadataParts, MetadataPlan, OwnedMetadataRow, ParseAdmission,
    copy_text, overflow,
};
use crate::fence_directory::SingleFenceAdmission;
use crate::model::RowHeader;
use crate::source_schema_summary::SourceSchemaSummary;
use cognivium_common::Result;

enum PreparedFences {
    Raw { min: usize, max: usize },
    Owned { min: usize, max: usize },
    Single(SingleFenceAdmission),
}

pub(super) struct PreparedMetadata {
    fences: PreparedFences,
    hint: Option<usize>,
    schema: SourceSchemaSummary,
}

impl ParseAdmission<'_, '_> {
    pub(crate) fn consume_header_metadata(
        &mut self,
        headers: Vec<RowHeader>,
        columns: Option<usize>,
    ) -> Result<AdmittedMetadataParts> {
        let prepared =
            MetadataPlan::with_rows(&headers, |plan| self.prepare_owned_metadata(plan, columns))?;
        prepared.consume_validated_rows(headers)
    }

    #[inline(always)]
    pub(super) fn prepare_owned_metadata(
        &mut self,
        plan: &MetadataPlan<'_>,
        columns: Option<usize>,
    ) -> Result<PreparedMetadata> {
        // Acquire the complete plan quote before any field moves or schema allocation.
        let fences = if let Some(directory) = &mut self.directory
            && directory.is_single_group()
        {
            let bytes = plan
                .heap_bytes(columns)?
                .checked_sub(plan.raw_fence_bytes()?)
                .ok_or_else(overflow)?;
            PreparedFences::Single(directory.prepare_single_fences(plan.min, plan.max, bytes)?)
        } else {
            self.metadata(plan, columns)?;
            if self.directory.is_some() {
                PreparedFences::Owned {
                    min: plan.min.len(),
                    max: plan.max.len(),
                }
            } else {
                PreparedFences::Raw {
                    min: plan.min.len(),
                    max: plan.max.len(),
                }
            }
        };
        Ok(PreparedMetadata {
            fences,
            hint: plan.hint.map(str::len),
            schema: plan.schema.materialize()?,
        })
    }
}

impl PreparedMetadata {
    pub(super) fn validate_source_lengths<R: OwnedMetadataRow>(&self, values: &[R]) -> Result<()> {
        let first = values
            .first()
            .ok_or_else(super::pending::pending_error)?
            .parts();
        let last = values.last().expect("nonempty rows").parts();
        let lengths_match = match &self.fences {
            PreparedFences::Raw { min, max } | PreparedFences::Owned { min, max } => {
                *min == first.0.len() && *max == last.0.len()
            }
            PreparedFences::Single(admitted) => {
                admitted.matches_lengths(first.0.len(), last.0.len())
            }
        };
        if !lengths_match || self.hint.is_some_and(|length| length != first.1.len()) {
            return Err(super::pending::pending_error());
        }
        Ok(())
    }

    // Immediate header consumption owns the same Vec throughout preparation;
    // a source caller that retained rows must first validate_source_lengths.
    pub(super) fn consume_validated_rows<R: OwnedMetadataRow>(
        self,
        values: Vec<R>,
    ) -> Result<AdmittedMetadataParts> {
        let mut rows = values.into_iter();
        let first = rows.next().expect("nonempty validated row headers");
        let last = rows.next_back();
        drop(rows);
        let (id, type_url) = first.into_owned_parts();
        let min = id.into_string();
        let max = last.map(|row| row.into_owned_parts().0.into_string());
        let hint = if self.hint.is_some() {
            Some(exact(type_url)?.into_boxed_str())
        } else {
            None
        };
        Ok(match self.fences {
            PreparedFences::Owned { .. } => AdmittedMetadataParts::owned(
                exact(min)?,
                max.map(exact).transpose()?,
                hint,
                self.schema,
            ),
            PreparedFences::Raw { .. } => {
                let min = exact(min)?;
                let max = max.map(exact).unwrap_or_else(|| copy_text(&min))?;
                AdmittedMetadataParts::raw(MetadataParts {
                    min_id: min,
                    max_id: max,
                    homogeneous_put_type: hint,
                    source_schema_summary: self.schema,
                })
            }
            PreparedFences::Single(admitted) => {
                let fences = admitted.materialize_owned(min, max)?;
                AdmittedMetadataParts::single(fences, hint, self.schema)
            }
        })
    }
}

fn exact(value: String) -> Result<String> {
    if value.capacity() == value.len() {
        Ok(value)
    } else {
        copy_text(&value)
    }
}

#[cfg(test)]
mod tests;
