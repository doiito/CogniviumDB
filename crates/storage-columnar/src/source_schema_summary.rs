use std::mem::size_of;
use std::sync::Arc;

use crate::model::{PhysicalRow, RowHeader};

pub(crate) const MAX_SOURCE_SCHEMA_SUMMARY_TYPES: usize = 32;
pub(crate) const MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES: usize = 8 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SourceSchemaSummary {
    Ranges(Arc<[SourceSchemaRange]>),
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceSchemaRange {
    type_url: String,
    minimum: u32,
    maximum: u32,
}

impl SourceSchemaSummary {
    pub(crate) fn from_rows(rows: &[PhysicalRow]) -> Self {
        Self::build(
            rows.iter()
                .map(|row| (row.type_url.as_str(), row.schema_version)),
        )
    }

    pub(crate) fn from_headers(rows: &[RowHeader]) -> Self {
        Self::build(
            rows.iter()
                .map(|row| (row.type_url.as_str(), row.schema_version)),
        )
    }

    fn build<'a>(rows: impl Iterator<Item = (&'a str, u32)>) -> Self {
        let mut ranges = Vec::<SourceSchemaRange>::new();
        let mut url_bytes = 0usize;
        let mut any = false;
        for (type_url, schema_version) in rows {
            any = true;
            match ranges.binary_search_by(|range| range.type_url.as_str().cmp(type_url)) {
                Ok(index) => {
                    let range = &mut ranges[index];
                    range.minimum = range.minimum.min(schema_version);
                    range.maximum = range.maximum.max(schema_version);
                }
                Err(index) => {
                    let Some(next_url_bytes) = url_bytes.checked_add(type_url.len()) else {
                        return Self::Unavailable;
                    };
                    if ranges.len() == MAX_SOURCE_SCHEMA_SUMMARY_TYPES
                        || next_url_bytes > MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES
                    {
                        return Self::Unavailable;
                    }
                    ranges.insert(
                        index,
                        SourceSchemaRange {
                            type_url: type_url.to_owned(),
                            minimum: schema_version,
                            maximum: schema_version,
                        },
                    );
                    url_bytes = next_url_bytes;
                }
            }
        }
        if any {
            Self::Ranges(Arc::from(ranges))
        } else {
            Self::Unavailable
        }
    }

    pub(crate) fn definitely_excludes(
        &self,
        type_url: &str,
        schema_minimum: u32,
        schema_maximum: u32,
    ) -> bool {
        let Self::Ranges(ranges) = self else {
            return false;
        };
        let Ok(index) = ranges.binary_search_by(|range| range.type_url.as_str().cmp(type_url))
        else {
            return true;
        };
        let range = &ranges[index];
        range.maximum < schema_minimum || range.minimum > schema_maximum
    }

    pub(crate) fn is_available(&self) -> bool {
        matches!(self, Self::Ranges(_))
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        match self {
            Self::Ranges(ranges) => ranges.iter().fold(
                size_of::<Self>() + size_of_val(ranges.as_ref()),
                |bytes, range| bytes.saturating_add(range.type_url.len()),
            ),
            Self::Unavailable => size_of::<Self>(),
        }
    }
}

#[cfg(test)]
mod tests {
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;
    use crate::RowOperation;

    fn row(
        index: usize,
        type_url: String,
        schema_version: u32,
        operation: RowOperation,
    ) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(format!("resource-{index:04}")).unwrap(),
            commit_seq: CommitSeq(index as u64 + 1),
            type_url,
            schema_version,
            operation,
            payload: if operation == RowOperation::Put {
                vec![index as u8]
            } else {
                Vec::new()
            },
        }
    }

    #[test]
    fn ranges_include_put_delete_and_schema_boundaries() {
        let rows = vec![
            row(0, "z.type".into(), 7, RowOperation::Put),
            row(1, "a.type".into(), 2, RowOperation::Put),
            row(2, "a.type".into(), 9, RowOperation::Delete),
        ];
        let summary = SourceSchemaSummary::from_rows(&rows);
        assert!(!summary.definitely_excludes("a.type", 2, 2));
        assert!(!summary.definitely_excludes("a.type", 3, 8));
        assert!(!summary.definitely_excludes("a.type", 9, 9));
        assert!(summary.definitely_excludes("a.type", 10, 12));
        assert!(summary.definitely_excludes("missing.type", 1, u32::MAX));
        assert!(summary.is_available());
    }

    #[test]
    fn distinct_type_and_url_byte_limits_fail_open_to_authority() {
        let within: Vec<_> = (0..MAX_SOURCE_SCHEMA_SUMMARY_TYPES)
            .map(|index| row(index, format!("type-{index:02}"), 1, RowOperation::Put))
            .collect();
        assert!(SourceSchemaSummary::from_rows(&within).is_available());

        let overflow: Vec<_> = (0..=MAX_SOURCE_SCHEMA_SUMMARY_TYPES)
            .map(|index| row(index, format!("type-{index:02}"), 1, RowOperation::Put))
            .collect();
        let summary = SourceSchemaSummary::from_rows(&overflow);
        assert!(!summary.is_available());
        assert!(!summary.definitely_excludes("missing.type", 1, 1));

        let exact_bytes = vec![
            row(
                0,
                format!(
                    "a{}",
                    "x".repeat(MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES / 2 - 1)
                ),
                1,
                RowOperation::Put,
            ),
            row(
                1,
                format!(
                    "b{}",
                    "y".repeat(MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES / 2 - 1)
                ),
                1,
                RowOperation::Delete,
            ),
        ];
        assert!(SourceSchemaSummary::from_rows(&exact_bytes).is_available());

        let oversized = vec![row(
            0,
            "x".repeat(MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES + 1),
            1,
            RowOperation::Delete,
        )];
        assert!(!SourceSchemaSummary::from_rows(&oversized).is_available());
    }

    #[test]
    fn empty_input_is_unavailable_instead_of_negative_proof() {
        let summary = SourceSchemaSummary::from_rows(&[]);
        assert!(!summary.is_available());
        assert!(!summary.definitely_excludes("anything", 1, 1));
    }
}
