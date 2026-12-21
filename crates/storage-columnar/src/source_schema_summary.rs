use cognivium_common::{Result, StableError};
use std::mem::size_of;

pub(crate) const MAX_SOURCE_SCHEMA_SUMMARY_TYPES: usize = 32;
pub(crate) const MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES: usize = 8 * 1024;

/// In-process negative filter over physical types. A collision, tombstone,
/// or incomplete summary can only cause a redundant scan. Never persisted.
#[derive(Clone, Copy, Default, Debug)]
pub struct TypePresence([u64; 4]);

impl TypePresence {
    fn masks(url: &str) -> [u64; 4] {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let mut h = DefaultHasher::new();
        url.hash(&mut h);
        let hash = h.finish();
        std::array::from_fn(|i| 1u64 << ((hash >> (i * 16)) & 63))
    }

    pub fn include(&mut self, url: &str) {
        self.union(Self(Self::masks(url)));
    }

    pub fn union(&mut self, other: Self) {
        for (word, mask) in self.0.iter_mut().zip(other.0) {
            *word |= mask;
        }
    }

    pub fn excludes(self, url: &str) -> bool {
        self.0
            .into_iter()
            .zip(Self::masks(url))
            .any(|(word, mask)| word & mask == 0)
    }

    pub(crate) fn include_group<K>(&mut self, group: &crate::model::GroupMetadata<K>) {
        use SourceSchemaSummary::*;
        match &group.source_schema_summary {
            Ranges(ranges) => {
                for range in ranges {
                    self.include(&range.type_url);
                }
            }
            HintRange { .. } if group.homogeneous_put_type.is_some() => {
                self.include(group.homogeneous_put_type.as_deref().expect("checked hint"));
            }
            _ => self.0.fill(u64::MAX),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(Clone))]
pub(crate) enum SourceSchemaSummary {
    Ranges(Box<[SourceSchemaRange]>),
    // The text belongs to this same group's validated homogeneous_put_type.
    HintRange { minimum: u32, maximum: u32 },
    Unavailable,
}

#[derive(Debug, PartialEq, Eq)]
#[cfg_attr(test, derive(Clone))]
pub(crate) struct SourceSchemaRange {
    type_url: String,
    minimum: u32,
    maximum: u32,
}

#[derive(Clone, Copy, Default)]
struct BorrowedRange<'a> {
    type_url: &'a str,
    minimum: u32,
    maximum: u32,
}

// The bounded array stays on the stack and is initialized only for mixed types.
// Boxing this variant would allocate before metadata admission.
#[allow(clippy::large_enum_variant)]
enum PlannedRanges<'a> {
    Unavailable,
    Uniform(BorrowedRange<'a>),
    HintRange { minimum: u32, maximum: u32 },
    Mixed([BorrowedRange<'a>; MAX_SOURCE_SCHEMA_SUMMARY_TYPES]),
}

pub(crate) struct SchemaPlan<'a> {
    entries: PlannedRanges<'a>,
    len: usize,
    url_bytes: usize,
}

impl<'a> SchemaPlan<'a> {
    pub(crate) fn empty() -> Self {
        Self {
            entries: PlannedRanges::Unavailable,
            len: 0,
            url_bytes: 0,
        }
    }

    // Populate a fresh plan in its consumer's stack frame, avoiding a large
    // returned value before admission and materialization borrow the plan.
    pub(crate) fn populate(&mut self, rows: impl Iterator<Item = (&'a str, u32)>) {
        for (type_url, schema_version) in rows {
            if !self.include(type_url, schema_version) {
                self.entries = PlannedRanges::Unavailable;
                self.len = 0;
                self.url_bytes = 0;
                return;
            }
        }
    }

    pub(crate) fn populate_single(&mut self, type_url: &'a str, version: u32, reuse_hint: bool) {
        if type_url.len() > MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES {
            self.entries = PlannedRanges::Unavailable;
            self.len = 0;
            self.url_bytes = 0;
        } else if reuse_hint {
            self.entries = PlannedRanges::HintRange {
                minimum: version,
                maximum: version,
            };
            self.len = 0;
            self.url_bytes = 0;
        } else {
            self.entries = PlannedRanges::Uniform(BorrowedRange {
                type_url,
                minimum: version,
                maximum: version,
            });
            self.len = 1;
            self.url_bytes = type_url.len();
        }
    }

    fn include(&mut self, type_url: &'a str, schema_version: u32) -> bool {
        let next_url_bytes = || {
            self.url_bytes
                .checked_add(type_url.len())
                .filter(|n| *n <= MAX_SOURCE_SCHEMA_SUMMARY_URL_BYTES)
        };
        let next_range = BorrowedRange {
            type_url,
            minimum: schema_version,
            maximum: schema_version,
        };
        match &mut self.entries {
            // Binding finalizes the plan. A later population cannot retain a
            // negative proof about rows absent from that original plan.
            PlannedRanges::HintRange { .. } => return false,
            PlannedRanges::Unavailable => {
                let Some(next) = next_url_bytes() else {
                    return false;
                };
                self.entries = PlannedRanges::Uniform(next_range);
                self.len = 1;
                self.url_bytes = next;
            }
            PlannedRanges::Uniform(range) => {
                if range.type_url == type_url {
                    range.minimum = range.minimum.min(schema_version);
                    range.maximum = range.maximum.max(schema_version);
                } else {
                    let Some(next) = next_url_bytes() else {
                        return false;
                    };
                    let mut entries = [BorrowedRange::default(); MAX_SOURCE_SCHEMA_SUMMARY_TYPES];
                    if type_url < range.type_url {
                        entries[0] = next_range;
                        entries[1] = *range;
                    } else {
                        entries[0] = *range;
                        entries[1] = next_range;
                    }
                    self.entries = PlannedRanges::Mixed(entries);
                    self.len = 2;
                    self.url_bytes = next;
                }
            }
            PlannedRanges::Mixed(entries) => {
                match entries[..self.len].binary_search_by(|r| r.type_url.cmp(type_url)) {
                    Ok(index) => {
                        let r = &mut entries[index];
                        r.minimum = r.minimum.min(schema_version);
                        r.maximum = r.maximum.max(schema_version);
                    }
                    Err(index) => {
                        let Some(next) = next_url_bytes() else {
                            return false;
                        };
                        if self.len == MAX_SOURCE_SCHEMA_SUMMARY_TYPES {
                            return false;
                        }
                        entries.copy_within(index..self.len, index + 1);
                        entries[index] = next_range;
                        self.len += 1;
                        self.url_bytes = next;
                    }
                }
            }
        }
        true
    }

    fn entries(&self) -> &[BorrowedRange<'a>] {
        match &self.entries {
            PlannedRanges::Unavailable | PlannedRanges::HintRange { .. } => &[],
            PlannedRanges::Uniform(range) => std::slice::from_ref(range),
            PlannedRanges::Mixed(entries) => &entries[..self.len],
        }
    }

    pub(crate) fn reuse_uniform_hint(&mut self, hint: Option<&str>) {
        if let PlannedRanges::Uniform(range) = self.entries
            && hint == Some(range.type_url)
        {
            self.entries = PlannedRanges::HintRange {
                minimum: range.minimum,
                maximum: range.maximum,
            };
            self.len = 0;
            self.url_bytes = 0;
        }
    }

    pub(crate) fn heap_bytes(&self) -> usize {
        self.len * size_of::<SourceSchemaRange>() + self.url_bytes
    }
    pub(crate) fn allocations(&self) -> usize {
        if self.len == 0 { 0 } else { self.len + 1 }
    }

    pub(crate) fn materialize(&self) -> Result<SourceSchemaSummary> {
        if let PlannedRanges::HintRange { minimum, maximum } = self.entries {
            return Ok(SourceSchemaSummary::HintRange { minimum, maximum });
        }
        if self.len == 0 {
            return Ok(SourceSchemaSummary::Unavailable);
        }
        let mut ranges = Vec::new();
        ranges.try_reserve_exact(self.len).map_err(|_| {
            StableError::new(
                "COLUMNAR_LIMIT",
                "schema summary allocation exceeds address space",
            )
        })?;
        if ranges.capacity() != self.len {
            return Err(StableError::new(
                "COLUMNAR_LIMIT",
                "schema summary capacity differs from allocation plan",
            ));
        }
        for entry in self.entries() {
            ranges.push(SourceSchemaRange {
                type_url: crate::parse_memory::copy_text(entry.type_url)?,
                minimum: entry.minimum,
                maximum: entry.maximum,
            });
        }
        Ok(SourceSchemaSummary::Ranges(ranges.into_boxed_slice()))
    }
}

impl SourceSchemaSummary {
    #[cfg(test)]
    pub(crate) fn from_rows(rows: &[crate::model::PhysicalRow]) -> Self {
        let mut plan = SchemaPlan::empty();
        plan.populate(rows.iter().map(|r| (r.type_url.as_str(), r.schema_version)));
        plan.materialize().unwrap()
    }

    // A hint-based proof can only be evaluated together with its owning group.
    pub(crate) fn group_definitely_excludes<K>(
        group: &crate::model::GroupMetadata<K>,
        type_url: &str,
        schema_minimum: u32,
        schema_maximum: u32,
    ) -> bool {
        match &group.source_schema_summary {
            Self::HintRange { minimum, maximum } => {
                group.homogeneous_put_type.as_deref().is_some_and(|hint| {
                    hint != type_url || *maximum < schema_minimum || *minimum > schema_maximum
                })
            }
            summary => summary.definitely_excludes(type_url, schema_minimum, schema_maximum),
        }
    }

    fn definitely_excludes(
        &self,
        type_url: &str,
        schema_minimum: u32,
        schema_maximum: u32,
    ) -> bool {
        let Self::Ranges(ranges) = self else {
            return false;
        };
        let Ok(index) = ranges.binary_search_by(|r| r.type_url.as_str().cmp(type_url)) else {
            return true;
        };
        let range = &ranges[index];
        range.maximum < schema_minimum || range.minimum > schema_maximum
    }
    pub(crate) fn is_available(&self) -> bool {
        !matches!(self, Self::Unavailable)
    }
    pub(crate) fn retained_bytes(&self) -> usize {
        match self {
            Self::Ranges(ranges) => ranges
                .iter()
                .fold(size_of::<Self>() + size_of_val(ranges.as_ref()), |n, r| {
                    n.saturating_add(r.type_url.capacity())
                }),
            Self::Unavailable | Self::HintRange { .. } => size_of::<Self>(),
        }
    }
    #[cfg(test)]
    pub(crate) fn heap_capacity_bytes(&self) -> usize {
        match self {
            Self::Ranges(ranges) => {
                size_of_val(ranges.as_ref())
                    + ranges.iter().map(|r| r.type_url.capacity()).sum::<usize>()
            }
            Self::Unavailable | Self::HintRange { .. } => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;
    use crate::{PhysicalRow, RowOperation};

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
    fn type_presence_includes_mixed_types_and_never_prunes_unknown_groups() {
        let build = |count: usize| {
            let rows = (0..count)
                .map(|i| row(i, format!("type-{i}"), 1, RowOperation::Put))
                .collect();
            crate::SegmentReader::build(rows, crate::ColumnarLimits::default())
                .unwrap()
                .1
                .type_presence()
        };
        let known = build(2);
        assert!(!known.excludes("type-0"));
        assert!(!known.excludes("type-1"));
        assert!(known.excludes("absent"));
        let unknown = build(MAX_SOURCE_SCHEMA_SUMMARY_TYPES + 1);
        assert!(!unknown.excludes("type-32"));
        assert!(!unknown.excludes("absent"));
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
    fn promotion_keeps_the_expanded_uniform_range_and_sorted_new_type() {
        let rows = vec![
            row(0, "z.type".into(), 7, RowOperation::Put),
            row(1, "z.type".into(), 2, RowOperation::Delete),
            row(2, "z.type".into(), 11, RowOperation::Put),
            row(3, "a.type".into(), 3, RowOperation::Put),
            row(4, "z.type".into(), 5, RowOperation::Put),
        ];
        let uniform = SourceSchemaSummary::from_rows(&rows[..3]);
        let promoted = SourceSchemaSummary::from_rows(&rows);
        for summary in [&uniform, &promoted] {
            for version in 2..=11 {
                assert!(!summary.definitely_excludes("z.type", version, version));
            }
            assert!(summary.definitely_excludes("z.type", 1, 1));
            assert!(summary.definitely_excludes("z.type", 12, 12));
            assert!(summary.is_available());
        }
        assert!(uniform.definitely_excludes("a.type", 3, 3));
        assert!(!promoted.definitely_excludes("a.type", 3, 3));
        assert!(promoted.definitely_excludes("a.type", 4, 4));
        assert!(promoted.definitely_excludes("missing.type", 1, u32::MAX));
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

#[cfg(test)]
mod reuse_tests;
