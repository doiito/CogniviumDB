//! Owned parser results; only a single source group can arrive already packed.
use cognivium_common::{Result, StableError};

use super::MetadataParts;
use crate::fence_directory::{FenceBounds, FenceKey};
use crate::model::GroupMetadata;
use crate::source_schema_summary::SourceSchemaSummary;

#[derive(Debug)]
pub(crate) enum ParsedGroupMetadata {
    Raw(GroupMetadata<crate::model::OwnedFenceStrings>),
    Owned(super::OwnedGroupMetadata),
    Single(GroupMetadata),
    Pending(super::pending::PendingGroupMetadata),
}

impl ParsedGroupMetadata {
    #[inline]
    pub(crate) fn row_count(&self) -> usize {
        match self {
            Self::Raw(g) => g.row_count,
            Self::Owned(g) => g.fields.row_count,
            Self::Single(g) => g.row_count,
            Self::Pending(p) => p.fields.row_count,
        }
    }

    #[inline]
    pub(crate) fn decoded_estimated_bytes(&self) -> usize {
        match self {
            Self::Raw(g) => g.decoded_estimated_bytes,
            Self::Owned(g) => g.fields.decoded_estimated_bytes,
            Self::Single(g) => g.decoded_estimated_bytes,
            Self::Pending(p) => p.fields.decoded_estimated_bytes,
        }
    }

    #[inline(always)]
    pub(crate) fn min_id(&self) -> Result<&str> {
        match self {
            Self::Raw(g) => Ok(&g.fences.min_id),
            Self::Owned(g) => Ok(&g.min_id),
            Self::Single(g) => complete_key(g.min_id()),
            Self::Pending(_) => Err(super::pending::pending_error()),
        }
    }

    #[inline(always)]
    pub(crate) fn max_id(&self) -> Result<&str> {
        match self {
            Self::Raw(g) => Ok(&g.fences.max_id),
            Self::Owned(g) => Ok(g.max_id()),
            Self::Single(g) => complete_key(g.max_id()),
            Self::Pending(_) => Err(super::pending::pending_error()),
        }
    }

    #[cfg(any(test, feature = "metadata-tail"))]
    pub(crate) fn storage(&self) -> &crate::model::GroupStorage {
        match self {
            Self::Raw(g) => &g.storage,
            Self::Owned(g) => &g.fields.storage,
            Self::Single(g) => &g.storage,
            Self::Pending(p) => &p.fields.storage,
        }
    }

    #[cfg(test)]
    pub(crate) fn into_raw(self) -> Result<GroupMetadata<crate::model::OwnedFenceStrings>> {
        match self {
            Self::Raw(g) => Ok(g),
            Self::Single(_) | Self::Pending(_) | Self::Owned(_) => Err(StableError::new(
                "COLUMNAR_LIMIT",
                "standalone fixture requires raw metadata",
            )),
        }
    }
}

#[inline]
fn complete_key<'a>(key: FenceKey<'a>) -> Result<&'a str> {
    key.contiguous_str().ok_or_else(|| {
        StableError::new("COLUMNAR_CORRUPT", "single group fence must be contiguous")
    })
}

enum MetadataFences {
    Raw(String, String),
    Owned(String, Option<String>),
    Single(FenceBounds),
}

pub(crate) struct AdmittedMetadataParts {
    fences: MetadataFences,
    homogeneous_put_type: Option<Box<str>>,
    source_schema_summary: SourceSchemaSummary,
}

impl AdmittedMetadataParts {
    pub(super) fn raw(parts: MetadataParts) -> Self {
        Self {
            fences: MetadataFences::Raw(parts.min_id, parts.max_id),
            homogeneous_put_type: parts.homogeneous_put_type,
            source_schema_summary: parts.source_schema_summary,
        }
    }

    pub(super) fn single(
        fences: FenceBounds,
        homogeneous_put_type: Option<Box<str>>,
        source_schema_summary: SourceSchemaSummary,
    ) -> Self {
        Self {
            fences: MetadataFences::Single(fences),
            homogeneous_put_type,
            source_schema_summary,
        }
    }

    pub(super) fn owned(
        min: String,
        max: Option<String>,
        homogeneous_put_type: Option<Box<str>>,
        source_schema_summary: SourceSchemaSummary,
    ) -> Self {
        Self {
            fences: MetadataFences::Owned(min, max),
            homogeneous_put_type,
            source_schema_summary,
        }
    }

    #[inline(always)]
    pub(crate) fn into_metadata(
        self,
        fields: impl FnOnce(Option<Box<str>>, SourceSchemaSummary) -> GroupMetadata<()>,
    ) -> ParsedGroupMetadata {
        let base = fields(self.homogeneous_put_type, self.source_schema_summary);
        match self.fences {
            MetadataFences::Raw(min, max) => {
                ParsedGroupMetadata::Raw(base.with_fences(crate::model::OwnedFenceStrings {
                    min_id: min,
                    max_id: max,
                }))
            }
            MetadataFences::Owned(min_id, max_id) => {
                ParsedGroupMetadata::Owned(super::OwnedGroupMetadata {
                    fields: base,
                    min_id,
                    max_id,
                })
            }
            MetadataFences::Single(fences) => ParsedGroupMetadata::Single(base.with_fences(fences)),
        }
    }
}
