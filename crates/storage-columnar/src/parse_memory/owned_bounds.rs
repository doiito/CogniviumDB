//! Completed source metadata can reuse one owned ID for both single-row bounds.
use crate::model::GroupMetadata;
use cognivium_common::Result;

#[derive(Debug)]
pub(crate) struct OwnedGroupMetadata {
    pub fields: GroupMetadata<()>,
    pub min_id: String,
    pub max_id: Option<String>,
}

impl OwnedGroupMetadata {
    pub(crate) fn from_raw(group: GroupMetadata<crate::model::OwnedFenceStrings>) -> Self {
        let (fields, fences) = group.map_fences_with(|fences| ((), fences));
        Self {
            fields,
            min_id: fences.min_id,
            max_id: Some(fences.max_id),
        }
    }

    pub(crate) fn max_id(&self) -> &str {
        self.max_id.as_deref().unwrap_or(&self.min_id)
    }

    pub(crate) fn raw_charge(&self) -> Result<usize> {
        // Keep the original two-buffer quote and refund, even when no duplicate
        // max allocation was needed. The source admission prepaid both bounds.
        super::raw_fence_bytes(
            self.min_id.capacity(),
            self.max_id
                .as_ref()
                .map_or(self.min_id.capacity(), String::capacity),
        )
    }

    pub(crate) fn with_fences<F>(self, fences: F) -> GroupMetadata<F> {
        self.fields.with_fences(fences)
    }
}

#[cfg(test)]
mod tests;
