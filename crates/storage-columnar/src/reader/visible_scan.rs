use std::borrow::Cow;

use super::*;

impl SegmentReader {
    pub fn visible_rows(&self, snapshot: CommitSeq) -> Result<Vec<PhysicalRow>> {
        self.scan_visible(snapshot, None)
    }

    pub fn visible_puts_of_type(
        &self,
        type_url: &str,
        snapshot: CommitSeq,
    ) -> Result<Vec<PhysicalRow>> {
        self.scan_visible(snapshot, Some(type_url))
    }

    fn scan_visible(
        &self,
        snapshot: CommitSeq,
        put_type: Option<&str>,
    ) -> Result<Vec<PhysicalRow>> {
        let mut output = Vec::new();
        let cache_decoded_groups = self.cache_can_hold_all();
        for group in self
            .groups
            .iter()
            .filter(|group| group.min_commit <= snapshot)
        {
            if cache_decoded_groups {
                let rows = self.decode(group)?;
                for versions in rows.chunk_by(|a, b| a.resource_id == b.resource_id) {
                    if let Some(row) = versions.iter().rfind(|row| row.commit_seq <= snapshot) {
                        record_visible(&mut output, Cow::Borrowed(row), put_type);
                    }
                }
            } else {
                for row in self.decode_owned_rows(group)? {
                    if row.commit_seq <= snapshot {
                        record_visible(&mut output, Cow::Owned(row), put_type);
                    }
                }
            }
        }
        Ok(output)
    }
}

fn record_visible(
    output: &mut Vec<PhysicalRow>,
    row: Cow<'_, PhysicalRow>,
    put_type: Option<&str>,
) {
    // All opens validate strict (ID, commit) order across groups. A newer
    // version supersedes the tail even if it is deleted or changes type.
    if output
        .last()
        .is_some_and(|last| last.resource_id == row.resource_id)
    {
        output.pop();
    }
    if put_type.is_none_or(|t| row.operation == RowOperation::Put && row.type_url == t) {
        output.push(row.into_owned());
    }
}
