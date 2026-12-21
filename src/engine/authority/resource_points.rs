use super::*;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_storage_api::SnapshotRow;

impl LocalAuthoritySnapshot {
    pub(in crate::engine) fn resource_point_rows(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<SnapshotRow>>> {
        if ids.len() > 256 {
            return Err(Error::InvalidInput(
                "authority Resource batch exceeds 256 rows".into(),
            ));
        }
        deadline
            .check()
            .map_err(super::read::authority_read_error)?;
        let keys = ids
            .iter()
            .map(|id| object_key::<ResourceObject>(tenant, id))
            .collect::<Vec<_>>();
        self.objects
            .get_rows_with_options(
                &keys,
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )
            .map_err(super::read::authority_read_error)
    }
    pub(in crate::engine) fn decode_resource_point(
        &self,
        row: &SnapshotRow,
        tenant: &str,
        id: &str,
        deadline: Deadline,
    ) -> Result<ResourceObject> {
        let value = self.decode_typed_resource_candidate(
            row,
            tenant,
            deadline,
            ReadOperationObserver::new(),
        )?;
        if value.id != id {
            return Err(Error::Corruption {
                offset: 0,
                reason: "authority Resource does not match requested identity".into(),
            });
        }
        Ok(value)
    }
}
