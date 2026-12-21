//! Tenant-keyed authority point rows for bounded, governed Claim decoding.
use super::*;
use cognivium_common::read_observer::ReadOperationObserver;
use cognivium_storage_api::SnapshotRow;

impl LocalAuthoritySnapshot {
    /// Probe a bounded group before materializing owned payloads. An unsupported
    /// operation or a group that cannot fit can still use smaller point reads.
    pub(in crate::engine) fn try_candidate_rows(
        &self,
        tenant: &str,
        ids: &[&ResourceId],
        maximum: usize,
        deadline: Deadline,
    ) -> Result<Option<Vec<Option<SnapshotRow>>>> {
        if !(2..=cognivium_index_api::ELIGIBILITY_BATCH_SIZE).contains(&ids.len()) || maximum == 0 {
            return Err(Error::InvalidInput("invalid phrase point batch".into()));
        }
        deadline
            .check()
            .map_err(super::read::authority_read_error)?;
        let keys = ids
            .iter()
            .map(|id| object_key::<Claim>(tenant, id.as_str()))
            .collect::<Vec<_>>();
        // Local storage charges unique and output payloads, metadata and slots
        // before materialization. Inputs here are distinct per provider batch.
        match self.objects.get_rows_with_payload_limits(
            &keys,
            maximum,
            maximum.saturating_mul(2),
            PointBatchOptions {
                deadline: Some(deadline),
                observer: None,
            },
        ) {
            Ok(rows) => Ok(Some(rows)),
            Err(e)
                if matches!(
                    e.code.as_str(),
                    "STORAGE_LIMIT" | "UNSUPPORTED_STORAGE_OPERATION"
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(super::read::authority_read_error(e)),
        }
    }

    pub(in crate::engine) fn claim_point_rows(
        &self,
        tenant: &str,
        ids: &[String],
        deadline: Deadline,
    ) -> Result<Vec<Option<SnapshotRow>>> {
        if ids.len() > 256 {
            return Err(Error::InvalidInput(
                "authority Claim batch exceeds 256 rows".into(),
            ));
        }
        deadline
            .check()
            .map_err(super::read::authority_read_error)?;
        let keys = ids
            .iter()
            .map(|id| object_key::<Claim>(tenant, id))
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

    pub(in crate::engine) fn decode_claim_point(
        &self,
        row: &SnapshotRow,
        tenant: &str,
        id: &str,
        deadline: Deadline,
    ) -> Result<Claim> {
        let claim =
            self.decode_typed_claim_candidate(row, tenant, deadline, ReadOperationObserver::new())?;
        if claim.id != id {
            return Err(Error::Corruption {
                offset: 0,
                reason: "authority Claim does not match requested point identity".into(),
            });
        }
        Ok(claim)
    }
}
