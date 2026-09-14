use cognivium_storage_api::PointBatchOptions;

use super::read::authority_read_error;
use super::*;

const MAX_DURABLE_RECORD_BATCH_ROWS: usize = 256;
const DURABLE_RECORD_TYPE_URL: &str = "cognivium.durable_record";

impl LocalAuthoritySnapshot {
    pub(super) fn visit_records(
        &self,
        after: CommitSeq,
        through: CommitSeq,
        batch_rows: usize,
        deadline: Deadline,
        visitor: &mut AuthorityDurableRecordVisitor<'_>,
    ) -> Result<()> {
        if self.requested != self.observed_head {
            return Err(Error::Conflict(
                "durable record iteration requires the fixed current-head snapshot".into(),
            ));
        }
        if after > through || through.0 > self.observed_head {
            return Err(Error::InvalidInput(
                "durable record iteration range is invalid".into(),
            ));
        }
        if batch_rows == 0 || batch_rows > MAX_DURABLE_RECORD_BATCH_ROWS {
            return Err(Error::InvalidInput(
                "durable record batch size is outside 1..=256".into(),
            ));
        }
        if after == through {
            return Ok(());
        }
        let mut next = after
            .0
            .checked_add(1)
            .ok_or_else(|| corrupt_message("durable record sequence exhausted"))?;
        while next <= through.0 {
            deadline.check().map_err(authority_read_error)?;
            let remaining = through
                .0
                .checked_sub(next)
                .and_then(|value| value.checked_add(1))
                .ok_or_else(|| corrupt_message("durable record range underflow"))?;
            let count = usize::try_from(remaining)
                .unwrap_or(usize::MAX)
                .min(batch_rows);
            let mut keys = Vec::new();
            keys.try_reserve_exact(count)
                .map_err(|_| Error::Backpressure {
                    code: "RETENTION_CATCH_UP_MEMORY".into(),
                    message: "durable record key batch allocation failed".into(),
                })?;
            for offset in 0..count {
                let seq = next
                    .checked_add(
                        u64::try_from(offset).map_err(|_| {
                            corrupt_message("durable record batch offset exceeds u64")
                        })?,
                    )
                    .ok_or_else(|| corrupt_message("durable record key sequence overflow"))?;
                keys.push(durable_record_key(seq)?);
            }
            let rows = self
                .objects
                .get_rows_with_options(
                    &keys,
                    PointBatchOptions {
                        deadline: Some(deadline),
                        observer: None,
                    },
                )
                .map_err(authority_read_error)?;
            if rows.len() != keys.len() {
                return Err(corrupt_message(
                    "durable record point batch returned the wrong row count",
                ));
            }
            for (offset, (key, row)) in keys.iter().zip(rows).enumerate() {
                deadline.check().map_err(authority_read_error)?;
                let expected = next
                    .checked_add(
                        u64::try_from(offset).map_err(|_| {
                            corrupt_message("durable record row offset exceeds u64")
                        })?,
                    )
                    .ok_or_else(|| corrupt_message("durable record row sequence overflow"))?;
                let row = row.ok_or_else(|| {
                    corrupt_message(format!("durable record {expected} is missing"))
                })?;
                let record: DurableRecord =
                    serde_json::from_slice(&row.payload).map_err(|error| {
                        corrupt_message(format!("durable record JSON is invalid: {error}"))
                    })?;
                if &row.resource_id != key
                    || row.commit_seq != CommitSeq(expected)
                    || row.schema_version != 1
                    || row.type_url != DURABLE_RECORD_TYPE_URL
                    || record.format_version() != 1
                    || record.commit_seq() != expected
                {
                    return Err(corrupt_message(
                        "durable record physical and logical identity disagree",
                    ));
                }
                visitor(&record)?;
            }
            let last = next
                .checked_add(
                    u64::try_from(count - 1)
                        .map_err(|_| corrupt_message("durable record batch length exceeds u64"))?,
                )
                .ok_or_else(|| corrupt_message("durable record sequence overflow"))?;
            if last == through.0 {
                break;
            }
            next = last
                .checked_add(1)
                .ok_or_else(|| corrupt_message("durable record sequence exhausted"))?;
        }
        Ok(())
    }
}

fn durable_record_key(seq: u64) -> Result<ResourceId> {
    ResourceId::parse(format!("system:wal-record:{seq}"))
        .map_err(|error| corrupt_message(format!("durable record key is invalid: {error}")))
}
