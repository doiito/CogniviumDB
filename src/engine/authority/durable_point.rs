//! Bounded one-record projection without decoding unrelated durable variants.
use super::read::authority_read_error;
use super::*;

impl LocalAuthoritySnapshot {
    pub(super) fn visit_record_bytes(
        &self,
        seq: CommitSeq,
        maximum: usize,
        deadline: Deadline,
        visitor: &mut AuthorityDurableBytesVisitor<'_>,
    ) -> Result<()> {
        deadline.check().map_err(authority_read_error)?;
        if self.requested != self.observed_head
            || seq.0 == 0
            || seq.0 > self.observed_head
            || maximum == 0
            || maximum > 64 * 1024 * 1024
        {
            return Err(Error::InvalidInput("bounded durable point requires a current snapshot, valid sequence and payload bound".into()));
        }
        let key = ResourceId::parse(format!("system:wal-record:{}", seq.0))
            .map_err(|_| corrupt_message("durable point key is invalid"))?;
        let rows = self
            .objects
            .get_rows_with_options(
                std::slice::from_ref(&key),
                PointBatchOptions {
                    deadline: Some(deadline),
                    observer: None,
                },
            )
            .map_err(authority_read_error)?;
        if rows.len() != 1 {
            return Err(corrupt_message(
                "durable point returned an invalid row count",
            ));
        }
        let row = rows
            .into_iter()
            .next()
            .flatten()
            .ok_or_else(|| corrupt_message("durable point is missing"))?;
        if row.resource_id != key
            || row.commit_seq != seq
            || row.schema_version != 1
            || row.type_url != "cognivium.durable_record"
            || row.payload.len() > maximum
        {
            return Err(corrupt_message(
                "durable point identity or payload bound differs",
            ));
        }
        deadline.check().map_err(authority_read_error)?;
        visitor(&row.payload)?;
        deadline.check().map_err(authority_read_error)
    }
}
