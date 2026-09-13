use cognivium_common::{Result, StableError};

use crate::format::{
    RetentionKey, RetentionTable, encode_relationship_prefix, encode_schedule_deadline_prefix,
    encode_tenant_prefix,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionRange {
    table: RetentionTable,
    start_inclusive: Vec<u8>,
    end_exclusive: Vec<u8>,
}

impl RetentionRange {
    /// Covers every canonical key of one table. Canonical keys always begin
    /// with a non-empty ordered tenant segment, hence they sort strictly
    /// between these sentinels.
    pub fn all(table: RetentionTable) -> Self {
        Self {
            table,
            start_inclusive: vec![0],
            end_exclusive: vec![u8::MAX],
        }
    }

    pub fn schedule_through(tenant: &str, cutoff_inclusive: i64) -> Result<Self> {
        let start = encode_tenant_prefix(tenant)?;
        let end = successor(encode_schedule_deadline_prefix(tenant, cutoff_inclusive)?)?;
        Self::new(RetentionTable::Schedule, start, end)
    }

    pub fn schedule_page(
        tenant: &str,
        cutoff_inclusive: i64,
        after: Option<(i64, &str)>,
    ) -> Result<Self> {
        let start = if let Some((retention_until, artifact_id)) = after {
            if retention_until <= 0 || retention_until > cutoff_inclusive {
                return Err(invalid(
                    "retention schedule continuation is outside the requested cutoff",
                ));
            }
            successor(
                RetentionKey::Schedule {
                    tenant: tenant.to_owned(),
                    retention_until,
                    artifact_id: artifact_id.to_owned(),
                }
                .encode()?,
            )?
        } else {
            encode_tenant_prefix(tenant)?
        };
        let end = successor(encode_schedule_deadline_prefix(tenant, cutoff_inclusive)?)?;
        Self::new(RetentionTable::Schedule, start, end)
    }

    pub fn relationships(table: RetentionTable, tenant: &str, owner: &str) -> Result<Self> {
        if table == RetentionTable::Schedule {
            return Err(invalid("schedule is not a relationship retention table"));
        }
        let start = encode_relationship_prefix(tenant, owner)?;
        let end = successor(start.clone())?;
        Self::new(table, start, end)
    }

    pub fn exact(key: &RetentionKey) -> Result<Self> {
        let encoded = key.encode()?;
        Self::new(key.table(), encoded.clone(), successor(encoded)?)
    }

    pub fn closed(first: &RetentionKey, last: &RetentionKey) -> Result<Self> {
        if first.table() != last.table() {
            return Err(invalid("retention closed range mixes table kinds"));
        }
        let start = first.encode()?;
        let last = last.encode()?;
        if start > last {
            return Err(invalid("retention closed range is reversed"));
        }
        Self::new(first.table(), start, successor(last)?)
    }

    pub const fn table(&self) -> RetentionTable {
        self.table
    }

    pub(crate) fn start(&self) -> &[u8] {
        &self.start_inclusive
    }

    pub(crate) fn end(&self) -> &[u8] {
        &self.end_exclusive
    }

    fn new(table: RetentionTable, start: Vec<u8>, end: Vec<u8>) -> Result<Self> {
        if start.is_empty() || end.is_empty() || start >= end {
            return Err(invalid("retention range boundaries are invalid"));
        }
        Ok(Self {
            table,
            start_inclusive: start,
            end_exclusive: end,
        })
    }
}

fn successor(mut prefix: Vec<u8>) -> Result<Vec<u8>> {
    let Some(index) = prefix.iter().rposition(|byte| *byte != u8::MAX) else {
        return Err(invalid("retention range prefix has no finite successor"));
    };
    prefix[index] += 1;
    prefix.truncate(index + 1);
    Ok(prefix)
}

fn invalid(message: impl Into<String>) -> StableError {
    StableError::new("PAGED_RETENTION_RANGE", message)
}
