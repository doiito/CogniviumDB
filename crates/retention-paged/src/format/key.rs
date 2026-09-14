use cognivium_common::Result;
use serde::{Deserialize, Serialize};

use super::bytes::{Reader, put_i64_ordered, put_ordered_segment};
use super::{MAX_KEY_BYTES, MAX_STRING_BYTES, corrupt, limit};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub enum RetentionTable {
    Schedule = 1,
    Chunk = 2,
    Evidence = 3,
    Claim = 4,
}

impl RetentionTable {
    pub fn decode(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Schedule),
            2 => Ok(Self::Chunk),
            3 => Ok(Self::Evidence),
            4 => Ok(Self::Claim),
            _ => Err(corrupt("retention table kind is invalid")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum RetentionKey {
    Schedule {
        tenant: String,
        retention_until: i64,
        artifact_id: String,
    },
    Chunk {
        tenant: String,
        artifact_id: String,
        chunk_id: String,
    },
    Evidence {
        tenant: String,
        artifact_id: String,
        evidence_id: String,
    },
    Claim {
        tenant: String,
        evidence_id: String,
        claim_id: String,
    },
}

impl RetentionKey {
    pub const fn table(&self) -> RetentionTable {
        match self {
            Self::Schedule { .. } => RetentionTable::Schedule,
            Self::Chunk { .. } => RetentionTable::Chunk,
            Self::Evidence { .. } => RetentionTable::Evidence,
            Self::Claim { .. } => RetentionTable::Claim,
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::Schedule {
                tenant,
                retention_until,
                artifact_id,
            } => {
                valid_string(tenant)?;
                valid_string(artifact_id)?;
                if *retention_until <= 0 {
                    return Err(corrupt("schedule deadline must be positive"));
                }
            }
            Self::Chunk {
                tenant,
                artifact_id,
                chunk_id,
            } => {
                valid_string(tenant)?;
                valid_string(artifact_id)?;
                valid_string(chunk_id)?;
            }
            Self::Evidence {
                tenant,
                artifact_id,
                evidence_id,
            } => {
                valid_string(tenant)?;
                valid_string(artifact_id)?;
                valid_string(evidence_id)?;
            }
            Self::Claim {
                tenant,
                evidence_id,
                claim_id,
            } => {
                valid_string(tenant)?;
                valid_string(evidence_id)?;
                valid_string(claim_id)?;
            }
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(encoded_upper_bound(self)?)
            .map_err(|_| limit("retention key allocation failed"))?;
        match self {
            Self::Schedule {
                tenant,
                retention_until,
                artifact_id,
            } => {
                put_ordered_segment(&mut output, tenant);
                put_i64_ordered(&mut output, *retention_until);
                put_ordered_segment(&mut output, artifact_id);
            }
            Self::Chunk {
                tenant,
                artifact_id,
                chunk_id,
            }
            | Self::Evidence {
                tenant,
                artifact_id,
                evidence_id: chunk_id,
            } => {
                put_ordered_segment(&mut output, tenant);
                put_ordered_segment(&mut output, artifact_id);
                put_ordered_segment(&mut output, chunk_id);
            }
            Self::Claim {
                tenant,
                evidence_id,
                claim_id,
            } => {
                put_ordered_segment(&mut output, tenant);
                put_ordered_segment(&mut output, evidence_id);
                put_ordered_segment(&mut output, claim_id);
            }
        }
        if output.len() > MAX_KEY_BYTES {
            return Err(limit("encoded retention key exceeds its hard limit"));
        }
        Ok(output)
    }

    pub fn decode(table: RetentionTable, bytes: &[u8]) -> Result<Self> {
        if bytes.is_empty() || bytes.len() > MAX_KEY_BYTES {
            return Err(corrupt("encoded retention key length is invalid"));
        }
        let mut reader = Reader::new(bytes);
        let tenant = reader.ordered_segment(MAX_STRING_BYTES)?;
        let value = match table {
            RetentionTable::Schedule => Self::Schedule {
                tenant,
                retention_until: reader.i64_ordered()?,
                artifact_id: reader.ordered_segment(MAX_STRING_BYTES)?,
            },
            RetentionTable::Chunk => Self::Chunk {
                tenant,
                artifact_id: reader.ordered_segment(MAX_STRING_BYTES)?,
                chunk_id: reader.ordered_segment(MAX_STRING_BYTES)?,
            },
            RetentionTable::Evidence => Self::Evidence {
                tenant,
                artifact_id: reader.ordered_segment(MAX_STRING_BYTES)?,
                evidence_id: reader.ordered_segment(MAX_STRING_BYTES)?,
            },
            RetentionTable::Claim => Self::Claim {
                tenant,
                evidence_id: reader.ordered_segment(MAX_STRING_BYTES)?,
                claim_id: reader.ordered_segment(MAX_STRING_BYTES)?,
            },
        };
        reader.finish()?;
        value.validate()?;
        Ok(value)
    }
}

pub(crate) fn encode_tenant_prefix(tenant: &str) -> Result<Vec<u8>> {
    valid_string(tenant)?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(tenant.len().saturating_mul(2).saturating_add(2))
        .map_err(|_| limit("retention tenant prefix allocation failed"))?;
    put_ordered_segment(&mut output, tenant);
    check_prefix(output)
}

pub(crate) fn encode_schedule_deadline_prefix(tenant: &str, cutoff: i64) -> Result<Vec<u8>> {
    if cutoff <= 0 {
        return Err(corrupt("schedule cutoff must be positive"));
    }
    let mut output = encode_tenant_prefix(tenant)?;
    put_i64_ordered(&mut output, cutoff);
    check_prefix(output)
}

pub(crate) fn encode_relationship_prefix(tenant: &str, owner: &str) -> Result<Vec<u8>> {
    valid_string(owner)?;
    let mut output = encode_tenant_prefix(tenant)?;
    put_ordered_segment(&mut output, owner);
    check_prefix(output)
}

fn check_prefix(output: Vec<u8>) -> Result<Vec<u8>> {
    if output.is_empty() || output.len() > MAX_KEY_BYTES {
        Err(limit("encoded retention key prefix exceeds its hard limit"))
    } else {
        Ok(output)
    }
}

fn encoded_upper_bound(key: &RetentionKey) -> Result<usize> {
    let (strings, fixed): ([&str; 3], usize) = match key {
        RetentionKey::Schedule {
            tenant,
            artifact_id,
            ..
        } => ([tenant, artifact_id, ""], 8),
        RetentionKey::Chunk {
            tenant,
            artifact_id,
            chunk_id,
        } => ([tenant, artifact_id, chunk_id], 0),
        RetentionKey::Evidence {
            tenant,
            artifact_id,
            evidence_id,
        } => ([tenant, artifact_id, evidence_id], 0),
        RetentionKey::Claim {
            tenant,
            evidence_id,
            claim_id,
        } => ([tenant, evidence_id, claim_id], 0),
    };
    strings.iter().try_fold(fixed, |total, value| {
        value
            .len()
            .checked_mul(2)
            .and_then(|bytes| bytes.checked_add(2))
            .and_then(|bytes| total.checked_add(bytes))
            .ok_or_else(|| limit("retention key size overflow"))
    })
}

fn valid_string(value: &str) -> Result<()> {
    if value.is_empty() || value.len() > MAX_STRING_BYTES {
        Err(corrupt("retention key string length is invalid"))
    } else {
        Ok(())
    }
}
