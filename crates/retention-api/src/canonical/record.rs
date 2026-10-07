use cognivium_common::Result;

use super::wire::{Reader, put_string, put_u16, put_u64};
use super::{MAX_STRING_BYTES, MAX_VALUE_BYTES, RetentionKey, RetentionTable, corrupt, limit};

const RECORD_MAJOR: u16 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleValue {
    pub artifact_version: u64,
    pub artifact_system_from: u64,
    pub retention_class: String,
    pub legal_hold: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkValue {
    pub chunk_version: u64,
    pub chunk_system_from: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvidenceValue {
    pub artifact_version: u64,
    pub artifact_system_from: u64,
    pub evidence_system_from: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimValue {
    pub claim_system_from: u64,
    pub eligible_for_expiry: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetentionRecord {
    Schedule {
        key: RetentionKey,
        value: ScheduleValue,
    },
    Chunk {
        key: RetentionKey,
        value: ChunkValue,
    },
    Evidence {
        key: RetentionKey,
        value: EvidenceValue,
    },
    Claim {
        key: RetentionKey,
        value: ClaimValue,
    },
}

impl RetentionRecord {
    /// Latest authority sequence referenced by this record, without encoding.
    pub const fn latest_system_from(&self) -> u64 {
        match self {
            Self::Schedule { value, .. } => value.artifact_system_from,
            Self::Chunk { value, .. } => value.chunk_system_from,
            Self::Evidence { value, .. } => {
                if value.artifact_system_from > value.evidence_system_from {
                    value.artifact_system_from
                } else {
                    value.evidence_system_from
                }
            }
            Self::Claim { value, .. } => value.claim_system_from,
        }
    }

    pub const fn table(&self) -> RetentionTable {
        match self {
            Self::Schedule { .. } => RetentionTable::Schedule,
            Self::Chunk { .. } => RetentionTable::Chunk,
            Self::Evidence { .. } => RetentionTable::Evidence,
            Self::Claim { .. } => RetentionTable::Claim,
        }
    }

    pub fn key(&self) -> &RetentionKey {
        match self {
            Self::Schedule { key, .. }
            | Self::Chunk { key, .. }
            | Self::Evidence { key, .. }
            | Self::Claim { key, .. } => key,
        }
    }

    pub fn encode_key(&self) -> Result<Vec<u8>> {
        if self.key().table() != self.table() {
            return Err(corrupt("retention record key has the wrong table kind"));
        }
        self.key().encode()
    }

    pub fn encode_value(&self) -> Result<Vec<u8>> {
        self.encode_key()?;
        let mut output = Vec::new();
        output
            .try_reserve_exact(MAX_VALUE_BYTES.min(64))
            .map_err(|_| limit("retention value allocation failed"))?;
        put_u16(&mut output, RECORD_MAJOR);
        match self {
            Self::Schedule { value, .. } => {
                nonzero(value.artifact_version, "artifact version")?;
                nonzero(value.artifact_system_from, "artifact system_from")?;
                if value.retention_class.is_empty()
                    || value.retention_class.len() > MAX_STRING_BYTES
                {
                    return Err(corrupt("retention class length is invalid"));
                }
                put_u64(&mut output, value.artifact_version);
                put_u64(&mut output, value.artifact_system_from);
                put_string(&mut output, &value.retention_class)?;
                output.push(u8::from(value.legal_hold));
            }
            Self::Chunk { value, .. } => {
                nonzero(value.chunk_version, "chunk version")?;
                nonzero(value.chunk_system_from, "chunk system_from")?;
                put_u64(&mut output, value.chunk_version);
                put_u64(&mut output, value.chunk_system_from);
            }
            Self::Evidence { value, .. } => {
                nonzero(value.artifact_version, "evidence artifact version")?;
                nonzero(value.artifact_system_from, "evidence artifact system_from")?;
                nonzero(value.evidence_system_from, "evidence system_from")?;
                put_u64(&mut output, value.artifact_version);
                put_u64(&mut output, value.artifact_system_from);
                put_u64(&mut output, value.evidence_system_from);
            }
            Self::Claim { value, .. } => {
                nonzero(value.claim_system_from, "claim system_from")?;
                put_u64(&mut output, value.claim_system_from);
                output.push(u8::from(value.eligible_for_expiry));
            }
        }
        if output.len() > MAX_VALUE_BYTES {
            return Err(limit("encoded retention value exceeds its hard limit"));
        }
        Ok(output)
    }

    pub fn decode(table: RetentionTable, key: &[u8], value: &[u8]) -> Result<Self> {
        if value.is_empty() || value.len() > MAX_VALUE_BYTES {
            return Err(corrupt("encoded retention value length is invalid"));
        }
        let key = RetentionKey::decode(table, key)?;
        let mut reader = Reader::new(value);
        if reader.u16()? != RECORD_MAJOR {
            return Err(corrupt("retention record major version is unsupported"));
        }
        let record = match table {
            RetentionTable::Schedule => {
                let artifact_version = reader.u64()?;
                let artifact_system_from = reader.u64()?;
                let retention_class = reader.string(MAX_STRING_BYTES)?;
                let legal_hold = boolean(reader.u8()?)?;
                Self::Schedule {
                    key,
                    value: ScheduleValue {
                        artifact_version,
                        artifact_system_from,
                        retention_class,
                        legal_hold,
                    },
                }
            }
            RetentionTable::Chunk => Self::Chunk {
                key,
                value: ChunkValue {
                    chunk_version: reader.u64()?,
                    chunk_system_from: reader.u64()?,
                },
            },
            RetentionTable::Evidence => Self::Evidence {
                key,
                value: EvidenceValue {
                    artifact_version: reader.u64()?,
                    artifact_system_from: reader.u64()?,
                    evidence_system_from: reader.u64()?,
                },
            },
            RetentionTable::Claim => Self::Claim {
                key,
                value: ClaimValue {
                    claim_system_from: reader.u64()?,
                    eligible_for_expiry: boolean(reader.u8()?)?,
                },
            },
        };
        reader.finish()?;
        record.encode_value()?;
        Ok(record)
    }
}

fn boolean(value: u8) -> Result<bool> {
    match value {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(corrupt("retention boolean is not canonical")),
    }
}

fn nonzero(value: u64, field: &'static str) -> Result<()> {
    if value == 0 {
        Err(corrupt(format!("{field} must be non-zero")))
    } else {
        Ok(())
    }
}
