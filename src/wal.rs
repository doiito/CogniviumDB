use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::model::DurableRecord;

const MAGIC: [u8; 4] = *b"CGWL";
const COMMIT_MARKER: [u8; 8] = *b"COMMIT!!";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 20;
const MAX_FRAME_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug)]
pub struct Wal {
    file: File,
    path: PathBuf,
    valid_len: u64,
}

impl Wal {
    pub fn open(database_dir: &Path) -> Result<(Self, Vec<DurableRecord>)> {
        let wal_dir = database_dir.join("wal");
        fs::create_dir_all(&wal_dir)?;
        let path = wal_dir.join("WAL-000001.log");
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        let (records, valid_len) = recover(&mut file)?;
        let physical_len = file.metadata()?.len();
        if valid_len < physical_len {
            file.set_len(valid_len)?;
            file.sync_data()?;
        }
        file.seek(SeekFrom::End(0))?;
        Ok((
            Self {
                file,
                path,
                valid_len,
            },
            records,
        ))
    }

    pub fn append(&mut self, record: &DurableRecord) -> Result<()> {
        let payload = serde_json::to_vec(record)?;
        if payload.len() as u64 > MAX_FRAME_BYTES {
            return Err(Error::InvalidInput(
                "transaction frame exceeds 64 MiB".into(),
            ));
        }
        let checksum = crc32fast::hash(&payload);
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend_from_slice(&MAGIC);
        header.extend_from_slice(&VERSION.to_le_bytes());
        header.extend_from_slice(&0_u16.to_le_bytes());
        header.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        header.extend_from_slice(&checksum.to_le_bytes());

        self.file.write_all(&header)?;
        self.file.write_all(&payload)?;
        self.file.write_all(&COMMIT_MARKER)?;
        self.file.sync_data()?;
        self.valid_len += (header.len() + payload.len() + COMMIT_MARKER.len()) as u64;
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
    pub const fn valid_len(&self) -> u64 {
        self.valid_len
    }
}

fn recover(file: &mut File) -> Result<(Vec<DurableRecord>, u64)> {
    file.seek(SeekFrom::Start(0))?;
    let file_len = file.metadata()?.len();
    let mut records = Vec::new();
    let mut offset = 0_u64;

    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < HEADER_LEN as u64 {
            break;
        }
        let mut header = [0_u8; HEADER_LEN];
        file.read_exact(&mut header)?;
        if header[0..4] != MAGIC {
            return Err(corruption(offset, "invalid WAL magic"));
        }
        let version = u16::from_le_bytes([header[4], header[5]]);
        if version != VERSION {
            return Err(Error::IncompatibleFormat(format!("WAL version {version}")));
        }
        let payload_len = u64::from_le_bytes(header[8..16].try_into().expect("fixed slice"));
        let expected_crc = u32::from_le_bytes(header[16..20].try_into().expect("fixed slice"));
        if payload_len > MAX_FRAME_BYTES {
            return Err(corruption(offset, "frame length exceeds limit"));
        }
        let frame_len = HEADER_LEN as u64 + payload_len + COMMIT_MARKER.len() as u64;
        if remaining < frame_len {
            break;
        }
        let mut payload = vec![0_u8; payload_len as usize];
        file.read_exact(&mut payload)?;
        let mut marker = [0_u8; COMMIT_MARKER.len()];
        file.read_exact(&mut marker)?;
        if marker != COMMIT_MARKER {
            return Err(corruption(offset, "missing commit marker"));
        }
        if crc32fast::hash(&payload) != expected_crc {
            return Err(corruption(offset, "payload checksum mismatch"));
        }
        let record: DurableRecord = serde_json::from_slice(&payload).map_err(|error| {
            corruption(offset, &format!("invalid transaction payload: {error}"))
        })?;
        records.push(record);
        offset += frame_len;
    }
    Ok((records, offset))
}

fn corruption(offset: u64, reason: &str) -> Error {
    Error::Corruption {
        offset,
        reason: reason.to_owned(),
    }
}

pub fn verify_file(path: &Path) -> Result<Vec<DurableRecord>> {
    let mut file = OpenOptions::new().read(true).open(path).map_err(|error| {
        if error.kind() == ErrorKind::NotFound {
            Error::NotFound
        } else {
            error.into()
        }
    })?;
    let (records, valid) = recover(&mut file)?;
    if valid != file.metadata()?.len() {
        return Err(Error::Corruption {
            offset: valid,
            reason: "incomplete WAL tail".into(),
        });
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::*;
    use std::collections::BTreeMap;

    fn record(seq: u64) -> TransactionRecord {
        let input = ObservationInput {
            subject: "s".into(),
            predicate: "p".into(),
            object: TypedValue::String("o".into()),
            valid_from: 0,
            valid_to: None,
            confidence: 1.0,
            evidence: EvidenceInput {
                artifact_uri: "u".into(),
                content_hash: "h".into(),
                locator: "l".into(),
                trust: 1.0,
            },
            text: String::new(),
            embedding: vec![],
            context_hash: None,
            attributes: BTreeMap::new(),
        };
        let observation = Observation {
            id: "o".into(),
            tenant_id: "t".into(),
            idempotency_key: "k".into(),
            status: ObservationStatus::Rejected,
            input,
            violations: vec![],
            created_at: 0,
            commit_seq: seq,
        };
        TransactionRecord {
            format_version: 1,
            commit_seq: seq,
            committed_at: 0,
            observation,
            evidence: None,
            claim: None,
            audit: AuditEvent {
                id: "a".into(),
                tenant_id: "t".into(),
                action: "x".into(),
                subject: "x".into(),
                object_ids: vec![],
                outcome: "ok".into(),
                timestamp: 0,
                commit_seq: seq,
            },
            outbox: None,
        }
    }

    #[test]
    fn recovers_committed_frames_and_truncates_partial_tail() {
        let dir = tempfile::tempdir().unwrap();
        let (mut wal, records) = Wal::open(dir.path()).unwrap();
        assert!(records.is_empty());
        wal.append(&DurableRecord::Knowledge(Box::new(record(1))))
            .unwrap();
        drop(wal);
        let path = dir.path().join("wal/WAL-000001.log");
        let original = fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"CG")
            .unwrap();
        let (_wal, records) = Wal::open(dir.path()).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(fs::metadata(path).unwrap().len(), original);
    }
}
