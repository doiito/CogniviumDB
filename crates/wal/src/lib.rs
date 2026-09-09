#![forbid(unsafe_code)]

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use cognivium_common::{Digest, Result, StableError};
use serde::{Deserialize, Serialize};

const MAGIC: [u8; 4] = *b"CGWL";
const MARKER: [u8; 8] = *b"COMMIT!!";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 20;
const MAX_FRAME_BYTES: u64 = 64 * 1024 * 1024;
const MANIFEST_NAME: &str = "MANIFEST.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentDescriptor {
    pub id: u64,
    pub first_commit_seq: u64,
    pub last_commit_seq: u64,
    pub bytes: u64,
    pub digest: Digest,
    pub previous_digest: Option<Digest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalManifest {
    pub format_version: u16,
    pub generation: u64,
    pub sealed: Vec<SegmentDescriptor>,
    pub current_segment_id: u64,
    pub current_first_commit_seq: u64,
    pub durable_head: u64,
}

#[derive(Debug, Clone)]
pub struct RecoveredFrame {
    pub segment_id: u64,
    pub offset: u64,
    pub payload: Vec<u8>,
}

#[derive(Debug)]
pub struct SegmentedWal {
    directory: PathBuf,
    file: File,
    manifest: WalManifest,
    valid_len: u64,
    max_segment_bytes: u64,
    last_seq: u64,
}

impl SegmentedWal {
    pub fn open(
        database_dir: &Path,
        max_segment_bytes: u64,
    ) -> Result<(Self, Vec<RecoveredFrame>)> {
        if max_segment_bytes < 1024 {
            return Err(StableError::new(
                "INVALID_CONFIG",
                "WAL segment target must be at least 1024 bytes",
            ));
        }
        let directory = database_dir.join("wal");
        fs::create_dir_all(&directory).map_err(io_error)?;
        let manifest_path = directory.join(MANIFEST_NAME);
        let manifest = if manifest_path.exists() {
            serde_json::from_slice(&fs::read(&manifest_path).map_err(io_error)?)
                .map_err(json_error)?
        } else {
            let manifest = WalManifest {
                format_version: 1,
                generation: 1,
                sealed: Vec::new(),
                current_segment_id: 1,
                current_first_commit_seq: 1,
                durable_head: 0,
            };
            publish_manifest(&directory, &manifest)?;
            manifest
        };
        if manifest.format_version != VERSION {
            return Err(StableError::new(
                "INCOMPATIBLE_FORMAT",
                format!(
                    "unsupported WAL manifest version {}",
                    manifest.format_version
                ),
            ));
        }
        verify_chain(&directory, &manifest.sealed)?;
        let mut frames = Vec::new();
        for segment in &manifest.sealed {
            let mut file = OpenOptions::new()
                .read(true)
                .open(segment_path(&directory, segment.id))
                .map_err(io_error)?;
            let (mut recovered, valid_len) = recover_frames(&mut file, segment.id, false)?;
            if valid_len != segment.bytes {
                return Err(StableError::new(
                    "WAL_CORRUPT",
                    format!("sealed WAL segment {} length mismatch", segment.id),
                ));
            }
            frames.append(&mut recovered);
        }
        let current_path = segment_path(&directory, manifest.current_segment_id);
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&current_path)
            .map_err(io_error)?;
        let (mut current_frames, valid_len) =
            recover_frames(&mut file, manifest.current_segment_id, true)?;
        if file.metadata().map_err(io_error)?.len() > valid_len {
            file.set_len(valid_len).map_err(io_error)?;
            file.sync_data().map_err(io_error)?;
        }
        file.seek(SeekFrom::End(0)).map_err(io_error)?;
        frames.append(&mut current_frames);
        let last_seq = manifest.durable_head;
        Ok((
            Self {
                directory,
                file,
                manifest,
                valid_len,
                max_segment_bytes,
                last_seq,
            },
            frames,
        ))
    }

    pub fn set_recovered_head(&mut self, commit_seq: u64) -> Result<()> {
        if commit_seq < self.manifest.durable_head {
            return Err(StableError::new(
                "WAL_CORRUPT",
                "recovered head is behind manifest durable head",
            ));
        }
        self.last_seq = commit_seq;
        Ok(())
    }

    pub fn append(&mut self, commit_seq: u64, payload: &[u8]) -> Result<()> {
        if commit_seq != self.last_seq + 1 {
            return Err(StableError::new(
                "COMMIT_SEQUENCE_GAP",
                format!("expected {}, got {commit_seq}", self.last_seq + 1),
            ));
        }
        if payload.len() as u64 > MAX_FRAME_BYTES {
            return Err(StableError::new(
                "FRAME_TOO_LARGE",
                "WAL frame exceeds 64 MiB",
            ));
        }
        let mut header = Vec::with_capacity(HEADER_LEN);
        header.extend_from_slice(&MAGIC);
        header.extend_from_slice(&VERSION.to_le_bytes());
        header.extend_from_slice(&0_u16.to_le_bytes());
        header.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        header.extend_from_slice(&cognivium_common::checksum::hash(payload).to_le_bytes());
        self.file.write_all(&header).map_err(io_error)?;
        self.file.write_all(payload).map_err(io_error)?;
        self.file.write_all(&MARKER).map_err(io_error)?;
        self.file.sync_data().map_err(io_error)?;
        self.valid_len += (header.len() + payload.len() + MARKER.len()) as u64;
        self.last_seq = commit_seq;
        if self.valid_len >= self.max_segment_bytes {
            self.rotate()?;
        }
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.file.sync_data().map_err(io_error)
    }

    pub fn manifest(&self) -> &WalManifest {
        &self.manifest
    }

    pub fn current_path(&self) -> PathBuf {
        segment_path(&self.directory, self.manifest.current_segment_id)
    }

    fn rotate(&mut self) -> Result<()> {
        self.file.sync_all().map_err(io_error)?;
        let path = self.current_path();
        let bytes = fs::read(&path).map_err(io_error)?;
        let previous_digest = self.manifest.sealed.last().map(|item| item.digest.clone());
        self.manifest.sealed.push(SegmentDescriptor {
            id: self.manifest.current_segment_id,
            first_commit_seq: self.manifest.current_first_commit_seq,
            last_commit_seq: self.last_seq,
            bytes: self.valid_len,
            digest: Digest::blake3(&bytes),
            previous_digest,
        });
        self.manifest.current_segment_id += 1;
        self.manifest.current_first_commit_seq = self.last_seq + 1;
        self.manifest.durable_head = self.last_seq;
        self.manifest.generation += 1;
        let next_path = self.current_path();
        self.file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&next_path)
            .map_err(io_error)?;
        self.file.sync_all().map_err(io_error)?;
        sync_directory(&self.directory)?;
        publish_manifest(&self.directory, &self.manifest)?;
        self.valid_len = 0;
        Ok(())
    }
}

pub fn verify(database_dir: &Path) -> Result<Vec<RecoveredFrame>> {
    let (wal, frames) = SegmentedWal::open(database_dir, u64::MAX)?;
    wal.sync()?;
    Ok(frames)
}

fn recover_frames(
    file: &mut File,
    segment_id: u64,
    allow_tail: bool,
) -> Result<(Vec<RecoveredFrame>, u64)> {
    file.seek(SeekFrom::Start(0)).map_err(io_error)?;
    let file_len = file.metadata().map_err(io_error)?.len();
    let mut frames = Vec::new();
    let mut offset = 0_u64;
    while offset < file_len {
        let remaining = file_len - offset;
        if remaining < HEADER_LEN as u64 {
            if allow_tail {
                break;
            }
            return Err(corruption(segment_id, offset, "incomplete header"));
        }
        let mut header = [0_u8; HEADER_LEN];
        file.read_exact(&mut header).map_err(io_error)?;
        if header[0..4] != MAGIC {
            return Err(corruption(segment_id, offset, "invalid magic"));
        }
        let version = u16::from_le_bytes([header[4], header[5]]);
        if version != VERSION {
            return Err(corruption(segment_id, offset, "unsupported frame version"));
        }
        let length = u64::from_le_bytes(header[8..16].try_into().expect("fixed slice"));
        let checksum = u32::from_le_bytes(header[16..20].try_into().expect("fixed slice"));
        if length > MAX_FRAME_BYTES {
            return Err(corruption(segment_id, offset, "frame exceeds limit"));
        }
        let frame_len = HEADER_LEN as u64 + length + MARKER.len() as u64;
        if remaining < frame_len {
            if allow_tail {
                break;
            }
            return Err(corruption(segment_id, offset, "incomplete frame"));
        }
        let length = usize::try_from(length)
            .map_err(|_| corruption(segment_id, offset, "length overflow"))?;
        let mut payload = vec![0_u8; length];
        file.read_exact(&mut payload).map_err(io_error)?;
        let mut marker = [0_u8; MARKER.len()];
        file.read_exact(&mut marker).map_err(io_error)?;
        if marker != MARKER {
            return Err(corruption(segment_id, offset, "missing commit marker"));
        }
        if cognivium_common::checksum::hash(&payload) != checksum {
            return Err(corruption(segment_id, offset, "checksum mismatch"));
        }
        frames.push(RecoveredFrame {
            segment_id,
            offset,
            payload,
        });
        offset += frame_len;
    }
    Ok((frames, offset))
}

fn verify_chain(directory: &Path, segments: &[SegmentDescriptor]) -> Result<()> {
    let mut previous: Option<Digest> = None;
    for segment in segments {
        if segment.previous_digest != previous {
            return Err(StableError::new(
                "WAL_CORRUPT",
                "segment hash chain mismatch",
            ));
        }
        let bytes = fs::read(segment_path(directory, segment.id)).map_err(io_error)?;
        if bytes.len() as u64 != segment.bytes || Digest::blake3(&bytes) != segment.digest {
            return Err(StableError::new(
                "WAL_CORRUPT",
                format!("segment {} digest mismatch", segment.id),
            ));
        }
        previous = Some(segment.digest.clone());
    }
    Ok(())
}

fn publish_manifest(directory: &Path, manifest: &WalManifest) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(manifest).map_err(json_error)?;
    let temporary = directory.join("MANIFEST.json.tmp");
    let final_path = directory.join(MANIFEST_NAME);
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)
        .map_err(io_error)?;
    file.write_all(&bytes).map_err(io_error)?;
    file.sync_all().map_err(io_error)?;
    fs::rename(temporary, final_path).map_err(io_error)?;
    sync_directory(directory)
}

fn sync_directory(path: &Path) -> Result<()> {
    OpenOptions::new()
        .read(true)
        .open(path)
        .map_err(io_error)?
        .sync_all()
        .map_err(io_error)
}

fn segment_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("WAL-{id:06}.log"))
}

fn corruption(segment: u64, offset: u64, reason: &str) -> StableError {
    StableError::new(
        "WAL_CORRUPT",
        format!("segment {segment} byte {offset}: {reason}"),
    )
}

fn io_error(error: std::io::Error) -> StableError {
    StableError::new("IO_ERROR", error.to_string())
}

fn json_error(error: serde_json::Error) -> StableError {
    StableError::new("MANIFEST_INVALID", error.to_string())
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;

    #[test]
    fn rotates_recovers_and_verifies_hash_chain() {
        let directory = tempfile::tempdir().unwrap();
        let (mut wal, frames) = SegmentedWal::open(directory.path(), 1024).unwrap();
        assert!(frames.is_empty());
        for seq in 1..=20 {
            wal.append(seq, &[seq as u8; 100]).unwrap();
        }
        assert!(!wal.manifest().sealed.is_empty());
        drop(wal);
        let frames = verify(directory.path()).unwrap();
        assert_eq!(frames.len(), 20);
    }

    #[test]
    fn truncates_only_current_tail_and_rejects_sealed_corruption() {
        let directory = tempfile::tempdir().unwrap();
        let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
        for seq in 1..=20 {
            wal.append(seq, &[1; 100]).unwrap();
        }
        let sealed = segment_path(&directory.path().join("wal"), 1);
        drop(wal);
        let mut file = OpenOptions::new().append(true).open(&sealed).unwrap();
        file.write_all(b"x").unwrap();
        file.sync_all().unwrap();
        assert!(verify(directory.path()).is_err());
    }
}
