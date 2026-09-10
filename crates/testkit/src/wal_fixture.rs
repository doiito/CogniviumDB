//! Independent, deliberately scalar format oracle. Never calls a production WAL encoder.
use serde_json::json;
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::Path,
};

pub fn crc32_ieee(bytes: &[u8]) -> u32 {
    let mut crc = !0_u32;
    for byte in bytes {
        crc ^= u32::from(*byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0xedb8_8320 & 0_u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}

pub fn legacy_frame(payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(28 + payload.len());
    bytes.extend_from_slice(b"CGWL\x01\0\0\0");
    bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&crc32_ieee(payload).to_le_bytes());
    bytes.extend_from_slice(payload);
    bytes.extend_from_slice(b"COMMIT!!");
    bytes
}

pub fn v2_frame(sequence: u64, payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(40 + payload.len());
    bytes.extend_from_slice(b"CGWL\x02\0\0\0");
    bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&crc32_ieee(payload).to_le_bytes());
    bytes.extend_from_slice(&sequence.to_le_bytes());
    bytes.extend_from_slice(&crc32_ieee(&bytes).to_le_bytes());
    bytes.extend_from_slice(payload);
    bytes.extend_from_slice(b"COMMIT!!");
    bytes
}

fn write_new(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = OpenOptions::new().create_new(true).write(true).open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

/// One frame per sealed segment; zero or more frames in current. Missing version fields
/// intentionally reproduce the original Manifest v1, not a new encoder's default fields.
/// Creates only a fresh WAL namespace, and syncs its files and parent directories.
pub fn legacy_database(directory: &Path, sealed: &[&[u8]], current: &[&[u8]]) -> io::Result<()> {
    fs::create_dir_all(directory)?;
    let wal = directory.join("wal");
    fs::create_dir(&wal)?;
    let mut descriptors = Vec::new();
    let mut previous = serde_json::Value::Null;
    for (index, payload) in sealed.iter().enumerate() {
        let id = index as u64 + 1;
        let bytes = legacy_frame(payload);
        let digest =
            json!({"algorithm":"blake3", "value":blake3::hash(&bytes).to_hex().to_string()});
        write_new(&wal.join(format!("WAL-{id:06}.log")), &bytes)?;
        descriptors.push(json!({"id":id, "first_commit_seq":id, "last_commit_seq":id,
            "bytes":bytes.len(), "digest":digest, "previous_digest":previous}));
        previous = digest;
    }
    let id = sealed.len() as u64 + 1;
    let bytes: Vec<_> = current
        .iter()
        .flat_map(|payload| legacy_frame(payload))
        .collect();
    write_new(&wal.join(format!("WAL-{id:06}.log")), &bytes)?;
    write_new(
        &wal.join("MANIFEST.json"),
        &serde_json::to_vec_pretty(&json!({
            "format_version":1, "generation":id, "sealed":descriptors,
            "current_segment_id":id, "current_first_commit_seq":id, "durable_head":id-1
        }))?,
    )?;
    File::open(wal)?.sync_all()?;
    File::open(directory)?.sync_all()
}
