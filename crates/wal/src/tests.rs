use super::*;
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    io::Write,
    path::Path,
};

mod fault_matrix;
mod frame_oracle;
mod frame_performance;
mod legacy;
mod retention;
mod streaming;
mod validation;

fn config() -> WalConfig {
    WalConfig {
        segment_bytes: 1024,
        ..Default::default()
    }
}

fn bytes(directory: &Path) -> BTreeMap<String, Vec<u8>> {
    fs::read_dir(directory.join("wal"))
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                fs::read(entry.path()).unwrap(),
            )
        })
        .collect()
}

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
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    wal.append(21, b"direct reopen requires no manual head override")
        .unwrap();
    assert_eq!(wal.head(), 21);
}

#[test]
fn truncates_only_current_tail_and_rejects_sealed_corruption() {
    let directory = tempfile::tempdir().unwrap();
    let (mut wal, _) = SegmentedWal::open(directory.path(), 1024).unwrap();
    for seq in 1..=20 {
        wal.append(seq, &[1; 100]).unwrap();
    }
    let current = wal.current_path();
    let sealed = files::segment_path(&directory.path().join("wal"), 1);
    drop(wal);
    let mut file = OpenOptions::new().append(true).open(&current).unwrap();
    file.write_all(b"incomplete").unwrap();
    file.sync_all().unwrap();
    let before = fs::read(&current).unwrap();
    assert_eq!(verify(directory.path()).unwrap().len(), 20);
    assert_eq!(
        fs::read(&current).unwrap(),
        before,
        "verify must not repair"
    );
    drop(SegmentedWal::open(directory.path(), 1024).unwrap());
    assert_eq!(
        fs::metadata(&current).unwrap().len() + 10,
        before.len() as u64
    );
    let mut file = OpenOptions::new().append(true).open(&sealed).unwrap();
    file.write_all(b"x").unwrap();
    file.sync_all().unwrap();
    assert!(verify(directory.path()).is_err());
}
