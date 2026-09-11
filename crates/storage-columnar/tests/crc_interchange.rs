//! Separate processes prove global policy changes preserve every file byte.
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::process::Command;

use cognivium_common::checksum;
use cognivium_storage_columnar::{
    ColumnarLimits, PayloadCompression, PhysicalRow, RowOperation, SegmentReader,
    SortedSegmentEncoder,
};
use cognivium_types::{CommitSeq, ResourceId};

#[test]
fn crc_file_probe() {
    let Ok(mode) = std::env::var("COGNIVIUM_TEST_CRC_MODE") else {
        return;
    };
    let output = std::env::var("COGNIVIUM_TEST_CRC_OUTPUT").unwrap();
    checksum::configure(mode.parse().unwrap()).unwrap();
    let rows: Vec<_> = (0..9)
        .map(|index| PhysicalRow {
            resource_id: ResourceId::parse(format!("row-{index}")).unwrap(),
            commit_seq: CommitSeq(index + 1),
            type_url: "crc.fixture".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: (0..32770)
                .map(|offset| ((index + offset) % 64) as u8)
                .collect(),
        })
        .collect();
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
        PayloadCompression::AdaptiveLz4Fast,
    ] {
        let config = ColumnarLimits {
            row_group_rows: 3,
            payload_compression: compression,
            max_cached_row_group_bytes: 1,
            ..ColumnarLimits::default()
        };
        let mut builder = SortedSegmentEncoder::new(config.clone()).unwrap();
        for row in &rows {
            builder.push(row.clone()).unwrap();
        }
        let (bytes, stats) = builder.finish().unwrap();
        assert_eq!(checksum::hash(&bytes), stats.crc32);
        let reader = SegmentReader::open(bytes.clone(), config.clone()).unwrap();
        reader.verify().unwrap();
        assert_eq!(reader.all_rows().unwrap(), rows);
        let mut cursor = reader.lazy_cursor();
        for expected in &rows {
            assert_eq!(
                cursor.next_row().unwrap().unwrap().materialize().unwrap(),
                *expected
            );
        }
        assert!(cursor.next_row().unwrap().is_none());
        let name = format!("{output}/{mode}-{compression:?}.bin");
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(name)
            .unwrap();
        file.write_all(&bytes).unwrap();
        file.sync_all().unwrap();
        if mode == "portable" {
            let peer = fs::read(format!("{output}/auto-{compression:?}.bin")).unwrap();
            assert_eq!(bytes, peer);
            assert_eq!(
                SegmentReader::open(peer, config)
                    .unwrap()
                    .all_rows()
                    .unwrap(),
                rows
            );
        }
    }
}

#[test]
fn auto_and_portable_produce_identical_raw_and_compressed_files() {
    let directory = tempfile::tempdir().unwrap();
    for mode in ["auto", "portable"] {
        let output = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "crc_file_probe", "--nocapture"])
            .env("COGNIVIUM_TEST_CRC_MODE", mode)
            .env("COGNIVIUM_TEST_CRC_OUTPUT", directory.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{mode}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
