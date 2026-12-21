use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::*;
use cognivium_common::{Digest, SharedMemoryBudget};

mod read;
mod resident;
mod support;
mod window;
mod wire;
use support::*;

fn u32_at(bytes: &[u8], at: usize) -> usize {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize
}
fn u64_at(bytes: &[u8], at: usize) -> usize {
    usize::try_from(u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())).unwrap()
}

fn encode(
    values: Vec<PhysicalRow>,
    limits: ColumnarLimits,
    typed: bool,
    prefix: usize,
) -> (Vec<u8>, MetadataTailEncodeStats, Vec<u8>) {
    let codecs = codecs(typed);
    let memory = SharedMemoryBudget::new(maximum_encode_memory_bytes(&limits).unwrap());
    let state = Arc::new(SpoolState::default());
    let mut new = MetadataTailEncoder::with_sink_at_and_codecs_and_memory(
        Cursor::new(vec![0xa5; prefix]),
        FixtureSpool::empty(&state),
        prefix as u64,
        limits.clone(),
        codecs.clone(),
        EncodeMemoryPool::new(&memory),
    )
    .unwrap();
    let mut old =
        SortedSegmentEncoder::with_sink_and_codecs(Cursor::new(Vec::new()), limits, codecs)
            .unwrap();
    for row in values {
        new.push(row.clone()).unwrap();
        old.push(row).unwrap();
    }
    let (new, stats) = new.finish_into().unwrap();
    let (old, _) = old.finish_into().unwrap();
    assert_eq!(memory.usage().used, 0);
    assert_eq!(state.owner_drops.load(Ordering::Relaxed), 1);
    assert_eq!(state.reader_drops.load(Ordering::Relaxed), 1);
    (new.into_inner(), stats, old.into_inner())
}

fn audit(bytes: &[u8], stats: &MetadataTailEncodeStats, old: &[u8], typed: bool) {
    assert_eq!(&bytes[..8], b"CVCLSG04");
    assert_eq!(&bytes[8..12], &[4, 0, 0, 0]);
    assert_eq!(u64_at(bytes, 12), 1);
    assert_eq!(u32_at(bytes, 20), stats.segment.groups);
    assert_eq!(u64_at(bytes, 24), stats.segment.rows);
    assert_eq!(&bytes[32..48], &old[32..48]);
    assert_eq!(
        u32_at(bytes, 56),
        cognivium_common::checksum::hash(&bytes[..56]) as usize
    );
    assert_eq!(&bytes[60..64], &[0; 4]);
    let at = u64_at(bytes, 48);
    let old_end = u64_at(old, 48);
    assert_eq!(at, old_end);
    assert_eq!(&bytes[64..at], &old[64..old_end]);
    let end = bytes.len() - 128;
    let footer = &bytes[end..];
    assert_eq!(&footer[..8], b"CVCLFT04");
    assert_eq!(u64_at(footer, 8), at);
    assert_eq!(u64_at(footer, 16), end - at);
    assert_eq!(u64_at(footer, 24), bytes.len());
    assert_eq!(&footer[32..64], blake3::hash(&bytes[..end]).as_bytes());
    assert_eq!(&footer[96..120], &[0; 24]);
    assert_eq!(&footer[124..], &[0; 4]);
    let crc = cognivium_common::checksum::hash(&[&footer[..120], &footer[124..]].concat());
    assert_eq!(u32_at(footer, 120), crc as usize);
    let mut root = Vec::new();
    root.extend_from_slice(b"CogniviumDB columnar metadata tail v4\0");
    root.extend_from_slice(&bytes[..64]);
    root.extend_from_slice(&bytes[at..end]);
    assert_eq!(&footer[64..96], blake3::hash(&root).as_bytes());
    assert_eq!(stats.metadata.root, Digest::blake3(&root));
    assert_eq!(stats.metadata.metadata_bytes as usize, end - at);
    assert_eq!(stats.segment.encoded_bytes, bytes.len());
    assert_eq!(stats.segment.digest, Digest::blake3(bytes));
    assert_eq!(stats.segment.crc32, cognivium_common::checksum::hash(bytes));
    let metadata = &bytes[at..end];
    assert_eq!(&metadata[..8], b"CVCLMD04");
    assert_eq!(&metadata[8..12], &[4, 0, 0, 0]);
    assert_eq!(u32_at(metadata, 12), stats.segment.groups);
    assert_eq!(u64_at(metadata, 16), metadata.len() - 32);
    assert_eq!(&metadata[24..28], &[0; 4]);
    assert_eq!(
        u32_at(metadata, 28),
        cognivium_common::checksum::hash(&metadata[..28]) as usize
    );
    let mut cursor = 32;
    let mut data = 64;
    let mut first = 0;
    let mut typed_columns = 0;
    for _ in 0..stats.segment.groups {
        let record = &metadata[cursor..];
        let length = u64_at(record, 8);
        let prefix = u32_at(record, 32);
        let member = u64_at(record, 40);
        let member_bytes = u64_at(record, 48);
        let record_bytes = u64_at(record, 56);
        let block = &bytes[data..data + length];
        assert_eq!(u64_at(record, 0), data);
        assert_eq!(u64_at(record, 16), first);
        assert_eq!(u32_at(record, 24), u32_at(block, 20));
        assert_eq!(u32_at(record, 28), u32_at(block, length - 8));
        assert_eq!(prefix, u32_at(block, 60));
        assert_eq!(record_bytes, 64 + prefix + member_bytes + 56);
        assert_eq!(&record[64..64 + prefix], &block[..prefix]);
        assert_eq!(
            &record[64 + prefix..64 + prefix + member_bytes],
            &block[member..member + member_bytes]
        );
        assert_eq!(
            &record[record_bytes - 56..record_bytes],
            &block[length - 56..]
        );
        assert_eq!(u32_at(record, 36), usize::from(member_bytes != 0));
        if member_bytes != 0 {
            assert!(member >= prefix && member + member_bytes <= length - 56);
        } else {
            assert_eq!(member, 0);
        }
        let columns = u32_at(block, 24);
        for column in 0..columns {
            let pos = 64 + column * 48;
            let id = u16::from_le_bytes(block[pos..pos + 2].try_into().unwrap());
            if id == 11 || id == 12 {
                typed_columns += 1;
                let location = u64_at(block, pos + 8);
                assert!(location >= prefix);
            }
        }
        cursor += record_bytes;
        data += length;
        first += u32_at(record, 24);
    }
    assert_eq!(cursor, metadata.len());
    assert_eq!(data, at);
    assert_eq!(first, stats.segment.rows);
    if typed && first != 0 {
        assert!(typed_columns > 0);
        assert!(stats.segment.typed_projection_encoded_bytes > 0);
    }
}

#[test]
fn encoded_limits_write_only_completed_groups_to_the_tail() {
    let bounded = ColumnarLimits {
        row_group_rows: 4,
        max_row_group_bytes: 4300,
        payload_compression: PayloadCompression::Raw,
        ..limits()
    };
    let values = rows(7, 1000);
    // The last three rows also exceed the limit with typed data.
    let reference = ColumnarLimits {
        payload_compression: PayloadCompression::Raw,
        ..limits()
    };
    let (_, reference_stats, reference_bytes) = encode(values[4..].to_vec(), reference, true, 0);
    assert_eq!(reference_stats.segment.groups, 1);
    assert!(u64_at(&reference_bytes, 64 + 48) > bounded.max_row_group_bytes);
    let (file, stats, old) = encode(values.clone(), bounded.clone(), true, 17);
    assert_eq!(stats.segment.groups, 4);
    let mut start = 64;
    for count in [2, 2, 1, 2] {
        let length = u64_at(&old, start + 48);
        assert!(length <= bounded.max_row_group_bytes);
        assert_eq!(u32_at(&old, start + 20), count);
        start += length;
    }
    audit(&file[17..], &stats, &old, true);
    assert_eq!(
        SegmentReader::open(old, bounded)
            .unwrap()
            .all_rows()
            .unwrap(),
        values
    );
}

#[test]
fn native_tail_writer_matches_legacy_group_bytes_and_independent_wire_oracle() {
    for compression in [
        PayloadCompression::Raw,
        PayloadCompression::AdaptiveZstdLevel1,
    ] {
        for count in [0, 1, 7, 33] {
            for membership in [false, true] {
                let mut limits = limits();
                limits.payload_compression = compression;
                if membership {
                    limits.point_filter = PointFilterPolicy::blocked_bloom12();
                }
                for prefix in [0, 17] {
                    let values = rows(count, 1024);
                    let (file, stats, old) = encode(values.clone(), limits.clone(), false, prefix);
                    assert_eq!(&file[..prefix], vec![0xa5; prefix]);
                    audit(&file[prefix..], &stats, &old, false);
                    assert_eq!(
                        SegmentReader::open(old, limits.clone())
                            .unwrap()
                            .all_rows()
                            .unwrap(),
                        values
                    );
                }
            }
        }
    }
}

#[test]
fn native_tail_writer_preserves_typed_data_and_complete_optional_membership_metadata() {
    let mut limits = limits();
    limits.point_filter = PointFilterPolicy::blocked_bloom12();
    let (file, stats, old) = encode(rows(17, 31), limits, true, 0);
    audit(&file, &stats, &old, true);
    assert!(stats.segment.filter_encoded_bytes > 0);
}

#[test]
fn native_tail_writer_copies_large_spool_with_bounded_fragmented_read_requests() {
    let mut limits = limits();
    limits.row_group_rows = 1;
    let state = Arc::new(SpoolState::default());
    let mut writer = MetadataTailEncoder::with_sink(
        Cursor::new(Vec::new()),
        FixtureSpool::empty(&state),
        limits,
    )
    .unwrap();
    for row in rows(512, 16) {
        writer.push(row).unwrap();
    }
    let (bytes, stats) = writer.finish_into().unwrap();
    assert!(stats.metadata.metadata_bytes > 2 * 128 * 1024);
    assert!(state.max_read.load(Ordering::Relaxed) <= 128 * 1024);
    assert_eq!(stats.segment.digest, Digest::blake3(bytes.get_ref()));
    assert_eq!(state.reader_drops.load(Ordering::Relaxed), 1);
}

#[test]
fn native_tail_writer_enforces_exact_and_one_short_segment_limit_before_group_output() {
    let values = rows(1, 1024);
    let limits = limits();
    let (_, stats, _) = encode(values.clone(), limits.clone(), false, 0);
    for short in [false, true] {
        let mut config = limits.clone();
        config.max_segment_bytes = stats.segment.encoded_bytes - usize::from(short);
        config.max_row_group_bytes = config.max_row_group_bytes.min(config.max_segment_bytes);
        let state = Arc::new(SpoolState::default());
        let sink_state = SinkState::new();
        let mut writer = MetadataTailEncoder::with_sink(
            FixtureSink::new(&sink_state),
            FixtureSpool::empty(&state),
            config,
        )
        .unwrap();
        writer.push(values[0].clone()).unwrap();
        let result = writer.finish_into();
        if short {
            assert_eq!(result.unwrap_err().code, "COLUMNAR_LIMIT");
            assert_eq!(state.appends.load(Ordering::Relaxed), 0);
            assert_eq!(sink_state.bytes.load(Ordering::Relaxed), 64);
        } else {
            assert_eq!(
                result.unwrap().1.segment.encoded_bytes,
                stats.segment.encoded_bytes
            );
        }
    }
}

#[test]
fn native_tail_writer_rejects_nonempty_spool_and_short_parent_before_sink_io() {
    let state = Arc::new(SpoolState::default());
    let sink = SinkState::new();
    let spool = Box::new(FixtureSpool {
        bytes: Some(vec![7]),
        state: state.clone(),
    });
    assert_eq!(
        MetadataTailEncoder::with_sink(FixtureSink::new(&sink), spool, limits())
            .unwrap_err()
            .code,
        "COLUMNAR_LIMIT"
    );
    assert_eq!(sink.bytes.load(Ordering::Relaxed), 0);
    assert_eq!(state.appends.load(Ordering::Relaxed), 0);
    let memory = SharedMemoryBudget::new(1);
    let state = Arc::new(SpoolState::default());
    let sink = SinkState::new();
    assert!(
        MetadataTailEncoder::with_sink_at_and_codecs_and_memory(
            FixtureSink::new(&sink),
            FixtureSpool::empty(&state),
            0,
            limits(),
            codecs(false),
            EncodeMemoryPool::new(&memory)
        )
        .is_err()
    );
    assert_eq!(memory.usage().used, 0);
    assert_eq!(sink.bytes.load(Ordering::Relaxed), 0);
    assert_eq!(state.owner_drops.load(Ordering::Relaxed), 1);
}

#[test]
fn native_tail_writer_refuses_failed_short_extra_and_shifted_spool_readback() {
    for mode in [2, 3, 4, 6, 7] {
        let state = Arc::new(SpoolState::default());
        state.mode.store(mode, Ordering::Relaxed);
        let memory = SharedMemoryBudget::new(maximum_encode_memory_bytes(&limits()).unwrap());
        let mut writer = MetadataTailEncoder::with_sink_at_and_codecs_and_memory(
            Cursor::new(Vec::new()),
            FixtureSpool::empty(&state),
            0,
            limits(),
            codecs(false),
            EncodeMemoryPool::new(&memory),
        )
        .unwrap();
        writer.push(rows(1, 1024).remove(0)).unwrap();
        assert!(writer.finish_into().is_err());
        assert_eq!(memory.usage().used, 0);
        assert_eq!(state.owner_drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            state.reader_drops.load(Ordering::Relaxed),
            usize::from(mode != 2)
        );
    }
}

#[test]
fn native_tail_writer_group_failure_stays_closed_and_releases_all_original_owners() {
    for spool_failure in [false, true] {
        let mut limits = limits();
        limits.row_group_rows = 1;
        let memory = SharedMemoryBudget::new(maximum_encode_memory_bytes(&limits).unwrap());
        let state = Arc::new(SpoolState::default());
        let sink = SinkState::new();
        let mut writer = MetadataTailEncoder::with_sink_at_and_codecs_and_memory(
            FixtureSink::new(&sink),
            FixtureSpool::empty(&state),
            0,
            limits,
            codecs(false),
            EncodeMemoryPool::new(&memory),
        )
        .unwrap();
        if spool_failure {
            state.mode.store(1, Ordering::Relaxed);
        } else {
            sink.fail_write.store(true, Ordering::Relaxed);
        }
        let mut failed = false;
        for row in rows(2, 31) {
            if writer.push(row).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed);
        assert!(writer.push(rows(1, 1).remove(0)).is_err());
        assert!(writer.finish_into().is_err());
        assert_eq!(memory.usage().used, 0);
        assert_eq!(state.owner_drops.load(Ordering::Relaxed), 1);
        assert_eq!(sink.drops.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn native_tail_writer_finish_read_failure_releases_original_spool_without_readback() {
    let memory = SharedMemoryBudget::new(maximum_encode_memory_bytes(&limits()).unwrap());
    let state = Arc::new(SpoolState::default());
    let sink = SinkState::new();
    let mut writer = MetadataTailEncoder::with_sink_at_and_codecs_and_memory(
        FixtureSink::new(&sink),
        FixtureSpool::empty(&state),
        0,
        limits(),
        codecs(false),
        EncodeMemoryPool::new(&memory),
    )
    .unwrap();
    writer.push(rows(1, 31).remove(0)).unwrap();
    sink.fail_read.store(true, Ordering::Relaxed);
    assert_eq!(writer.finish_into().unwrap_err().code, "IO_ERROR");
    assert_eq!(memory.usage().used, 0);
    assert_eq!(state.owner_drops.load(Ordering::Relaxed), 1);
    assert_eq!(state.finishes.load(Ordering::Relaxed), 0);
}
