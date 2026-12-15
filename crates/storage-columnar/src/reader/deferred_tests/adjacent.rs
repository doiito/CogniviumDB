use super::*;
use crate::PointFilterPolicy;

fn fixture(
    groups: usize,
    minor: u16,
    compression: PayloadCompression,
    filter: bool,
) -> (Vec<u8>, SegmentReader, Vec<PhysicalRow>, ColumnarLimits) {
    let mut configured = limits(compression);
    if filter {
        configured.point_filter = PointFilterPolicy::blocked_bloom12();
    }
    let values = rows(groups * configured.row_group_rows, 8 * 1024);
    let current = SegmentReader::build_sorted(values.clone(), configured.clone())
        .unwrap()
        .0;
    let bytes = if minor == 0 {
        crate::format_v3::downgrade_to_minor0_fixture(current).unwrap()
    } else {
        current
    };
    let full = SegmentReader::open(bytes.clone(), configured.clone()).unwrap();
    (bytes, full, values, configured)
}

fn expected_open_bytes(bytes: &[u8], reader: &SegmentReader, minor: u16) -> u64 {
    // Exact legacy read set: magic + file header/footer/directory; then every
    // metadata prefix, footer, optional membership and minor0's repeated page header.
    let mut count = 8 + 64 + 60 + 16 + 32 * reader.groups.len();
    for group in reader.groups.iter() {
        let GroupStorage::V3(layout) = &group.storage else {
            panic!("v3 fixture");
        };
        let payload = &layout.columns[8];
        let page_directory = u64::from_le_bytes(
            bytes[payload.range.start + 24..payload.range.start + 32]
                .try_into()
                .unwrap(),
        ) as usize;
        count += payload.range.start - group.offset + page_directory + 56;
        if minor == 0 {
            count += 32;
        }
        if let Some(membership) = layout.columns.get(9) {
            count += membership.range.len();
        }
    }
    count as u64
}

#[test]
fn adjacent_boundaries_reduce_calls_without_payload_overread() {
    for minor in [0, 1] {
        for compression in [
            PayloadCompression::Raw,
            PayloadCompression::AdaptiveLz4Fast,
            PayloadCompression::AdaptiveZstdLevel1,
        ] {
            for filter in [false, true] {
                for groups in [0usize, 1, 17] {
                    let (bytes, full, values, configured) =
                        fixture(groups, minor, compression, filter);
                    let source = Arc::new(CountingSource::new(bytes.clone()));
                    let reader = open_deferred(
                        source.clone(),
                        bytes.len(),
                        configured,
                        expected(&bytes, values.len()),
                    )
                    .unwrap();
                    let opening = source.reads();
                    let per_group = if minor == 0 { 6 } else { 3 } + usize::from(filter);
                    assert_eq!(
                        opening.len(),
                        4 + per_group * groups - groups.saturating_sub(1),
                        "minor={minor} groups={groups} filter={filter}"
                    );
                    assert_eq!(
                        source.usage().read_bytes,
                        expected_open_bytes(&bytes, &full, minor)
                    );
                    for (index, group) in full.groups.iter().enumerate() {
                        let footer = (group.offset + group.length - 56) as u64;
                        assert!(
                            opening.contains(&(footer, if index + 1 < groups { 120 } else { 56 }))
                        );
                        if index != 0 {
                            assert!(!opening.contains(&(group.offset as u64, 64)));
                        }
                        let GroupStorage::V3(layout) = &group.storage else {
                            unreachable!()
                        };
                        for page in layout.payload_pages.iter() {
                            assert!(
                                opening.iter().all(|(offset, len)| {
                                    let end = *offset + *len as u64;
                                    end <= page.physical_range.start as u64
                                        || *offset >= page.physical_range.end as u64
                                }),
                                "payload body must remain unread"
                            );
                        }
                    }
                    assert_eq!(reader.resource_range(), full.resource_range());
                    assert_eq!(reader.all_rows().unwrap(), values);
                    reader.verify().unwrap();
                }
            }
        }
    }
}

#[test]
fn adjacent_reads_stay_inside_nonzero_region() {
    let (bytes, full, values, configured) = fixture(3, 1, PayloadCompression::Raw, true);
    let prefix = 77u64;
    let end = prefix + bytes.len() as u64;
    let mut padded = vec![0x5a; prefix as usize];
    padded.extend_from_slice(&bytes);
    padded.extend_from_slice(&[0x5a; 127]);
    let source = Arc::new(CountingSource::new(padded));
    let reader = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
        source.clone(),
        prefix..end,
        configured.clone(),
        RowGroupCachePool::from_limits(&configured).unwrap(),
        Arc::new(ColumnCodecRegistry::with_builtins()),
        expected(&bytes, values.len()),
    )
    .unwrap();
    let opening = source.reads();
    assert!(
        opening
            .iter()
            .all(|(offset, len)| *offset >= prefix && *offset + *len as u64 <= end)
    );
    assert!(opening.contains(&(
        prefix + (full.groups[0].offset + full.groups[0].length - 56) as u64,
        120
    )));
    assert_eq!(reader.all_rows().unwrap(), values);
}

#[derive(Debug)]
struct FaultSource {
    inner: CountingSource,
    fault: u64,
    fail: std::sync::atomic::AtomicBool,
}

impl ByteSource for FaultSource {
    fn len(&self) -> u64 {
        self.inner.len()
    }
    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> std::io::Result<()> {
        if self.fail.load(Ordering::Relaxed)
            && offset <= self.fault
            && self.fault < offset + output.len() as u64
        {
            return Err(Error::new(ErrorKind::UnexpectedEof, "boundary short read"));
        }
        self.inner.read_exact_at(offset, output)
    }
}

#[test]
fn adjacent_corruption_and_short_read_fail_closed_and_release_memory() {
    let (bytes, full, values, configured) = fixture(2, 1, PayloadCompression::Raw, false);
    let footer = full.groups[0].offset + full.groups[0].length - 56;
    let header = full.groups[1].offset;
    for offset in [footer, header] {
        let source = Arc::new(CountingSource::new(bytes.clone()));
        source.flip(offset);
        let cache = RowGroupCachePool::from_limits(&configured).unwrap();
        assert_eq!(
            open_deferred_with_cache(
                source,
                bytes.len(),
                configured.clone(),
                expected(&bytes, values.len()),
                cache.clone()
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
        assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    }
    let source = Arc::new(FaultSource {
        inner: CountingSource::new(bytes.clone()),
        fault: header as u64,
        fail: std::sync::atomic::AtomicBool::new(true),
    });
    let cache = RowGroupCachePool::from_limits(&configured).unwrap();
    let open = || {
        SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            source.clone(),
            0..bytes.len() as u64,
            configured.clone(),
            cache.clone(),
            Arc::new(ColumnCodecRegistry::with_builtins()),
            expected(&bytes, values.len()),
        )
    };
    assert_eq!(open().unwrap_err().code, "COLUMNAR_CORRUPT");
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
    source.fail.store(false, Ordering::Relaxed);
    assert_eq!(open().unwrap().all_rows().unwrap(), values);
    assert_eq!(cache.usage().unwrap().source_buffer_memory.used, 0);
}

#[test]
fn invalid_next_directory_entry_disables_boundary_prefetch() {
    let (bytes, full, values, configured) = fixture(2, 1, PayloadCompression::Raw, false);
    let directory = u64::from_le_bytes(bytes[48..56].try_into().unwrap()) as usize;
    let entry = directory + 16 + 32;
    let footer = (full.groups[0].offset + full.groups[0].length - 56) as u64;
    for field in [0, 8, 16, 24] {
        let mut changed = bytes.clone();
        match field {
            0 => changed[entry..entry + 8]
                .copy_from_slice(&(full.groups[1].offset as u64 + 1).to_le_bytes()),
            8 => changed[entry + 8..entry + 16].copy_from_slice(&119u64.to_le_bytes()),
            16 => changed[entry + 16..entry + 24].copy_from_slice(&0u64.to_le_bytes()),
            24 => changed[entry + 24..entry + 28].copy_from_slice(&0u32.to_le_bytes()),
            _ => unreachable!(),
        }
        let source = Arc::new(CountingSource::new(changed));
        assert_eq!(
            open_deferred(
                source.clone(),
                bytes.len(),
                configured.clone(),
                expected(&bytes, values.len())
            )
            .unwrap_err()
            .code,
            "COLUMNAR_CORRUPT"
        );
        assert!(!source.reads().contains(&(footer, 120)));
        assert!(source.reads().contains(&(footer, 56)));
    }
}
