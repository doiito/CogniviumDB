use super::*;
use cognivium_common::{Digest, checksum};
use cognivium_storage_columnar::ColumnCodecRegistry;

#[test]
fn run_and_segment_proofs_match_independent_hashes_across_read_boundaries() {
    for count in [0, 1, 256] {
        let limits = limits(256).columnar;
        let mut encoder =
            SortedRunEncoder::new(CommitSeq(1), CommitSeq(4), 0, limits.clone()).unwrap();
        for i in 0..count {
            encoder
                .push(typed_row(
                    &format!("row{i:03}"),
                    3,
                    "test",
                    RowOperation::Put,
                    831,
                ))
                .unwrap();
        }
        let (bytes, stats) = encoder.finish().unwrap();
        let run_footer = bytes.len() - 52;
        let segment = &bytes[72..run_footer];
        let segment_footer = segment.len() - 60;
        assert_eq!(segment.len() > 128 * 1024, count == 256);
        assert_eq!(
            &bytes[run_footer + 16..run_footer + 48],
            blake3::hash(&bytes[..run_footer]).as_bytes()
        );
        assert_eq!(
            &segment[segment_footer + 24..segment_footer + 56],
            blake3::hash(&segment[..segment_footer]).as_bytes()
        );
        assert_eq!(stats.digest, Digest::blake3(&bytes));
        assert_eq!(stats.crc32, checksum::hash(&bytes));
        let region = 11..11 + bytes.len() as u64;
        let framed = [&[3; 11][..], &bytes, &[7; 31]].concat();
        let source = Arc::new(MemoryByteSource::from_vec(framed.clone()));
        let bound = |expected| {
            ImmutableRun::open_source_region_with_cache_and_codecs_manifest_bound(
                source.clone(),
                region.clone(),
                limits.clone(),
                RowGroupCachePool::from_limits(&limits).unwrap(),
                Arc::new(ColumnCodecRegistry::with_builtins()),
                expected,
            )
        };
        let mut proof = ExpectedRunIntegrity {
            digest: stats.digest.clone(),
            crc32: stats.crc32,
            row_count: count,
        };
        for run in [
            ImmutableRun::open_source_region_with_cache(
                source.clone(),
                region.clone(),
                limits.clone(),
                RowGroupCachePool::from_limits(&limits).unwrap(),
            )
            .unwrap(),
            bound(proof.clone()).unwrap(),
        ] {
            assert_eq!(run.file_digest(), &stats.digest);
            assert_eq!(run.file_crc32(), stats.crc32);
            assert_eq!(run.reader().file_digest(), &Digest::blake3(segment));
            assert_eq!(run.reader().file_crc32(), checksum::hash(segment));
            run.verify().unwrap();
        }
        proof.crc32 ^= 1;
        assert!(bound(proof).is_err());
        let mut damaged = framed;
        damaged[11 + run_footer - 1] ^= 1;
        assert!(
            ImmutableRun::open_source_region_with_cache(
                Arc::new(MemoryByteSource::from_vec(damaged)),
                region,
                limits.clone(),
                RowGroupCachePool::from_limits(&limits).unwrap()
            )
            .is_err()
        );
    }
}

#[derive(Default, Debug)]
struct CountedSink {
    file: std::io::Cursor<Vec<u8>>,
    bytes_read: usize,
    fail_at: Option<usize>,
}

impl std::io::Read for CountedSink {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.fail_at.is_some_and(|at| self.bytes_read >= at) {
            return Err(std::io::Error::other("injected read fault"));
        }
        // Force short reads even when the requested buffer fits the file.
        let n = buffer.len().min(4093);
        let read = self.file.read(&mut buffer[..n])?;
        self.bytes_read += read;
        Ok(read)
    }
}

impl std::io::Write for CountedSink {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.file.write(buffer)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

impl std::io::Seek for CountedSink {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        self.file.seek(position)
    }
}

fn counted_run(
    rows: usize,
    fail_at: Option<usize>,
) -> cognivium_common::Result<(CountedSink, RunEncodeStats)> {
    let sink = CountedSink {
        fail_at,
        ..Default::default()
    };
    let mut encoder =
        SortedRunEncoder::with_sink(sink, CommitSeq(1), CommitSeq(3), 1, limits(256).columnar)?;
    for i in 0..rows {
        encoder.push(typed_row(
            &format!("item{i:03}"),
            2,
            "test",
            RowOperation::Put,
            831,
        ))?;
    }
    encoder.finish_into()
}

#[test]
fn run_finish_reads_segment_content_once_even_with_short_reads() {
    let samples = [0, 1, 256].map(|rows| {
        let (sink, stats) = counted_run(rows, None).unwrap();
        let end = sink.file.position();
        let bytes = sink.file.into_inner();
        let content = bytes.len() - 72 - 52 - 60;
        assert_eq!(end as usize, bytes.len());
        assert_eq!(stats.encoded_bytes, bytes.len());
        assert_eq!(stats.digest, Digest::blake3(&bytes));
        assert_eq!(stats.crc32, checksum::hash(&bytes));
        assert_eq!(
            ImmutableRun::open(bytes, limits(256).columnar)
                .unwrap()
                .row_count(),
            rows
        );
        eprintln!(
            "rows={rows} read={} content={content} proof={}",
            sink.bytes_read, stats.digest.value
        );
        (sink.bytes_read, content)
    });
    for (read, content) in samples {
        assert_eq!(read, content);
    }
}

#[test]
fn run_finish_propagates_segment_read_faults() {
    assert!(counted_run(0, Some(0)).is_err());
    assert!(counted_run(256, Some(128 * 1024)).is_err());
}

#[test]
fn segment_observer_sees_only_final_bytes_and_aborts_on_error() {
    use cognivium_storage_columnar::SortedSegmentEncoder;
    let make = || {
        let mut encoder = SortedSegmentEncoder::new(limits(256).columnar).unwrap();
        for i in 0..256 {
            encoder
                .push(typed_row(
                    &format!("item{i:03}"),
                    2,
                    "test",
                    RowOperation::Put,
                    831,
                ))
                .unwrap();
        }
        encoder
    };
    let (expected, stats) = make().finish().unwrap();
    let mut seen = Vec::new();
    let (file, observed) = make()
        .finish_into_observed(&mut |length, bytes| {
            assert_eq!(length, expected.len());
            seen.extend_from_slice(bytes);
            Ok(())
        })
        .unwrap();
    assert_eq!(expected, seen);
    assert_eq!(expected, file.into_inner());
    assert_eq!(stats, observed);
    for fail_at in [0, expected.len() - 60] {
        let mut offset = 0;
        let error = make()
            .finish_into_observed(&mut |_, bytes| {
                if offset == fail_at {
                    return Err(cognivium_common::StableError::new(
                        "PROOF_ABORT",
                        "injected failure",
                    ));
                }
                offset += bytes.len();
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.code, "PROOF_ABORT");
    }
}

#[derive(Debug)]
struct RecordingSource {
    data: Vec<u8>,
    reads: std::sync::Mutex<Vec<std::ops::Range<usize>>>,
    fail_at: Option<usize>,
}

impl ByteSource for RecordingSource {
    fn len(&self) -> u64 {
        self.data.len() as u64
    }
    fn read_exact_at(&self, offset: u64, buffer: &mut [u8]) -> std::io::Result<()> {
        let range = offset as usize..offset as usize + buffer.len();
        if self.fail_at.is_some_and(|at| range.contains(&at)) {
            return Err(std::io::Error::other("injected read fault"));
        }
        buffer.copy_from_slice(&self.data[range.clone()]);
        self.reads.lock().unwrap().push(range);
        Ok(())
    }
}

#[test]
fn published_v3_verifies_each_byte_once_across_groups_and_rejects_faults() {
    for count in [0, 1, 256] {
        let (sink, stats) = counted_run(count, None).unwrap();
        let bytes = sink.file.into_inner();
        let limits = limits(256).columnar;
        let open = |bytes: &[u8], fail_at: Option<usize>| {
            let source = Arc::new(RecordingSource {
                data: [&[19; 11][..], bytes, &[17; 13]].concat(),
                reads: Default::default(),
                fail_at: fail_at.map(|at| at + 11),
            });
            let run = ImmutableRun::open_published_v3(
                source.clone(),
                11..11 + bytes.len() as u64,
                limits.clone(),
                RowGroupCachePool::from_limits(&limits).unwrap(),
                Arc::new(ColumnCodecRegistry::with_builtins()),
            )?;
            Ok::<_, cognivium_common::StableError>((source, run))
        };
        let (source, run) = open(&bytes, None).unwrap();
        let mut reads = source.reads.lock().unwrap().clone();
        reads.sort_by_key(|read| read.start);
        let mut end = 11;
        for read in reads {
            assert_eq!(read.start, end);
            end = read.end;
        }
        assert_eq!(end, bytes.len() + 11);
        assert_eq!(run.file_digest(), &stats.digest);
        assert_eq!(run.file_crc32(), stats.crc32);
        assert_eq!(
            run.reader().integrity_state(),
            cognivium_storage_columnar::SegmentIntegrityState::FullyVerified
        );
        assert_eq!(run.row_count(), count);
        run.verify().unwrap();
        let footer = bytes.len() - 52;
        for at in [0, 72, bytes.len() / 2, footer - 1, footer] {
            assert!(open(&bytes, Some(at)).is_err());
            let mut damaged = bytes.clone();
            damaged[at] ^= 1;
            assert!(open(&damaged, None).is_err());
        }
        let mut damaged = bytes.clone();
        damaged[footer + 16] ^= 1;
        let crc = checksum::hash(&damaged[footer..footer + 48]);
        damaged[footer + 48..].copy_from_slice(&crc.to_le_bytes());
        assert_eq!(open(&damaged, None).unwrap_err().code, "DELTA_RUN_CORRUPT");
    }
}
