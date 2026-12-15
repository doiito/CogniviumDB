use std::io;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget};

use super::*;
use crate::PagedFullTextCompression;

#[derive(Debug)]
struct BytesSource(Vec<u8>);

impl ArtifactByteSource for BytesSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start =
            usize::try_from(offset).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        let end = start
            .checked_add(output.len())
            .ok_or(io::ErrorKind::InvalidInput)?;
        output.copy_from_slice(self.0.get(start..end).ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }
}

fn fixture(
    compression: PagedFullTextCompression,
) -> (DataBuild, PagedFullTextConfig, Vec<Posting>) {
    let config = PagedFullTextConfig {
        data_page_bytes: 16 * 1024,
        compression,
        ..PagedFullTextConfig::default()
    };
    let postings = (0..1_200)
        .map(|ordinal| Posting {
            document_id: format!("doc-{ordinal:06}-{}", "x".repeat(224)),
            source_commit: CommitSeq(ordinal + 1),
            document_length: 32,
            positions: vec![0, 3, 17],
        })
        .collect::<Vec<_>>();
    let base = MemoryBase {
        postings: BTreeMap::from([(
            ("tenant-a".to_owned(), "共同知识".to_owned()),
            postings.clone(),
        )]),
        ..MemoryBase::default()
    };
    let built = build_data(&base, &config, &PageCodecRuntime::isolated_with_builtins()).unwrap();
    (built, config, postings)
}

fn caller(bytes: u64) -> ResourceBudget {
    ResourceBudget::new(1_000_000, bytes, Deadline::after(Duration::from_secs(10)))
}

#[test]
fn long_posting_retains_positions_only_for_phrase_queries() {
    let expected = Posting {
        document_id: "重复".into(),
        source_commit: CommitSeq(1),
        document_length: 65_536,
        positions: (0..65_536).collect(),
    };
    let bytes = encode_posting(&expected).unwrap();
    for retain in [false, true] {
        let mut reader = SliceReader::new(&bytes);
        let decoded = decode_posting(&mut reader, retain).unwrap();
        reader.finish().unwrap();
        assert_eq!(decoded.hit.frequency, expected.positions.len());
        let memory = TermHit::from_memory(expected.document_length, &expected.positions, retain);
        assert_eq!(memory.frequency, decoded.hit.frequency);
        assert_eq!(memory.positions, decoded.hit.positions);
        if retain {
            assert_eq!(decoded.hit.positions, expected.positions);
        } else {
            assert_eq!(memory.positions.capacity(), 0);
            assert_eq!(decoded.hit.positions.capacity(), 0);
            let old_bytes = expected.positions.len() * size_of::<u32>();
            eprintln!(
                "A2 frequency={} old_placeholder_bytes={old_bytes} retained_position_slots={} encoded_bytes={}",
                decoded.hit.frequency,
                decoded.hit.positions.capacity(),
                bytes.len()
            );
        }
    }
}

#[test]
fn late_position_corruption_is_still_checked_in_count_only_mode() {
    let original = encode_posting(&Posting {
        document_id: "last".into(),
        source_commit: CommitSeq(2),
        document_length: 8192,
        positions: (0..8192).collect(),
    })
    .unwrap();
    for tail in [&[0][..], &[2], &[0x80], &[0xff, 0xff, 0xff, 0xff, 0xff]] {
        let mut bytes = original[..original.len() - 1].to_vec();
        bytes.extend_from_slice(tail);
        let fail = |retain| decode_posting(&mut SliceReader::new(&bytes), retain).unwrap_err();
        let frequency = fail(false);
        let phrase = fail(true);
        assert_eq!(frequency.code, "PAGED_FULLTEXT_CORRUPT");
        assert_eq!(
            (frequency.code, frequency.message),
            (phrase.code, phrase.message)
        );
    }
}

#[test]
fn streaming_postings_preserve_multi_page_records_and_source_work_for_every_codec() {
    for compression in [
        PagedFullTextCompression::Raw,
        PagedFullTextCompression::AdaptiveLz4Fast,
        PagedFullTextCompression::AdaptiveZstdLevel1,
    ] {
        let (built, config, expected) = fixture(compression);
        let entry = built.entries[0].clone();
        assert!(entry.page_count > 1);
        let data = DataIndex::open(Arc::new(BytesSource(built.bytes)), &config).unwrap();
        let codecs = PageCodecRuntime::isolated_with_builtins();
        for with_positions in [true, false] {
            let metrics = PagedFullTextMetrics::default();
            let mut caller = caller(u64::MAX);
            let mut budget = ReadBudget::new(&mut caller, u64::MAX);
            let mut ordinal = 0;
            data.visit_postings(
                &entry,
                &mut budget,
                &codecs,
                &metrics,
                with_positions,
                |posting| {
                    let wanted = &expected[ordinal];
                    assert_eq!(posting.document_id, wanted.document_id);
                    assert_eq!(posting.source_commit, wanted.source_commit);
                    assert_eq!(posting.hit.document_length, wanted.document_length);
                    assert_eq!(posting.hit.frequency, wanted.positions.len());
                    if with_positions {
                        assert_eq!(posting.hit.positions, wanted.positions);
                    } else {
                        assert_eq!(posting.hit.positions.capacity(), 0);
                    }
                    ordinal += 1;
                },
            )
            .unwrap();
            assert_eq!(ordinal, expected.len());
            let work = metrics.snapshot();
            assert_eq!(work.pages_verified, u64::from(entry.page_count));
            assert_eq!(work.documents_examined, entry.record_count);
            assert_eq!(work.positions_examined, entry.record_count * 3);
            assert_eq!(work.data_bytes, entry.data_end - entry.data_start);
            assert_eq!(work.checksum_failures, 0);
        }
    }
}

#[test]
fn streaming_postings_reject_late_checksum_damage_after_tentative_visits() {
    let (mut built, config, _) = fixture(PagedFullTextCompression::Raw);
    let entry = built.entries[0].clone();
    built.bytes[entry.data_end as usize - 1] ^= 0x80;
    let data = DataIndex::open(Arc::new(BytesSource(built.bytes)), &config).unwrap();
    let metrics = PagedFullTextMetrics::default();
    let mut caller = caller(u64::MAX);
    let mut budget = ReadBudget::new(&mut caller, u64::MAX);
    let mut visited = 0;
    let error = data
        .visit_postings(
            &entry,
            &mut budget,
            &PageCodecRuntime::isolated_with_builtins(),
            &metrics,
            true,
            |_| visited += 1,
        )
        .unwrap_err();
    assert_eq!(error.code, "PAGED_FULLTEXT_CORRUPT");
    assert!(error.message.contains("checksum"));
    assert!(visited > 0 && visited < entry.record_count);
    assert_eq!(metrics.snapshot().checksum_failures, 1);
}

#[test]
fn streaming_postings_keep_original_io_cap_on_a_later_refill() {
    let (built, config, _) = fixture(PagedFullTextCompression::Raw);
    let entry = built.entries[0].clone();
    assert!(entry.data_end - entry.data_start > 256 * 1024);
    let data = DataIndex::open(Arc::new(BytesSource(built.bytes)), &config).unwrap();
    let metrics = PagedFullTextMetrics::default();
    let mut caller = caller(u64::MAX);
    let mut budget = ReadBudget::new(&mut caller, 256 * 1024);
    let mut visited = 0;
    let error = data
        .visit_postings(
            &entry,
            &mut budget,
            &PageCodecRuntime::isolated_with_builtins(),
            &metrics,
            false,
            |_| visited += 1,
        )
        .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
    assert!(visited > 0 && visited < entry.record_count);
    assert_eq!(metrics.snapshot().data_bytes, 256 * 1024);
}
