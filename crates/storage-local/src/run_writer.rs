#[cfg(test)]
use std::fs;

use cognivium_common::{Digest, Result};
use cognivium_resource_governor::DeviceIoGovernor;
use cognivium_storage_columnar::{ColumnCodecRegistry, ColumnarLimits, RowGroupCachePool};
use cognivium_storage_delta::{ImmutableRun, RunEncodeStats};

use crate::{corrupt, publisher};

#[derive(Debug)]
pub(crate) struct PublishedRun {
    pub run: ImmutableRun,
    pub encoded_bytes: usize,
    pub digest: Digest,
    pub crc32: u32,
}

pub(crate) fn publish(
    staged: publisher::StagedImmutable,
    stats: RunEncodeStats,
    limits: ColumnarLimits,
    cache: RowGroupCachePool,
    codecs: std::sync::Arc<ColumnCodecRegistry>,
    governor: &DeviceIoGovernor,
) -> Result<PublishedRun> {
    let path = staged.commit()?;
    let maximum = limits
        .max_segment_bytes
        .checked_add(1_024)
        .ok_or_else(|| corrupt("delta run byte limit overflow"))?;
    let source = crate::file_source::open_bounded_with_governor(
        &path,
        u64::try_from(stats.encoded_bytes)
            .map_err(|_| corrupt("delta run length exceeds byte address space"))?,
        maximum,
        governor,
    )?;
    let run = ImmutableRun::open_published_v3(
        source,
        0..u64::try_from(stats.encoded_bytes)
            .map_err(|_| corrupt("delta run length exceeds byte address space"))?,
        limits,
        cache,
        codecs,
    )?;
    if run.row_count() != stats.rows
        || run.file_digest() != &stats.digest
        || run.file_crc32() != stats.crc32
    {
        return Err(corrupt(
            "published delta run integrity or row count changed after reopen",
        ));
    }
    Ok(PublishedRun {
        run,
        encoded_bytes: stats.encoded_bytes,
        digest: stats.digest,
        crc32: stats.crc32,
    })
}

#[cfg(test)]
mod tests {
    use cognivium_storage_columnar::{PhysicalRow, RowOperation};
    use cognivium_storage_delta::SortedRunEncoder;
    use cognivium_types::{CommitSeq, ResourceId};

    use super::*;

    fn row(id: &str, sequence: u64, payload_bytes: usize) -> PhysicalRow {
        PhysicalRow {
            resource_id: ResourceId::parse(id).unwrap(),
            commit_seq: CommitSeq(sequence),
            type_url: "run-writer.test".into(),
            schema_version: 1,
            operation: RowOperation::Put,
            payload: vec![b'x'; payload_bytes],
        }
    }

    #[test]
    fn staged_run_matches_memory_bytes_and_reopens_without_clone() {
        let directory = tempfile::tempdir().unwrap();
        let limits = ColumnarLimits {
            row_group_rows: 2,
            ..ColumnarLimits::default()
        };
        let rows = vec![row("a", 1, 7), row("b", 2, 31), row("c", 3, 5)];
        let expected = ImmutableRun::encode_sorted(
            rows.clone(),
            CommitSeq(1),
            CommitSeq(3),
            0,
            limits.clone(),
        )
        .unwrap();
        let name = "RUN-test.cvdelta";
        let staged = publisher::stage_immutable(directory.path(), name).unwrap();
        let mut encoder =
            SortedRunEncoder::with_sink(staged, CommitSeq(1), CommitSeq(3), 0, limits.clone())
                .unwrap();
        for value in rows {
            encoder.push(value).unwrap();
        }
        let (staged, stats) = encoder.finish_into().unwrap();
        assert_eq!(stats.digest, Digest::blake3(&expected));
        assert_eq!(stats.crc32, cognivium_common::checksum::hash(&expected));
        let cache = RowGroupCachePool::from_limits(&limits).unwrap();
        let codecs = std::sync::Arc::new(ColumnCodecRegistry::with_builtins());
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let published = publish(staged, stats, limits, cache, codecs, &governor).unwrap();
        assert_eq!(published.run.row_count(), 3);
        assert_eq!(fs::read(directory.path().join(name)).unwrap(), expected);
        assert_eq!(
            published.run.reader().integrity_state(),
            cognivium_storage_columnar::SegmentIntegrityState::FullyVerified,
        );
        assert_eq!(
            published.run.reader().source_usage().read_bytes,
            expected.len() as u64,
        );
    }

    #[test]
    fn valid_run_cannot_replace_a_different_write_receipt() {
        let directory = tempfile::tempdir().unwrap();
        let limits = ColumnarLimits::default();
        let mut first =
            SortedRunEncoder::new(CommitSeq(1), CommitSeq(3), 0, limits.clone()).unwrap();
        first.push(row("a", 1, 31)).unwrap();
        let (_, stats) = first.finish().unwrap();
        let staged = publisher::stage_immutable(directory.path(), "RUN-other.cvdelta").unwrap();
        let mut second =
            SortedRunEncoder::with_sink(staged, CommitSeq(1), CommitSeq(3), 0, limits.clone())
                .unwrap();
        second.push(row("b", 1, 31)).unwrap();
        let (staged, second_stats) = second.finish_into().unwrap();
        assert_eq!(stats.encoded_bytes, second_stats.encoded_bytes);
        assert_ne!(stats.digest, second_stats.digest);
        let cache = RowGroupCachePool::from_limits(&limits).unwrap();
        let codecs = std::sync::Arc::new(ColumnCodecRegistry::with_builtins());
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let error = publish(staged, stats, limits, cache, codecs, &governor).unwrap_err();
        assert_eq!(error.code, "STORAGE_CORRUPT");
    }

    #[test]
    fn coverage_failure_drops_staged_run_without_a_final_file() {
        let directory = tempfile::tempdir().unwrap();
        let limits = ColumnarLimits::default();
        let staged = publisher::stage_immutable(directory.path(), "RUN-failed.cvdelta").unwrap();
        let mut encoder =
            SortedRunEncoder::with_sink(staged, CommitSeq(2), CommitSeq(3), 0, limits).unwrap();
        assert_eq!(
            encoder.push(row("outside", 4, 1)).unwrap_err().code,
            "INVALID_DELTA_RUN"
        );
        assert_eq!(
            encoder.push(row("inside", 2, 1)).unwrap_err().code,
            "DELTA_RUN_ENCODER_STATE"
        );
        drop(encoder);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    }
}
