use std::fs;

use cognivium_common::{Digest, Result};
use cognivium_storage_columnar::{ColumnarLimits, RowGroupCachePool};
use cognivium_storage_delta::{ImmutableRun, RunEncodeStats};

use crate::{corrupt, manifest, publisher};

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
) -> Result<PublishedRun> {
    let path = staged.commit()?;
    let bytes = fs::read(path).map_err(manifest::io_error)?;
    if bytes.len() != stats.encoded_bytes
        || Digest::blake3(&bytes) != stats.digest
        || crc32fast::hash(&bytes) != stats.crc32
    {
        return Err(corrupt(
            "published delta run differs from encoded integrity",
        ));
    }
    let run = ImmutableRun::open_with_cache(bytes, limits, cache)?;
    if run.row_count() != stats.rows {
        return Err(corrupt(
            "published delta run row count changed after reopen",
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
        assert_eq!(stats.crc32, crc32fast::hash(&expected));
        let cache = RowGroupCachePool::from_limits(&limits).unwrap();
        let published = publish(staged, stats, limits, cache).unwrap();
        assert_eq!(published.run.row_count(), 3);
        assert_eq!(fs::read(directory.path().join(name)).unwrap(), expected);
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
