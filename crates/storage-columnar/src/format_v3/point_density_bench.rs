use std::io::Write;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

use cognivium_common::Digest;
use cognivium_testkit::benchmark::process_io_counters;
use cognivium_types::{CommitSeq, ResourceId};
use serde_json::json;

use super::typed_bench_support::{PersistentSource, process_delta};
use crate::{
    ByteSource, ColumnCodecRegistry, ColumnarLimits, ExpectedSegmentIntegrity, LazyPhysicalRow,
    PayloadCompression, PhysicalRow, RowGroupCachePool, RowOperation, SegmentReader,
};

const ROWS: usize = 4096;

fn discard_test_file_pages(path: &Path) {
    // Limit cache advice to this private, already synced file. No global eviction.
    let status = Command::new("python3")
        .args(["-B", "-I", "-c",
            "import os,sys\nwith open(sys.argv[1], 'rb') as f:\n os.posix_fadvise(f.fileno(),0,0,os.POSIX_FADV_DONTNEED)"])
        .arg(path)
        .status()
        .unwrap();
    assert!(status.success());
}

struct Fixture {
    file: tempfile::NamedTempFile,
    integrity: ExpectedSegmentIntegrity,
    limits: ColumnarLimits,
    rows: Vec<PhysicalRow>,
}

impl Fixture {
    fn create() -> Self {
        let rows = (0..ROWS)
            .map(|index| PhysicalRow {
                resource_id: ResourceId::parse(format!("deferred-{index:04}")).unwrap(),
                commit_seq: CommitSeq(index as u64 + 1),
                type_url: if index % 2 == 0 { "type.a" } else { "type.b" }.into(),
                schema_version: 1,
                operation: RowOperation::Put,
                payload: vec![b'a' + (index % 23) as u8; 1024],
            })
            .collect::<Vec<_>>();
        let limits = ColumnarLimits {
            row_group_rows: 512,
            payload_compression: PayloadCompression::Raw,
            ..Default::default()
        };
        let (bytes, _) = SegmentReader::build_sorted(rows.clone(), limits.clone()).unwrap();
        let integrity = ExpectedSegmentIntegrity {
            digest: Digest::blake3(&bytes),
            crc32: cognivium_common::checksum::hash(&bytes),
            row_count: rows.len(),
        };
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(&bytes).unwrap();
        file.as_file().sync_all().unwrap();
        println!(
            "point_fixture path={} bytes={} integrity={integrity:?}",
            file.path().display(),
            bytes.len()
        );
        Self {
            file,
            integrity,
            limits,
            rows,
        }
    }

    fn run(&self, scenario: &str, pair: usize, by_group: bool, expected: &[&PhysicalRow]) {
        let source = Arc::new(PersistentSource::open(self.file.path()));
        let reader = SegmentReader::open_source_region_with_cache_and_codecs_manifest_bound(
            source.clone(),
            0..source.len(),
            self.limits.clone(),
            RowGroupCachePool::from_limits(&self.limits).unwrap(),
            Arc::new(ColumnCodecRegistry::with_builtins()),
            self.integrity.clone(),
        )
        .unwrap();
        assert!(reader.point_working_set_fits_cache());
        let ids = expected
            .iter()
            .map(|row| &row.resource_id)
            .collect::<Vec<_>>();
        discard_test_file_pages(self.file.path());
        for warm in [false, true] {
            let usage = source.usage();
            let before = process_io_counters().expect("Linux process I/O accounting required");
            let start = Instant::now();
            let snapshot = CommitSeq(ROWS as u64);
            let batch = if by_group {
                reader.visible_lazy_batch(&ids, snapshot, None)
            } else {
                reader.point_batch_before_group_density(&ids, snapshot)
            }
            .unwrap();
            let actual = LazyPhysicalRow::materialize_optional_batch(batch, 65536, None).unwrap();
            let elapsed = start.elapsed().as_nanos();
            let after = process_io_counters().unwrap();
            let (syscalls, physical) = process_delta(Some(before), Some(after));
            let calls = source.usage().read_calls - usage.read_calls;
            let logical = source.usage().read_bytes - usage.read_bytes;
            let cache = reader.cache_usage().unwrap();
            assert_eq!(actual.len(), expected.len());
            for (row, expected) in actual.iter().zip(expected) {
                assert_eq!(row.as_ref(), Some(*expected));
            }
            assert_eq!(calls == 0, warm);
            assert_eq!(logical == 0, warm);
            assert!(cache.resident_memory_used_bytes <= cache.resident_memory_limit_bytes);
            println!(
                "point_sample {}",
                json!({
                    "case":scenario,"pair":pair,"group":by_group,"warm":warm,
                    "ns":elapsed,"calls":calls,"bytes":logical,"syscalls":syscalls,"physical":physical,
                    "resident":cache.resident_memory_used_bytes,"hits":cache.hits,
                    "metadata_hits":cache.authority_metadata_hits,
                })
            );
        }
    }
}

#[test]
#[ignore = "paired persistent point I/O, run in isolation with --release --nocapture"]
fn paired_point_io() {
    let fixture = Fixture::create();
    for (scenario, count, stride) in [
        ("scattered", 32, 128),
        ("adjacent", 32, 1),
        ("small", 8, 512),
    ] {
        let expected = fixture
            .rows
            .iter()
            .step_by(stride)
            .take(count)
            .collect::<Vec<_>>();
        for pair in 0..30 {
            for by_group in [pair % 2 == 1, pair % 2 == 0] {
                fixture.run(scenario, pair, by_group, &expected);
            }
        }
    }
}
