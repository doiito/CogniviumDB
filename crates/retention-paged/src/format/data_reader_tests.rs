use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};

use crate::{RetentionRecordCursor, RetentionRecordSource};

use super::*;

#[derive(Debug)]
struct RecordCursor(std::vec::IntoIter<RetentionRecord>);

impl RetentionRecordCursor for RecordCursor {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct RecordSource(Vec<RetentionRecord>);

impl RetentionRecordSource for RecordSource {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>> {
        Ok(Box::new(RecordCursor(self.0.clone().into_iter())))
    }
}

#[derive(Debug)]
struct BytesSource {
    bytes: Vec<u8>,
    calls: AtomicU64,
}

impl ArtifactByteSource for BytesSource {
    fn len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let start = offset as usize;
        let end = start + output.len();
        output.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short source"))?,
        );
        Ok(())
    }
}

fn record(id: &str, sequence: u64) -> RetentionRecord {
    RetentionRecord::Claim {
        key: RetentionKey::Claim {
            tenant: "tenant".into(),
            evidence_id: "evidence".into(),
            claim_id: id.into(),
        },
        value: ClaimValue {
            claim_system_from: sequence,
            eligible_for_expiry: true,
        },
    }
}

fn config(codec: PageCodecKey) -> DataConfig {
    DataConfig {
        table: RetentionTable::Claim,
        generation: 51,
        base_seq: 61,
        delta_seq: 67,
        target_decoded_page_bytes: 64,
        codec,
        page_limits: PageLimits {
            maximum_records: 4,
            maximum_decoded_bytes: 1_024,
            maximum_encoded_bytes: 2_048,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 16,
        maximum_records: 32,
        maximum_file_bytes: 64 * 1024,
    }
}

fn artifact(codec: PageCodecKey) -> (Vec<u8>, Vec<DataPageLocator>) {
    let records = vec![record("a", 1), record("b", 2), record("c", 3)];
    let source = Arc::new(RecordSource(records));
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let mut locators = Vec::new();
    let plan = plan_data(source.as_ref(), config(codec), &runtime, |locator| {
        locators.push(locator);
        Ok(())
    })
    .unwrap();
    let mut emitter = DataStreamEmitter::new(source, config(codec), runtime, plan).unwrap();
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    (bytes, locators)
}

fn budget(bytes: u64) -> ResourceBudget {
    ResourceBudget::new(100, bytes, Deadline::after(Duration::from_secs(5)))
}

fn limits() -> DataReadLimits {
    DataReadLimits {
        maximum_read_calls: 16,
        maximum_read_bytes: 64 * 1024,
    }
}

#[test]
fn range_reader_round_trips_tree_locators_for_raw_and_lz4() {
    for codec in [PageCodecKey::raw(), PageCodecKey::lz4_fast()] {
        let (bytes, locators) = artifact(codec);
        let source = Arc::new(BytesSource {
            bytes,
            calls: AtomicU64::new(0),
        });
        let mut resource = budget(64 * 1024);
        let mut reads = DataReadSession::new(
            limits(),
            PageCodecRuntime::isolated_with_builtins(),
            config(codec),
        )
        .unwrap();
        let index =
            DataIndex::open(source.clone(), config(codec), &mut resource, &mut reads).unwrap();
        for locator in &locators {
            let page = index.read_page(locator, &mut resource, &mut reads).unwrap();
            assert_eq!(page.records.len(), 1);
        }
        assert_eq!(reads.receipt().verified_pages, locators.len() as u64);
        assert_eq!(reads.receipt().read_calls, 1 + locators.len() as u64);
        assert_eq!(
            source.calls.load(Ordering::Relaxed),
            reads.receipt().read_calls
        );
    }
}

#[test]
fn coalesced_reader_uses_one_extent_and_rejects_noncontinuous_locators_pre_io() {
    let (bytes, locators) = artifact(PageCodecKey::lz4_fast());
    let source = Arc::new(BytesSource {
        bytes,
        calls: AtomicU64::new(0),
    });
    let mut resource = budget(64 * 1024);
    let mut reads = DataReadSession::new(
        limits(),
        PageCodecRuntime::isolated_with_builtins(),
        config(PageCodecKey::lz4_fast()),
    )
    .unwrap();
    let index = DataIndex::open(
        source.clone(),
        config(PageCodecKey::lz4_fast()),
        &mut resource,
        &mut reads,
    )
    .unwrap();
    let pages = index
        .read_pages(&locators, &mut resource, &mut reads)
        .unwrap();
    assert_eq!(pages.len(), 3);
    assert_eq!(reads.receipt().verified_pages, 3);
    assert_eq!(reads.receipt().read_calls, 2);
    assert_eq!(source.calls.load(Ordering::Relaxed), 2);

    let mut noncontinuous = locators.clone();
    noncontinuous[1].offset += 1;
    let calls = source.calls.load(Ordering::Relaxed);
    assert!(
        index
            .read_pages(&noncontinuous, &mut resource, &mut reads)
            .is_err()
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
}

#[test]
fn locator_crc_fence_and_budget_damage_fail_before_success() {
    let (bytes, locators) = artifact(PageCodecKey::raw());
    let source = Arc::new(BytesSource {
        bytes,
        calls: AtomicU64::new(0),
    });
    let mut resource = budget(64 * 1024);
    let mut reads = DataReadSession::new(
        limits(),
        PageCodecRuntime::isolated_with_builtins(),
        config(PageCodecKey::raw()),
    )
    .unwrap();
    let index = DataIndex::open(
        source.clone(),
        config(PageCodecKey::raw()),
        &mut resource,
        &mut reads,
    )
    .unwrap();
    let mut bad_crc = locators[0].clone();
    bad_crc.page_crc ^= 1;
    assert!(
        index
            .read_page(&bad_crc, &mut resource, &mut reads)
            .is_err()
    );
    let mut bad_fence = locators[1].clone();
    bad_fence.first_key.push(1);
    assert!(
        index
            .read_page(&bad_fence, &mut resource, &mut reads)
            .is_err()
    );

    let calls = source.calls.load(Ordering::Relaxed);
    let mut no_io = budget(0);
    assert!(
        index
            .read_page(&locators[2], &mut no_io, &mut reads)
            .is_err()
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
}

#[test]
fn codec_admission_and_identity_reject_before_data_source_use() {
    let (bytes, _) = artifact(PageCodecKey::raw());
    let source = Arc::new(BytesSource {
        bytes,
        calls: AtomicU64::new(0),
    });
    let mut wrong = config(PageCodecKey::raw());
    wrong.generation += 1;
    let mut reads =
        DataReadSession::new(limits(), PageCodecRuntime::isolated_with_builtins(), wrong).unwrap();
    let mut resource = budget(1024);
    assert!(DataIndex::open(source.clone(), wrong, &mut resource, &mut reads).is_err());
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);

    let mut unavailable = config(PageCodecKey::new(9_999, 1));
    unavailable.codec = PageCodecKey::new(9_999, 1);
    assert!(
        DataReadSession::new(
            limits(),
            PageCodecRuntime::isolated_with_builtins(),
            unavailable,
        )
        .is_err()
    );
}
