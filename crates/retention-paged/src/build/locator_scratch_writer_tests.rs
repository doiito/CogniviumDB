use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Result, SharedMemoryBudget, checksum};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};

use crate::format::{
    ClaimValue, DataConfig, DataPageLocator, NodeLimits, PageLimits, RetentionKey, RetentionRecord,
    RetentionTable, TreeConfig, TreeStreamEmitter, plan_data, plan_tree,
};
use crate::{
    DataPageLocatorCursor, DataPageLocatorSource, RetentionRecordCursor, RetentionRecordSource,
};

use super::{LocatorScratchEmitter, LocatorScratchReadLimits, LocatorScratchSource};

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
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "overflow"))?;
        output.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short"))?,
        );
        Ok(())
    }
}

#[derive(Debug)]
struct VecLocatorCursor(std::vec::IntoIter<DataPageLocator>);
impl DataPageLocatorCursor for VecLocatorCursor {
    fn next_locator(&mut self) -> Result<Option<DataPageLocator>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct VecLocatorSource(Vec<DataPageLocator>);
impl DataPageLocatorSource for VecLocatorSource {
    fn open(&self) -> Result<Box<dyn DataPageLocatorCursor>> {
        Ok(Box::new(VecLocatorCursor(self.0.clone().into_iter())))
    }
}
use super::locator_scratch_format::{
    BLOCK_HEADER_BYTES, FILE_FOOTER_BYTES, FILE_HEADER_BYTES, LocatorScratchConfig,
    decode_block_header, decode_footer, decode_header,
};

#[derive(Debug)]
struct Cursor(std::vec::IntoIter<RetentionRecord>);

impl RetentionRecordCursor for Cursor {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct Source {
    records: Vec<RetentionRecord>,
    opens: AtomicU64,
}

impl RetentionRecordSource for Source {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(Cursor(self.records.clone().into_iter())))
    }
}

fn records(count: u64) -> Vec<RetentionRecord> {
    (0..count)
        .map(|id| RetentionRecord::Claim {
            key: RetentionKey::Claim {
                tenant: "tenant".into(),
                evidence_id: "evidence".into(),
                claim_id: format!("claim-{id:04}"),
            },
            value: ClaimValue {
                claim_system_from: id + 1,
                eligible_for_expiry: true,
            },
        })
        .collect()
}

fn data_config() -> DataConfig {
    DataConfig {
        table: RetentionTable::Claim,
        generation: 31,
        base_seq: 37,
        delta_seq: 41,
        target_decoded_page_bytes: 1,
        codec: PageCodecKey::raw(),
        page_limits: PageLimits {
            maximum_records: 8,
            maximum_decoded_bytes: 4096,
            maximum_encoded_bytes: 8192,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 64,
        maximum_records: 64,
        maximum_file_bytes: 1024 * 1024,
    }
}

fn scratch_config() -> LocatorScratchConfig {
    LocatorScratchConfig {
        table: RetentionTable::Claim,
        generation: 31,
        base_seq: 37,
        delta_seq: 41,
        target_block_bytes: 512,
        maximum_block_bytes: 1024,
        maximum_locators_per_block: 2,
        maximum_file_bytes: 8 * 1024 * 1024,
    }
}

fn read_limits() -> LocatorScratchReadLimits {
    LocatorScratchReadLimits {
        maximum_read_calls: 128,
        maximum_read_bytes: 1024 * 1024,
    }
}

fn reader_memory_bytes() -> usize {
    scratch_config().maximum_block_bytes + crate::format::MAX_KEY_BYTES
}

fn scratch_artifact(count: u64) -> (Vec<u8>, Vec<DataPageLocator>, crate::format::DataPlan) {
    let source = Arc::new(Source {
        records: records(count),
        opens: AtomicU64::new(0),
    });
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let mut locators = Vec::new();
    let plan = plan_data(source.as_ref(), data_config(), &runtime, |locator| {
        locators.push(locator);
        Ok(())
    })
    .unwrap();
    let memory = SharedMemoryBudget::new(scratch_config().maximum_block_bytes);
    let mut emitter = LocatorScratchEmitter::new(
        source,
        data_config(),
        plan.clone(),
        runtime,
        scratch_config(),
        &memory,
    )
    .unwrap();
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    (bytes, locators, plan)
}

#[test]
fn emitter_writes_canonical_multiblock_stream_and_holds_exact_parent_charge() {
    let source = Arc::new(Source {
        records: records(5),
        opens: AtomicU64::new(0),
    });
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let mut ignored: Vec<DataPageLocator> = Vec::new();
    let plan = plan_data(source.as_ref(), data_config(), &runtime, |locator| {
        ignored.push(locator);
        Ok(())
    })
    .unwrap();
    drop(ignored);
    let memory = SharedMemoryBudget::new(scratch_config().maximum_block_bytes);
    let mut emitter = LocatorScratchEmitter::new(
        source.clone(),
        data_config(),
        plan.clone(),
        runtime,
        scratch_config(),
        &memory,
    )
    .unwrap();
    assert_eq!(memory.usage().used, scratch_config().maximum_block_bytes);
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    assert!(emitter.emit(&mut Vec::new()).is_err());
    assert_eq!(
        decode_header(&bytes[..FILE_HEADER_BYTES]).unwrap().config,
        scratch_config()
    );
    let footer_start = bytes.len() - FILE_FOOTER_BYTES;
    let footer = decode_footer(&bytes[footer_start..]).unwrap();
    assert_eq!(footer.page_count, 5);
    assert_eq!(footer.record_count, 5);
    assert_eq!(footer.data_payload_digest, plan.payload_digest);
    assert_eq!(footer.scratch_file_bytes, bytes.len() as u64);
    let mut offset = FILE_HEADER_BYTES;
    let mut blocks = 0;
    while offset < footer_start {
        let header = decode_block_header(&bytes[offset..offset + BLOCK_HEADER_BYTES]).unwrap();
        let payload_start = offset + BLOCK_HEADER_BYTES;
        let payload_end = offset + header.block_bytes as usize;
        assert_eq!(
            checksum::hash(&bytes[payload_start..payload_end]),
            header.payload_crc
        );
        assert!(header.entry_count <= scratch_config().maximum_locators_per_block);
        offset = payload_end;
        blocks += 1;
    }
    assert_eq!(offset, footer_start);
    assert_eq!(blocks, footer.block_count);
    assert_eq!(blocks, 3);
    drop(emitter);
    assert_eq!(memory.usage().used, 0);
    assert_eq!(source.opens.load(Ordering::Relaxed), 2);
}

#[test]
fn memory_rejection_precedes_source_open_and_source_drift_fails_emission() {
    let source = Arc::new(Source {
        records: records(2),
        opens: AtomicU64::new(0),
    });
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let plan = plan_data(source.as_ref(), data_config(), &runtime, |_| Ok(())).unwrap();
    let opens = source.opens.load(Ordering::Relaxed);
    let insufficient = SharedMemoryBudget::new(scratch_config().maximum_block_bytes - 1);
    assert!(
        LocatorScratchEmitter::new(
            source.clone(),
            data_config(),
            plan.clone(),
            runtime.clone(),
            scratch_config(),
            &insufficient,
        )
        .is_err()
    );
    assert_eq!(source.opens.load(Ordering::Relaxed), opens);

    let changed = Arc::new(Source {
        records: records(3),
        opens: AtomicU64::new(0),
    });
    let memory = SharedMemoryBudget::new(scratch_config().maximum_block_bytes);
    let mut emitter = LocatorScratchEmitter::new(
        changed,
        data_config(),
        plan,
        runtime,
        scratch_config(),
        &memory,
    )
    .unwrap();
    assert!(emitter.emit(&mut Vec::new()).is_err());
}

#[test]
fn reopenable_reader_matches_locator_and_tree_byte_oracles() {
    let (bytes, locators, data_plan) = scratch_artifact(9);
    let bytes = Arc::new(BytesSource {
        bytes,
        calls: AtomicU64::new(0),
    });
    let memory = SharedMemoryBudget::new(reader_memory_bytes());
    let source = Arc::new(
        LocatorScratchSource::open(
            bytes.clone(),
            scratch_config(),
            data_plan.clone(),
            memory.clone(),
            read_limits(),
        )
        .unwrap(),
    );
    assert_eq!(bytes.calls.load(Ordering::Relaxed), 2);
    let mut cursor = source.open_cursor().unwrap();
    assert_eq!(memory.usage().used, reader_memory_bytes());
    assert!(source.open_cursor().is_err());
    let mut actual = Vec::new();
    while let Some(locator) = cursor.next_locator().unwrap() {
        actual.push(locator);
    }
    assert_eq!(actual, locators);
    assert!(cursor.receipt().complete);
    assert_eq!(cursor.receipt().locators, 9);
    drop(cursor);
    assert_eq!(memory.usage().used, 0);
    drop(source.open_cursor().unwrap());
    assert_eq!(memory.usage().used, 0);

    let tree_config = TreeConfig {
        table: RetentionTable::Claim,
        generation: data_config().generation,
        base_seq: data_config().base_seq,
        delta_seq: data_config().delta_seq,
        node_limits: NodeLimits {
            maximum_entries: 2,
            maximum_node_bytes: 4096,
        },
        maximum_levels: 16,
        maximum_nodes: 256,
        maximum_file_bytes: 1024 * 1024,
    };
    let oracle = Arc::new(VecLocatorSource(locators));
    let oracle_plan = plan_tree(oracle.as_ref(), &data_plan, tree_config).unwrap();
    let scratch_plan = plan_tree(source.as_ref(), &data_plan, tree_config).unwrap();
    assert_eq!(scratch_plan, oracle_plan);
    let mut oracle_emitter =
        TreeStreamEmitter::new(oracle, data_plan.clone(), tree_config, oracle_plan).unwrap();
    let mut scratch_emitter =
        TreeStreamEmitter::new(source, data_plan, tree_config, scratch_plan).unwrap();
    let mut oracle_bytes = Vec::new();
    let mut scratch_bytes = Vec::new();
    oracle_emitter.emit(&mut oracle_bytes).unwrap();
    scratch_emitter.emit(&mut scratch_bytes).unwrap();
    assert_eq!(scratch_bytes, oracle_bytes);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn empty_reader_reaches_a_digest_verified_eof_without_block_io() {
    let (bytes, locators, data_plan) = scratch_artifact(0);
    assert!(locators.is_empty());
    let bytes = Arc::new(BytesSource {
        bytes,
        calls: AtomicU64::new(0),
    });
    let memory = SharedMemoryBudget::new(reader_memory_bytes());
    let source = LocatorScratchSource::open(
        bytes.clone(),
        scratch_config(),
        data_plan,
        memory.clone(),
        read_limits(),
    )
    .unwrap();
    let mut cursor = source.open_cursor().unwrap();
    let calls = bytes.calls.load(Ordering::Relaxed);
    assert!(cursor.next_locator().unwrap().is_none());
    assert!(cursor.receipt().complete);
    assert_eq!(cursor.receipt().read_calls, 0);
    assert_eq!(bytes.calls.load(Ordering::Relaxed), calls);
    drop(cursor);
    assert_eq!(memory.usage().used, 0);
}

#[test]
fn reader_memory_crc_and_provider_limits_fail_before_unadmitted_io() {
    let (bytes, _, data_plan) = scratch_artifact(3);
    let source = Arc::new(BytesSource {
        bytes: bytes.clone(),
        calls: AtomicU64::new(0),
    });
    let insufficient = SharedMemoryBudget::new(reader_memory_bytes() - 1);
    let reader = LocatorScratchSource::open(
        source.clone(),
        scratch_config(),
        data_plan.clone(),
        insufficient,
        read_limits(),
    )
    .unwrap();
    let calls = source.calls.load(Ordering::Relaxed);
    assert!(reader.open_cursor().is_err());
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);

    let limited_source = Arc::new(BytesSource {
        bytes: bytes.clone(),
        calls: AtomicU64::new(0),
    });
    let memory = SharedMemoryBudget::new(reader_memory_bytes());
    let limited = LocatorScratchSource::open(
        limited_source.clone(),
        scratch_config(),
        data_plan.clone(),
        memory.clone(),
        LocatorScratchReadLimits {
            maximum_read_calls: 2,
            maximum_read_bytes: 256,
        },
    )
    .unwrap();
    let mut cursor = limited.open_cursor().unwrap();
    let calls = limited_source.calls.load(Ordering::Relaxed);
    assert!(cursor.next_locator().is_err());
    assert_eq!(limited_source.calls.load(Ordering::Relaxed), calls + 1);
    drop(cursor);

    let mut damaged = bytes;
    damaged[FILE_HEADER_BYTES + BLOCK_HEADER_BYTES + 1] ^= 1;
    let damaged_source = Arc::new(BytesSource {
        bytes: damaged,
        calls: AtomicU64::new(0),
    });
    let damaged = LocatorScratchSource::open(
        damaged_source,
        scratch_config(),
        data_plan,
        memory,
        read_limits(),
    )
    .unwrap();
    let mut cursor = damaged.open_cursor().unwrap();
    assert!(cursor.next_locator().is_err());
}
