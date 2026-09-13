use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cognivium_common::{Result, SharedMemoryBudget, checksum};
use cognivium_index_api::ArtifactFileEmitter;
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};

use crate::format::{
    ClaimValue, DataConfig, DataPageLocator, PageLimits, RetentionKey, RetentionRecord,
    RetentionTable, plan_data,
};
use crate::{RetentionRecordCursor, RetentionRecordSource};

use super::LocatorScratchEmitter;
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
