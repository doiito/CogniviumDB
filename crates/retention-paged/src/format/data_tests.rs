use std::sync::{Arc, Mutex};

use cognivium_common::{Result, StableError};
use cognivium_index_api::ArtifactFileEmitter;
use cognivium_page_codec::{
    PageCodecDecoderPool, PageCodecKey, PageCodecRegistry, PageCodecRuntime,
};

use crate::{RetentionRecordCursor, RetentionRecordSource};

use super::*;

#[derive(Debug, Clone)]
struct VecSource(Vec<RetentionRecord>);

#[derive(Debug)]
struct VecCursor(std::vec::IntoIter<RetentionRecord>);

impl RetentionRecordCursor for VecCursor {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>> {
        Ok(self.0.next())
    }
}

impl RetentionRecordSource for VecSource {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>> {
        Ok(Box::new(VecCursor(self.0.clone().into_iter())))
    }
}

#[derive(Debug)]
struct ChangingSource {
    opens: Mutex<usize>,
    first: Vec<RetentionRecord>,
    second: Vec<RetentionRecord>,
}

impl RetentionRecordSource for ChangingSource {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>> {
        let mut opens = self
            .opens
            .lock()
            .map_err(|_| StableError::new("LOCK_POISONED", "test source lock poisoned"))?;
        let records = if *opens == 0 {
            self.first.clone()
        } else {
            self.second.clone()
        };
        *opens += 1;
        Ok(Box::new(VecCursor(records.into_iter())))
    }
}

fn record(id: &str, system_from: u64) -> RetentionRecord {
    RetentionRecord::Claim {
        key: RetentionKey::Claim {
            tenant: "tenant".into(),
            evidence_id: "evidence".into(),
            claim_id: id.into(),
        },
        value: ClaimValue {
            claim_system_from: system_from,
            eligible_for_expiry: true,
        },
    }
}

fn records() -> Vec<RetentionRecord> {
    vec![
        record("claim-a", 1),
        record("claim-b", 2),
        record("claim-c", 3),
    ]
}

fn config(codec: PageCodecKey) -> DataConfig {
    DataConfig {
        table: RetentionTable::Claim,
        generation: 3,
        base_seq: 5,
        delta_seq: 8,
        target_decoded_page_bytes: 64,
        codec,
        page_limits: PageLimits {
            maximum_records: 4,
            maximum_decoded_bytes: 1_024,
            maximum_encoded_bytes: 2_048,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 8,
        maximum_records: 16,
        maximum_file_bytes: 64 * 1_024,
    }
}

#[test]
fn two_pass_data_stream_emits_exact_header_pages_and_locators() {
    for codec in [PageCodecKey::raw(), PageCodecKey::lz4_fast()] {
        let source = Arc::new(VecSource(records()));
        let runtime = PageCodecRuntime::isolated_with_builtins();
        let mut locators = Vec::new();
        let plan = plan_data(source.as_ref(), config(codec), &runtime, |locator| {
            locators.push(locator);
            Ok(())
        })
        .unwrap();
        assert_eq!(plan.page_count, 3);
        assert_eq!(plan.record_count, 3);
        assert_eq!(locators.len(), 3);
        assert!(locators.windows(2).all(|pair| {
            pair[0].last_key < pair[1].first_key
                && pair[0].offset + u64::from(pair[0].bytes) == pair[1].offset
        }));

        let mut emitter =
            DataStreamEmitter::new(source, config(codec), runtime.clone(), plan.clone()).unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        assert_eq!(bytes.len() as u64, plan.file_bytes);
        assert!(emitter.emit(&mut Vec::new()).is_err());
        let header = inspect_data_header(&bytes[..128]).unwrap();
        assert_eq!(header.table, RetentionTable::Claim);
        assert_eq!(header.page_count, 3);
        assert_eq!(header.payload_digest, plan.payload_digest);
        assert_eq!(blake3::hash(&bytes[128..]).as_bytes(), &plan.payload_digest);

        let registry = Arc::new(PageCodecRegistry::with_builtins());
        let mut decoders = PageCodecDecoderPool::new(registry);
        let decoded: Vec<_> = locators
            .iter()
            .map(|locator| {
                let start = locator.offset as usize;
                let end = start + locator.bytes as usize;
                decode_page(
                    &bytes[start..end],
                    RetentionTable::Claim,
                    locator.ordinal,
                    config(codec).page_limits,
                    &mut decoders,
                )
                .unwrap()
                .records
                .into_iter()
                .next()
                .unwrap()
            })
            .collect();
        assert_eq!(decoded, records());
    }
}

#[test]
fn record_limit_splits_short_records_without_losing_order_or_bypassing_total_page_cap() {
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let source = Arc::new(VecSource(records()));
    for codec in [PageCodecKey::raw(), PageCodecKey::lz4_fast()] {
        let mut layout = config(codec);
        layout.target_decoded_page_bytes = layout.page_limits.maximum_decoded_bytes;
        layout.page_limits.maximum_records = 2;
        let mut locators = Vec::new();
        let plan = plan_data(source.as_ref(), layout, &runtime, |locator| {
            locators.push(locator);
            Ok(())
        })
        .unwrap();
        assert_eq!(plan.page_count, 2);
        assert_eq!(plan.record_count, 3);
        assert_eq!(locators[0].record_count, 2);
        assert_eq!(locators[1].record_count, 1);
        let mut bytes = Vec::new();
        DataStreamEmitter::new(source.clone(), layout, runtime.clone(), plan)
            .unwrap()
            .emit(&mut bytes)
            .unwrap();
        let mut decoders = PageCodecDecoderPool::new(Arc::new(PageCodecRegistry::with_builtins()));
        let mut decoded = Vec::new();
        for locator in locators {
            let start = locator.offset as usize;
            let end = start + locator.bytes as usize;
            decoded.extend(
                decode_page(
                    &bytes[start..end],
                    layout.table,
                    locator.ordinal,
                    layout.page_limits,
                    &mut decoders,
                )
                .unwrap()
                .records,
            );
        }
        assert_eq!(decoded, records());
        layout.maximum_pages = 1;
        assert_eq!(
            plan_data(source.as_ref(), layout, &runtime, |_| Ok(()))
                .unwrap_err()
                .code,
            "PAGED_RETENTION_LIMIT"
        );
    }
}

#[test]
fn empty_data_file_is_canonical_and_source_change_fails_emission() {
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let empty = Arc::new(VecSource(Vec::new()));
    let plan = plan_data(
        empty.as_ref(),
        config(PageCodecKey::raw()),
        &runtime,
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(plan.file_bytes, 128);
    assert_eq!(plan.payload_digest, *blake3::hash(&[]).as_bytes());
    let mut emitter =
        DataStreamEmitter::new(empty, config(PageCodecKey::raw()), runtime.clone(), plan).unwrap();
    let mut output = Vec::new();
    emitter.emit(&mut output).unwrap();
    assert_eq!(output.len(), 128);

    let changing = Arc::new(ChangingSource {
        opens: Mutex::new(0),
        first: records(),
        second: vec![record("claim-a", 9)],
    });
    let plan = plan_data(
        changing.as_ref(),
        config(PageCodecKey::raw()),
        &runtime,
        |_| Ok(()),
    )
    .unwrap();
    let mut emitter =
        DataStreamEmitter::new(changing, config(PageCodecKey::raw()), runtime, plan).unwrap();
    assert_eq!(
        emitter.emit(&mut Vec::new()).unwrap_err().code,
        "PAGED_RETENTION_CORRUPT"
    );
}

#[test]
fn data_stream_rejects_global_order_shape_callback_and_header_corruption() {
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let reversed = VecSource(vec![record("claim-b", 2), record("claim-a", 1)]);
    assert!(plan_data(&reversed, config(PageCodecKey::raw()), &runtime, |_| Ok(())).is_err());
    let error = plan_data(
        &VecSource(records()),
        config(PageCodecKey::raw()),
        &runtime,
        |_| Err(StableError::new("LOCATOR_STOP", "test callback stopped")),
    )
    .unwrap_err();
    assert_eq!(error.code, "LOCATOR_STOP");

    let source = Arc::new(VecSource(records()));
    let plan = plan_data(
        source.as_ref(),
        config(PageCodecKey::raw()),
        &runtime,
        |_| Ok(()),
    )
    .unwrap();
    let mut emitter =
        DataStreamEmitter::new(source, config(PageCodecKey::raw()), runtime, plan).unwrap();
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    for offset in [0_usize, 20, 112, 127] {
        let mut header = bytes[..128].to_vec();
        header[offset] ^= 1;
        assert!(inspect_data_header(&header).is_err());
    }
}

#[test]
fn data_configuration_and_codec_admission_precede_source_open() {
    let source = ChangingSource {
        opens: Mutex::new(0),
        first: records(),
        second: records(),
    };
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let mut invalid = config(PageCodecKey::raw());
    invalid.page_limits.maximum_decoded_bytes = 0;
    assert!(plan_data(&source, invalid, &runtime, |_| Ok(())).is_err());
    assert_eq!(*source.opens.lock().unwrap(), 0);

    let unavailable = config(PageCodecKey::new(9_999, 1));
    assert!(plan_data(&source, unavailable, &runtime, |_| Ok(())).is_err());
    assert_eq!(*source.opens.lock().unwrap(), 0);
}
