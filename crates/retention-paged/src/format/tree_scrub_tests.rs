use std::io;
use std::sync::Arc;
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result, checksum};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};

use crate::{
    DataPageLocatorCursor, DataPageLocatorSource, RetentionRecordCursor, RetentionRecordSource,
};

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
struct LocatorCursor(std::vec::IntoIter<DataPageLocator>);

impl DataPageLocatorCursor for LocatorCursor {
    fn next_locator(&mut self) -> Result<Option<DataPageLocator>> {
        Ok(self.0.next())
    }
}

#[derive(Debug)]
struct LocatorSource(Vec<DataPageLocator>);

impl DataPageLocatorSource for LocatorSource {
    fn open(&self) -> Result<Box<dyn DataPageLocatorCursor>> {
        Ok(Box::new(LocatorCursor(self.0.clone().into_iter())))
    }
}

#[derive(Debug, Clone)]
struct BytesSource(Vec<u8>);

impl ArtifactByteSource for BytesSource {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
        let start = offset as usize;
        let end = start
            .checked_add(output.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflow"))?;
        output.copy_from_slice(
            self.0
                .get(start..end)
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short source"))?,
        );
        Ok(())
    }
}

fn record(index: usize) -> RetentionRecord {
    RetentionRecord::Claim {
        key: RetentionKey::Claim {
            tenant: "tenant".into(),
            evidence_id: "evidence".into(),
            claim_id: format!("claim-{index:04}"),
        },
        value: ClaimValue {
            claim_system_from: index as u64 + 1,
            eligible_for_expiry: true,
        },
    }
}

fn data_config(codec: PageCodecKey) -> DataConfig {
    DataConfig {
        table: RetentionTable::Claim,
        generation: 71,
        base_seq: 73,
        delta_seq: 79,
        target_decoded_page_bytes: 64,
        codec,
        page_limits: PageLimits {
            maximum_records: 4,
            maximum_decoded_bytes: 1_024,
            maximum_encoded_bytes: 2_048,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 64,
        maximum_records: 128,
        maximum_file_bytes: 1024 * 1024,
    }
}

fn tree_config() -> TreeConfig {
    TreeConfig {
        table: RetentionTable::Claim,
        generation: 71,
        base_seq: 73,
        delta_seq: 79,
        node_limits: NodeLimits {
            maximum_entries: 2,
            maximum_node_bytes: 1_024,
        },
        maximum_levels: 16,
        maximum_nodes: 1_024,
        maximum_file_bytes: 1024 * 1024,
    }
}

fn artifacts(codec: PageCodecKey, count: usize) -> (Vec<u8>, Vec<u8>) {
    let records: Vec<_> = (0..count).map(record).collect();
    let records = Arc::new(RecordSource(records));
    let runtime = PageCodecRuntime::isolated_with_builtins();
    let mut locators = Vec::new();
    let data_plan = plan_data(records.as_ref(), data_config(codec), &runtime, |locator| {
        locators.push(locator);
        Ok(())
    })
    .unwrap();
    let mut data_emitter = DataStreamEmitter::new(
        records,
        data_config(codec),
        runtime.clone(),
        data_plan.clone(),
    )
    .unwrap();
    let mut data = Vec::new();
    data_emitter.emit(&mut data).unwrap();

    let locators = Arc::new(LocatorSource(locators));
    let tree_plan = plan_tree(locators.as_ref(), &data_plan, tree_config()).unwrap();
    let mut tree_emitter =
        TreeStreamEmitter::new(locators, data_plan, tree_config(), tree_plan).unwrap();
    let mut tree = Vec::new();
    tree_emitter.emit(&mut tree).unwrap();
    (tree, data)
}

fn limits() -> (TreeReadLimits, DataReadLimits) {
    (
        TreeReadLimits {
            maximum_read_calls: 10_000,
            maximum_read_bytes: 64 * 1024 * 1024,
        },
        DataReadLimits {
            maximum_read_calls: 10_000,
            maximum_read_bytes: 64 * 1024 * 1024,
        },
    )
}

fn budget(bytes: u64) -> ResourceBudget {
    ResourceBudget::new(10_000, bytes, Deadline::after(Duration::from_secs(10)))
}

fn scrub(
    tree: Vec<u8>,
    data: Vec<u8>,
    codec: PageCodecKey,
) -> Result<RetentionFilePairScrubReport> {
    let (tree_limits, data_limits) = limits();
    scrub_retention_files(
        Arc::new(BytesSource(tree)),
        Arc::new(BytesSource(data)),
        PageCodecRuntime::isolated_with_builtins(),
        RetentionScrubConfig {
            tree: tree_config(),
            data: data_config(codec),
            tree_reads: tree_limits,
            data_reads: data_limits,
        },
        &mut budget(128 * 1024 * 1024),
    )
}

#[test]
fn full_scrub_proves_empty_and_multilevel_raw_lz4_files() {
    let (tree, data) = artifacts(PageCodecKey::raw(), 0);
    let report = scrub(tree, data, PageCodecKey::raw()).unwrap();
    assert!(report.full_file_pair);
    assert_eq!(report.checked_nodes, 0);

    for codec in [PageCodecKey::raw(), PageCodecKey::lz4_fast()] {
        let (tree, data) = artifacts(codec, 9);
        let report = scrub(tree, data, codec).unwrap();
        assert!(report.full_file_pair);
        assert_eq!(report.checked_records, 9);
        assert!(report.checked_pages > 1);
        assert!(report.checked_nodes > report.checked_leaves);
        assert!(report.tree_passes > 1);
    }
}

#[test]
fn cold_data_damage_and_budget_exhaustion_never_report_full() {
    let (tree, mut data) = artifacts(PageCodecKey::raw(), 9);
    *data.last_mut().unwrap() ^= 1;
    assert!(scrub(tree, data, PageCodecKey::raw()).is_err());

    let (tree, data) = artifacts(PageCodecKey::raw(), 9);
    let (tree_limits, data_limits) = limits();
    let error = scrub_retention_files(
        Arc::new(BytesSource(tree)),
        Arc::new(BytesSource(data)),
        PageCodecRuntime::isolated_with_builtins(),
        RetentionScrubConfig {
            tree: tree_config(),
            data: data_config(PageCodecKey::raw()),
            tree_reads: tree_limits,
            data_reads: data_limits,
        },
        &mut budget(256),
    )
    .unwrap_err();
    assert_eq!(error.code, "BUDGET_EXCEEDED");
}

#[test]
fn recomputed_outer_digest_cannot_hide_wrong_parent_child_crc() {
    let (mut tree, data) = artifacts(PageCodecKey::raw(), 9);
    let header = inspect_tree_header(&tree[..128]).unwrap();
    let start = header.root_offset as usize;
    let end = start + header.root_bytes as usize;
    let mut root = decode_tree_node(
        &tree[start..end],
        RetentionTable::Claim,
        tree_config().node_limits,
    )
    .unwrap();
    root.entries[0].child_crc ^= 1;
    let encoded = encode_tree_node(&root, tree_config().node_limits).unwrap();
    assert_eq!(encoded.len(), end - start);
    tree[start..end].copy_from_slice(&encoded);
    refresh_tree_header(&mut tree);
    assert!(scrub(tree, data, PageCodecKey::raw()).is_err());
}

fn refresh_tree_header(tree: &mut [u8]) {
    let digest = *blake3::hash(&tree[128..]).as_bytes();
    tree[92..124].copy_from_slice(&digest);
    tree[124..128].fill(0);
    let crc = checksum::hash(&tree[..128]);
    tree[124..128].copy_from_slice(&crc.to_be_bytes());
}
