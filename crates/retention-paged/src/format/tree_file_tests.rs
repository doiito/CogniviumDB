use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use cognivium_common::Result;
use cognivium_index_api::ArtifactFileEmitter;

use crate::{DataPageLocatorCursor, DataPageLocatorSource};

use super::*;

#[derive(Debug)]
struct LocatorCursor(std::vec::IntoIter<DataPageLocator>);

impl DataPageLocatorCursor for LocatorCursor {
    fn next_locator(&mut self) -> Result<Option<DataPageLocator>> {
        Ok(self.0.next())
    }
}

#[derive(Debug, Clone)]
struct LocatorSource(Arc<Mutex<Vec<DataPageLocator>>>);

impl LocatorSource {
    fn new(locators: Vec<DataPageLocator>) -> Self {
        Self(Arc::new(Mutex::new(locators)))
    }

    fn replace(&self, locators: Vec<DataPageLocator>) {
        *self.0.lock().unwrap() = locators;
    }
}

impl DataPageLocatorSource for LocatorSource {
    fn open(&self) -> Result<Box<dyn DataPageLocatorCursor>> {
        Ok(Box::new(LocatorCursor(
            self.0.lock().unwrap().clone().into_iter(),
        )))
    }
}

#[derive(Debug)]
struct AlternatingSource {
    opens: AtomicUsize,
    first: Vec<DataPageLocator>,
    second: Vec<DataPageLocator>,
}

impl DataPageLocatorSource for AlternatingSource {
    fn open(&self) -> Result<Box<dyn DataPageLocatorCursor>> {
        let open = self.opens.fetch_add(1, Ordering::Relaxed);
        let locators = if open.is_multiple_of(2) {
            self.first.clone()
        } else {
            self.second.clone()
        };
        Ok(Box::new(LocatorCursor(locators.into_iter())))
    }
}

fn key(id: usize) -> Vec<u8> {
    RetentionKey::Claim {
        tenant: "tenant".into(),
        evidence_id: "evidence".into(),
        claim_id: format!("claim-{id:04}"),
    }
    .encode()
    .unwrap()
}

fn locators(count: usize) -> Vec<DataPageLocator> {
    (0..count)
        .map(|index| DataPageLocator {
            first_key: key(index * 2),
            last_key: key(index * 2 + 1),
            offset: 128 + index as u64 * 256,
            bytes: 256,
            ordinal: index as u64 + 1,
            record_count: 2,
            page_crc: 0x1020_3040_u32.wrapping_add(index as u32),
        })
        .collect()
}

fn data_plan(count: usize) -> DataPlan {
    DataPlan {
        page_count: count as u64,
        record_count: count as u64 * 2,
        file_bytes: 128 + count as u64 * 256,
        payload_digest: [9; 32],
    }
}

fn config() -> TreeConfig {
    TreeConfig {
        table: RetentionTable::Claim,
        generation: 11,
        base_seq: 17,
        delta_seq: 19,
        node_limits: NodeLimits {
            maximum_entries: 2,
            maximum_node_bytes: 1_024,
        },
        maximum_levels: 16,
        maximum_nodes: 1_024,
        maximum_file_bytes: 1024 * 1024,
    }
}

#[test]
fn empty_tree_is_canonical_header_only() {
    let source = Arc::new(LocatorSource::new(Vec::new()));
    let data = data_plan(0);
    let plan = plan_tree(source.as_ref(), &data, config()).unwrap();
    assert_eq!(plan.node_count, 0);
    assert_eq!(plan.file_bytes, 128);
    assert_eq!(plan.payload_digest, *blake3::hash(&[]).as_bytes());
    let mut emitter = TreeStreamEmitter::new(source, data, config(), plan.clone()).unwrap();
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    assert_eq!(bytes.len(), 128);
    let header = inspect_tree_header(&bytes).unwrap();
    assert_eq!(header.node_count, 0);
    assert_eq!(header.file_bytes, 128);
    assert!(emitter.emit(&mut Vec::new()).is_err());
}

#[test]
fn multi_level_tree_is_sequential_exact_and_digest_bound() {
    let source = Arc::new(LocatorSource::new(locators(9)));
    let data = data_plan(9);
    let plan = plan_tree(source.as_ref(), &data, config()).unwrap();
    assert_eq!(plan.leaf_count, 5);
    assert_eq!(plan.node_count, 11);
    assert_eq!(plan.root_level, 3);
    let mut emitter = TreeStreamEmitter::new(source, data, config(), plan.clone()).unwrap();
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    assert_eq!(bytes.len() as u64, plan.file_bytes);
    assert_eq!(blake3::hash(&bytes[128..]).as_bytes(), &plan.payload_digest);
    let header = inspect_tree_header(&bytes[..128]).unwrap();
    assert_eq!(header.root_offset, plan.root_offset);
    assert_eq!(header.root_bytes, plan.root_bytes);
    assert_eq!(header.root_level, 3);
    assert_eq!(
        blake3::hash(&bytes).to_hex().to_string(),
        "9ee53610398f98f0d618329b5d9301c8910553e5df716b6b7515365456d3d5bd"
    );

    let mut offset = 128_usize;
    let mut ordinal = 1_u64;
    let mut leaves = Vec::new();
    while offset < bytes.len() {
        let node_bytes = u32::from_be_bytes(bytes[offset + 60..offset + 64].try_into().unwrap());
        let end = offset + node_bytes as usize;
        let node = decode_tree_node(
            &bytes[offset..end],
            RetentionTable::Claim,
            config().node_limits,
        )
        .unwrap();
        assert_eq!(node.ordinal, ordinal);
        if node.level == 0 {
            leaves.push((
                offset as u64,
                node_bytes,
                node.next_leaf_offset,
                node.next_leaf_bytes,
            ));
        }
        ordinal += 1;
        offset = end;
    }
    assert_eq!(ordinal - 1, plan.node_count);
    for pair in leaves.windows(2) {
        assert_eq!(pair[0].2, pair[1].0);
        assert_eq!(pair[0].3, pair[1].1);
    }
    assert_eq!(leaves.last().unwrap().2, 0);
    assert_eq!(leaves.last().unwrap().3, 0);
}

#[test]
fn locator_damage_and_source_drift_fail_closed() {
    let valid = locators(5);
    let mut gap = valid.clone();
    gap[2].offset += 1;
    assert!(plan_tree(&LocatorSource::new(gap), &data_plan(5), config()).is_err());
    let mut overlap = valid.clone();
    overlap[2].first_key = overlap[1].last_key.clone();
    assert!(plan_tree(&LocatorSource::new(overlap), &data_plan(5), config()).is_err());
    let mut ordinal = valid.clone();
    ordinal[2].ordinal += 1;
    assert!(plan_tree(&LocatorSource::new(ordinal), &data_plan(5), config()).is_err());

    let first = locators(9);
    let mut second = first.clone();
    for (index, locator) in second.iter_mut().enumerate() {
        locator.first_key = key(100 + index * 2);
        locator.last_key = key(101 + index * 2);
    }
    let alternating = AlternatingSource {
        opens: AtomicUsize::new(0),
        first,
        second,
    };
    assert!(plan_tree(&alternating, &data_plan(9), config()).is_err());

    let source = Arc::new(LocatorSource::new(valid.clone()));
    let plan = plan_tree(source.as_ref(), &data_plan(5), config()).unwrap();
    let mut changed = valid;
    changed[3].page_crc ^= 1;
    source.replace(changed);
    let mut emitter = TreeStreamEmitter::new(source, data_plan(5), config(), plan).unwrap();
    assert_eq!(
        emitter.emit(&mut Vec::new()).unwrap_err().code,
        "PAGED_RETENTION_CORRUPT"
    );
}

#[test]
fn header_and_writer_failures_are_detected() {
    let source = Arc::new(LocatorSource::new(locators(2)));
    let data = data_plan(2);
    let plan = plan_tree(source.as_ref(), &data, config()).unwrap();
    let mut emitter =
        TreeStreamEmitter::new(source.clone(), data.clone(), config(), plan.clone()).unwrap();
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    for offset in [0_usize, 20, 76, 100, 124] {
        let mut damaged = bytes[..128].to_vec();
        damaged[offset] ^= 1;
        assert!(inspect_tree_header(&damaged).is_err());
    }

    let mut emitter = TreeStreamEmitter::new(source, data, config(), plan).unwrap();
    let mut writer = FailingWriter { remaining: 150 };
    assert_eq!(
        emitter.emit(&mut writer).unwrap_err().code,
        "PAGED_RETENTION_STREAM_IO"
    );
    assert!(emitter.emit(&mut Vec::new()).is_err());
}

#[derive(Debug)]
struct FailingWriter {
    remaining: usize,
}

impl Write for FailingWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.remaining == 0 {
            return Err(io::Error::other("injected tree writer failure"));
        }
        let accepted = self.remaining.min(bytes.len()).min(17);
        self.remaining -= accepted;
        Ok(accepted)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
