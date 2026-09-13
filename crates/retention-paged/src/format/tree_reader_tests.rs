use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};

use crate::{DataPageLocatorCursor, DataPageLocatorSource};

use super::*;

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

#[derive(Debug)]
struct BytesSource {
    bytes: Vec<u8>,
    calls: AtomicU64,
}

impl BytesSource {
    fn new(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            calls: AtomicU64::new(0),
        }
    }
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
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "range overflow"))?;
        output.copy_from_slice(
            self.bytes
                .get(start..end)
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "short source"))?,
        );
        Ok(())
    }
}

fn key(id: &str) -> Vec<u8> {
    RetentionKey::Claim {
        tenant: "tenant".into(),
        evidence_id: "evidence".into(),
        claim_id: id.into(),
    }
    .encode()
    .unwrap()
}

fn locator(index: usize) -> DataPageLocator {
    DataPageLocator {
        first_key: key(&format!("claim-{:04}", index * 2)),
        last_key: key(&format!("claim-{:04}", index * 2 + 1)),
        offset: 128 + index as u64 * 256,
        bytes: 256,
        ordinal: index as u64 + 1,
        record_count: 2,
        page_crc: 0x7080_9000_u32.wrapping_add(index as u32),
    }
}

fn config() -> TreeConfig {
    TreeConfig {
        table: RetentionTable::Claim,
        generation: 31,
        base_seq: 41,
        delta_seq: 43,
        node_limits: NodeLimits {
            maximum_entries: 2,
            maximum_node_bytes: 1_024,
        },
        maximum_levels: 16,
        maximum_nodes: 1_024,
        maximum_file_bytes: 1024 * 1024,
    }
}

fn tree(count: usize) -> (Vec<u8>, DataPlan) {
    let locators: Vec<_> = (0..count).map(locator).collect();
    let data = DataPlan {
        page_count: count as u64,
        record_count: count as u64 * 2,
        file_bytes: 128 + count as u64 * 256,
        payload_digest: [7; 32],
    };
    let source = Arc::new(LocatorSource(locators));
    let plan = plan_tree(source.as_ref(), &data, config()).unwrap();
    let mut emitter = TreeStreamEmitter::new(source, data.clone(), config(), plan).unwrap();
    let mut bytes = Vec::new();
    emitter.emit(&mut bytes).unwrap();
    (bytes, data)
}

fn budget(bytes: u64) -> ResourceBudget {
    ResourceBudget::new(100, bytes, Deadline::after(Duration::from_secs(5)))
}

fn read_limits() -> TreeReadLimits {
    TreeReadLimits {
        maximum_read_calls: 32,
        maximum_read_bytes: 32 * 1024,
    }
}

#[test]
fn root_is_pinned_and_lower_bound_descends_exact_full_key_fences() {
    let (bytes, _) = tree(9);
    let source = Arc::new(BytesSource::new(bytes));
    let mut resource = budget(32 * 1024);
    let mut reads = TreeReadSession::new(read_limits()).unwrap();
    let index = TreeIndex::open(source.clone(), config(), &mut resource, &mut reads).unwrap();
    assert_eq!(source.calls.load(Ordering::Relaxed), 2);
    assert_eq!(reads.receipt().read_calls, 2);
    assert_eq!(reads.receipt().branch_nodes, 1);

    for id in [0_usize, 1, 7, 17] {
        let page = index
            .lower_bound(&key(&format!("claim-{id:04}")), &mut resource, &mut reads)
            .unwrap()
            .unwrap();
        assert_eq!(page.ordinal, id as u64 / 2 + 1);
    }
    assert_eq!(
        index
            .lower_bound(&key("claim-00015"), &mut resource, &mut reads)
            .unwrap()
            .unwrap()
            .ordinal,
        2
    );
    assert!(
        index
            .lower_bound(&[0], &mut resource, &mut reads)
            .unwrap()
            .is_some_and(|page| page.ordinal == 1)
    );
    assert!(
        index
            .lower_bound(&[0xff], &mut resource, &mut reads)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        source.calls.load(Ordering::Relaxed),
        reads.receipt().read_calls
    );
}

#[test]
fn final_leaf_successor_forgery_fails_before_following_the_range() {
    let (mut bytes, _) = tree(2);
    let header = inspect_tree_header(&bytes[..128]).unwrap();
    let start = header.root_offset as usize;
    let end = start + header.root_bytes as usize;
    let mut root = decode_tree_node(
        &bytes[start..end],
        RetentionTable::Claim,
        config().node_limits,
    )
    .unwrap();
    root.next_leaf_offset = header.file_bytes;
    root.next_leaf_bytes = 1;
    let damaged = encode_tree_node(&root, config().node_limits).unwrap();
    assert_eq!(damaged.len(), end - start);
    bytes[start..end].copy_from_slice(&damaged);

    let source = Arc::new(BytesSource::new(bytes));
    let mut resource = budget(32 * 1024);
    let mut reads = TreeReadSession::new(read_limits()).unwrap();
    let index = TreeIndex::open(source.clone(), config(), &mut resource, &mut reads).unwrap();
    let mut cursor = index
        .leaf_cursor(&key("claim-0000"), &mut resource, &mut reads)
        .unwrap();
    assert!(
        cursor
            .next_locator(&mut resource, &mut reads)
            .unwrap()
            .is_some()
    );
    assert!(
        cursor
            .next_locator(&mut resource, &mut reads)
            .unwrap()
            .is_some()
    );
    let calls = source.calls.load(Ordering::Relaxed);
    assert!(cursor.next_locator(&mut resource, &mut reads).is_err());
    assert_eq!(source.calls.load(Ordering::Relaxed), calls);
}

#[test]
fn leaf_cursor_crosses_physical_leaves_without_repeating_pages() {
    let (bytes, _) = tree(9);
    let source = Arc::new(BytesSource::new(bytes));
    let mut resource = budget(64 * 1024);
    let mut reads = TreeReadSession::new(TreeReadLimits {
        maximum_read_calls: 64,
        maximum_read_bytes: 64 * 1024,
    })
    .unwrap();
    let index = TreeIndex::open(source, config(), &mut resource, &mut reads).unwrap();
    let mut cursor = index
        .leaf_cursor(&key("claim-0003"), &mut resource, &mut reads)
        .unwrap();
    let mut ordinals = Vec::new();
    while let Some(locator) = cursor.next_locator(&mut resource, &mut reads).unwrap() {
        ordinals.push(locator.ordinal);
    }
    assert_eq!(ordinals, (2..=9).collect::<Vec<_>>());
    assert_eq!(reads.receipt().leaf_transitions, 4);
}

#[test]
fn caller_and_provider_budgets_fail_before_the_next_source_read() {
    let (bytes, _) = tree(9);
    let source = Arc::new(BytesSource::new(bytes.clone()));
    let mut too_small = budget(127);
    let mut reads = TreeReadSession::new(read_limits()).unwrap();
    assert!(TreeIndex::open(source.clone(), config(), &mut too_small, &mut reads).is_err());
    assert_eq!(source.calls.load(Ordering::Relaxed), 0);
    assert_eq!(reads.receipt().read_calls, 0);

    let source = Arc::new(BytesSource::new(bytes));
    let mut resource = budget(32 * 1024);
    let mut reads = TreeReadSession::new(TreeReadLimits {
        maximum_read_calls: 2,
        maximum_read_bytes: 32 * 1024,
    })
    .unwrap();
    let index = TreeIndex::open(source.clone(), config(), &mut resource, &mut reads).unwrap();
    assert!(
        index
            .lower_bound(&key("claim-0000"), &mut resource, &mut reads)
            .is_err()
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 2);
}

#[test]
fn child_corruption_and_identity_mismatch_fail_closed() {
    let (mut bytes, _) = tree(9);
    let header = inspect_tree_header(&bytes[..128]).unwrap();
    let root_start = header.root_offset as usize;
    let root_end = root_start + header.root_bytes as usize;
    let root = decode_tree_node(
        &bytes[root_start..root_end],
        RetentionTable::Claim,
        config().node_limits,
    )
    .unwrap();
    let child_offset = root.entries[0].offset as usize;
    bytes[child_offset + 100] ^= 1;
    let source = Arc::new(BytesSource::new(bytes));
    let mut resource = budget(32 * 1024);
    let mut reads = TreeReadSession::new(read_limits()).unwrap();
    let index = TreeIndex::open(source, config(), &mut resource, &mut reads).unwrap();
    assert!(
        index
            .lower_bound(&key("claim-0000"), &mut resource, &mut reads)
            .is_err()
    );

    let (bytes, _) = tree(2);
    let source = Arc::new(BytesSource::new(bytes));
    let mut wrong = config();
    wrong.generation += 1;
    let mut resource = budget(32 * 1024);
    let mut reads = TreeReadSession::new(read_limits()).unwrap();
    assert!(TreeIndex::open(source, wrong, &mut resource, &mut reads).is_err());
}

#[test]
fn empty_tree_never_reads_a_root() {
    let (bytes, _) = tree(0);
    let source = Arc::new(BytesSource::new(bytes));
    let mut resource = budget(1024);
    let mut reads = TreeReadSession::new(read_limits()).unwrap();
    let index = TreeIndex::open(source.clone(), config(), &mut resource, &mut reads).unwrap();
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
    assert!(
        index
            .lower_bound(&key("claim-0000"), &mut resource, &mut reads)
            .unwrap()
            .is_none()
    );
    assert_eq!(source.calls.load(Ordering::Relaxed), 1);
}
