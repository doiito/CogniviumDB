use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use cognivium_common::{Deadline, ResourceBudget, Result};
use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};

use crate::format::*;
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

struct Artifact {
    tree: Arc<BytesSource>,
    data: Arc<BytesSource>,
    tree_config: TreeConfig,
    data_config: DataConfig,
}

fn build(records: Vec<RetentionRecord>, table: RetentionTable, codec: PageCodecKey) -> Artifact {
    let data_config = DataConfig {
        table,
        generation: 101,
        base_seq: 103,
        delta_seq: 107,
        target_decoded_page_bytes: 1,
        codec,
        page_limits: PageLimits {
            maximum_records: 8,
            maximum_decoded_bytes: 4 * 1024,
            maximum_encoded_bytes: 8 * 1024,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 128,
        maximum_records: 128,
        maximum_file_bytes: 1024 * 1024,
    };
    let record_source = Arc::new(RecordSource(records));
    let codecs = PageCodecRuntime::isolated_with_builtins();
    let mut locators = Vec::new();
    let data_plan = plan_data(record_source.as_ref(), data_config, &codecs, |locator| {
        locators.push(locator);
        Ok(())
    })
    .unwrap();
    let mut data_emitter =
        DataStreamEmitter::new(record_source, data_config, codecs, data_plan.clone()).unwrap();
    let mut data = Vec::new();
    data_emitter.emit(&mut data).unwrap();

    let tree_config = TreeConfig {
        table,
        generation: data_config.generation,
        base_seq: data_config.base_seq,
        delta_seq: data_config.delta_seq,
        node_limits: NodeLimits {
            maximum_entries: 2,
            maximum_node_bytes: 4 * 1024,
        },
        maximum_levels: 16,
        maximum_nodes: 256,
        maximum_file_bytes: 1024 * 1024,
    };
    let locator_source = Arc::new(LocatorSource(locators));
    let tree_plan = plan_tree(locator_source.as_ref(), &data_plan, tree_config).unwrap();
    let mut tree_emitter =
        TreeStreamEmitter::new(locator_source, data_plan, tree_config, tree_plan).unwrap();
    let mut tree = Vec::new();
    tree_emitter.emit(&mut tree).unwrap();
    Artifact {
        tree: Arc::new(BytesSource::new(tree)),
        data: Arc::new(BytesSource::new(data)),
        tree_config,
        data_config,
    }
}

fn budget(candidates: usize) -> ResourceBudget {
    ResourceBudget::new(
        candidates,
        4 * 1024 * 1024,
        Deadline::after(Duration::from_secs(5)),
    )
}

fn tree_limits() -> TreeReadLimits {
    TreeReadLimits {
        maximum_read_calls: 256,
        maximum_read_bytes: 2 * 1024 * 1024,
    }
}

fn data_limits() -> DataReadLimits {
    DataReadLimits {
        maximum_read_calls: 256,
        maximum_read_bytes: 2 * 1024 * 1024,
    }
}

fn range_limits() -> RetentionRangeLimits {
    RetentionRangeLimits {
        maximum_pages: 128,
        maximum_records: 128,
        maximum_coalesced_pages: 16,
        maximum_coalesced_bytes: 1024 * 1024,
    }
}

fn open(
    artifact: &Artifact,
    resource: &mut ResourceBudget,
    tree_reads: &mut TreeReadSession,
    data_reads: &mut DataReadSession,
) -> (TreeIndex, DataIndex) {
    let tree = TreeIndex::open(
        artifact.tree.clone(),
        artifact.tree_config,
        resource,
        tree_reads,
    )
    .unwrap();
    let data = DataIndex::open(
        artifact.data.clone(),
        artifact.data_config,
        resource,
        data_reads,
    )
    .unwrap();
    (tree, data)
}

fn claim(tenant: &str, owner: &str, id: &str, sequence: u64) -> RetentionRecord {
    RetentionRecord::Claim {
        key: RetentionKey::Claim {
            tenant: tenant.into(),
            evidence_id: owner.into(),
            claim_id: id.into(),
        },
        value: ClaimValue {
            claim_system_from: sequence,
            eligible_for_expiry: true,
        },
    }
}

fn relationship(
    table: RetentionTable,
    tenant: &str,
    owner: &str,
    id: &str,
    sequence: u64,
) -> RetentionRecord {
    let key = match table {
        RetentionTable::Chunk => RetentionKey::Chunk {
            tenant: tenant.into(),
            artifact_id: owner.into(),
            chunk_id: id.into(),
        },
        RetentionTable::Evidence => RetentionKey::Evidence {
            tenant: tenant.into(),
            artifact_id: owner.into(),
            evidence_id: id.into(),
        },
        RetentionTable::Claim => {
            return claim(tenant, owner, id, sequence);
        }
        RetentionTable::Schedule => panic!("schedule is not a relationship table"),
    };
    match table {
        RetentionTable::Chunk => RetentionRecord::Chunk {
            key,
            value: ChunkValue {
                chunk_version: sequence,
                chunk_system_from: sequence,
            },
        },
        RetentionTable::Evidence => RetentionRecord::Evidence {
            key,
            value: EvidenceValue {
                artifact_version: sequence,
                artifact_system_from: sequence,
                evidence_system_from: sequence,
            },
        },
        _ => unreachable!(),
    }
}

fn collect(
    cursor: &mut RetentionRangeCursor<'_>,
    resource: &mut ResourceBudget,
) -> Result<Vec<RetentionRecord>> {
    let mut output = Vec::new();
    while let Some(record) = cursor.next_record(resource)? {
        output.push(record);
    }
    Ok(output)
}

#[test]
fn relationship_ranges_cross_pages_and_leaves_without_tenant_or_owner_escape() {
    for table in [
        RetentionTable::Chunk,
        RetentionTable::Evidence,
        RetentionTable::Claim,
    ] {
        for codec in [PageCodecKey::raw(), PageCodecKey::lz4_fast()] {
            let mut records = vec![relationship(table, "a", "before", "0", 1)];
            records.extend(
                (0..7).map(|id| relationship(table, "a", "owner", &id.to_string(), id + 2)),
            );
            records.push(relationship(table, "a", "z-after", "0", 20));
            records.push(relationship(table, "b", "owner", "0", 21));
            records.sort_by_key(|record| record.encode_key().unwrap());
            let artifact = build(records, table, codec);
            let mut resource = budget(32);
            let mut tree_reads = TreeReadSession::new(tree_limits()).unwrap();
            let mut data_reads = DataReadSession::new(
                data_limits(),
                PageCodecRuntime::isolated_with_builtins(),
                artifact.data_config,
            )
            .unwrap();
            let (tree, data) = open(&artifact, &mut resource, &mut tree_reads, &mut data_reads);
            let data_calls_before = artifact.data.calls.load(Ordering::Relaxed);
            let mut cursor = RetentionRangeCursor::open(
                RetentionRange::relationships(table, "a", "owner").unwrap(),
                &tree,
                &data,
                &mut resource,
                &mut tree_reads,
                &mut data_reads,
                range_limits(),
            )
            .unwrap();
            let result = collect(&mut cursor, &mut resource).unwrap();
            assert_eq!(result.len(), 7);
            assert_eq!(cursor.receipt().status, RetentionRangeStatus::UpperBound);
            assert_eq!(cursor.receipt().pages, 7);
            assert_eq!(
                artifact.data.calls.load(Ordering::Relaxed) - data_calls_before,
                1,
                "seven adjacent logical pages must use one data extent read"
            );
            assert!(cursor.receipt().leaf_transitions > 0);
            assert!(result.iter().all(|record| match record.key() {
                RetentionKey::Chunk {
                    tenant,
                    artifact_id,
                    ..
                }
                | RetentionKey::Evidence {
                    tenant,
                    artifact_id,
                    ..
                } => tenant == "a" && artifact_id == "owner",
                RetentionKey::Claim {
                    tenant,
                    evidence_id,
                    ..
                } => tenant == "a" && evidence_id == "owner",
                RetentionKey::Schedule { .. } => false,
            }));
        }
    }
}

#[test]
fn schedule_cutoff_is_inclusive_and_stays_inside_tenant() {
    let mut records = vec![
        RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "a".into(),
                retention_until: 1,
                artifact_id: "one".into(),
            },
            value: ScheduleValue {
                artifact_version: 1,
                artifact_system_from: 1,
                retention_class: "standard".into(),
                legal_hold: false,
            },
        },
        RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "a".into(),
                retention_until: 2,
                artifact_id: "two".into(),
            },
            value: ScheduleValue {
                artifact_version: 2,
                artifact_system_from: 2,
                retention_class: "standard".into(),
                legal_hold: false,
            },
        },
        RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "a".into(),
                retention_until: 3,
                artifact_id: "three".into(),
            },
            value: ScheduleValue {
                artifact_version: 3,
                artifact_system_from: 3,
                retention_class: "standard".into(),
                legal_hold: false,
            },
        },
        RetentionRecord::Schedule {
            key: RetentionKey::Schedule {
                tenant: "b".into(),
                retention_until: 1,
                artifact_id: "other".into(),
            },
            value: ScheduleValue {
                artifact_version: 4,
                artifact_system_from: 4,
                retention_class: "standard".into(),
                legal_hold: false,
            },
        },
    ];
    records.sort_by_key(|record| record.encode_key().unwrap());
    let artifact = build(records, RetentionTable::Schedule, PageCodecKey::raw());
    let mut resource = budget(8);
    let mut tree_reads = TreeReadSession::new(tree_limits()).unwrap();
    let mut data_reads = DataReadSession::new(
        data_limits(),
        PageCodecRuntime::isolated_with_builtins(),
        artifact.data_config,
    )
    .unwrap();
    let (tree, data) = open(&artifact, &mut resource, &mut tree_reads, &mut data_reads);
    let mut cursor = RetentionRangeCursor::open(
        RetentionRange::schedule_through("a", 2).unwrap(),
        &tree,
        &data,
        &mut resource,
        &mut tree_reads,
        &mut data_reads,
        range_limits(),
    )
    .unwrap();
    let result = collect(&mut cursor, &mut resource).unwrap();
    assert_eq!(result.len(), 2);
    assert!(result.iter().all(|record| match record.key() {
        RetentionKey::Schedule {
            tenant,
            retention_until,
            ..
        } => tenant == "a" && *retention_until <= 2,
        _ => false,
    }));
    drop(cursor);

    let mut continuation = RetentionRangeCursor::open(
        RetentionRange::schedule_page("a", 2, Some((1, "one"))).unwrap(),
        &tree,
        &data,
        &mut resource,
        &mut tree_reads,
        &mut data_reads,
        range_limits(),
    )
    .unwrap();
    let continued = collect(&mut continuation, &mut resource).unwrap();
    assert_eq!(continued.len(), 1);
    assert!(matches!(
        continued[0].key(),
        RetentionKey::Schedule { artifact_id, .. } if artifact_id == "two"
    ));
}

#[test]
fn exact_gap_finishes_without_data_page_io_and_limits_fail_closed() {
    let records = vec![claim("a", "owner", "a", 1), claim("a", "owner", "c", 2)];
    let artifact = build(records, RetentionTable::Claim, PageCodecKey::raw());
    let mut resource = budget(8);
    let mut tree_reads = TreeReadSession::new(tree_limits()).unwrap();
    let mut data_reads = DataReadSession::new(
        data_limits(),
        PageCodecRuntime::isolated_with_builtins(),
        artifact.data_config,
    )
    .unwrap();
    let (tree, data) = open(&artifact, &mut resource, &mut tree_reads, &mut data_reads);
    let data_calls = artifact.data.calls.load(Ordering::Relaxed);
    let missing = RetentionKey::Claim {
        tenant: "a".into(),
        evidence_id: "owner".into(),
        claim_id: "b".into(),
    };
    {
        let mut cursor = RetentionRangeCursor::open(
            RetentionRange::exact(&missing).unwrap(),
            &tree,
            &data,
            &mut resource,
            &mut tree_reads,
            &mut data_reads,
            range_limits(),
        )
        .unwrap();
        assert!(cursor.next_record(&mut resource).unwrap().is_none());
        assert_eq!(cursor.receipt().pages, 0);
    }
    assert_eq!(artifact.data.calls.load(Ordering::Relaxed), data_calls);

    let mut cursor = RetentionRangeCursor::open(
        RetentionRange::relationships(RetentionTable::Claim, "a", "owner").unwrap(),
        &tree,
        &data,
        &mut resource,
        &mut tree_reads,
        &mut data_reads,
        RetentionRangeLimits {
            maximum_pages: 1,
            maximum_records: 8,
            maximum_coalesced_pages: 1,
            maximum_coalesced_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    assert!(cursor.next_record(&mut resource).unwrap().is_some());
    assert!(cursor.next_record(&mut resource).is_err());
    assert_eq!(cursor.receipt().pages, 1);
}

#[test]
fn coalesced_limits_reject_before_data_payload_io() {
    let records = vec![claim("a", "owner", "a", 1)];
    let artifact = build(records, RetentionTable::Claim, PageCodecKey::raw());
    let mut resource = budget(8);
    let mut tree_reads = TreeReadSession::new(tree_limits()).unwrap();
    let mut data_reads = DataReadSession::new(
        data_limits(),
        PageCodecRuntime::isolated_with_builtins(),
        artifact.data_config,
    )
    .unwrap();
    let (tree, data) = open(&artifact, &mut resource, &mut tree_reads, &mut data_reads);
    let calls = artifact.data.calls.load(Ordering::Relaxed);
    let mut cursor = RetentionRangeCursor::open(
        RetentionRange::relationships(RetentionTable::Claim, "a", "owner").unwrap(),
        &tree,
        &data,
        &mut resource,
        &mut tree_reads,
        &mut data_reads,
        RetentionRangeLimits {
            maximum_pages: 8,
            maximum_records: 8,
            maximum_coalesced_pages: 8,
            maximum_coalesced_bytes: 1,
        },
    )
    .unwrap();
    assert!(cursor.next_record(&mut resource).is_err());
    assert_eq!(artifact.data.calls.load(Ordering::Relaxed), calls);

    assert!(
        RetentionRangeLimits {
            maximum_pages: 1,
            maximum_records: 1,
            maximum_coalesced_pages: 2,
            maximum_coalesced_bytes: 1,
        }
        .validate()
        .is_err()
    );
}

#[test]
fn invalid_ranges_and_identity_mismatch_reject_before_query_io() {
    assert!(RetentionRange::schedule_through("", 1).is_err());
    assert!(RetentionRange::schedule_through("tenant", 0).is_err());
    assert!(RetentionRange::relationships(RetentionTable::Schedule, "tenant", "owner").is_err());
    let artifact = build(
        vec![claim("a", "owner", "a", 1)],
        RetentionTable::Claim,
        PageCodecKey::raw(),
    );
    let mut resource = budget(8);
    let mut tree_reads = TreeReadSession::new(tree_limits()).unwrap();
    let mut data_reads = DataReadSession::new(
        data_limits(),
        PageCodecRuntime::isolated_with_builtins(),
        artifact.data_config,
    )
    .unwrap();
    let (tree, data) = open(&artifact, &mut resource, &mut tree_reads, &mut data_reads);
    let calls = artifact.tree.calls.load(Ordering::Relaxed);
    assert!(
        RetentionRangeCursor::open(
            RetentionRange::schedule_through("a", 1).unwrap(),
            &tree,
            &data,
            &mut resource,
            &mut tree_reads,
            &mut data_reads,
            range_limits(),
        )
        .is_err()
    );
    assert_eq!(artifact.tree.calls.load(Ordering::Relaxed), calls);
}

#[test]
fn record_and_candidate_limits_never_return_an_excess_record() {
    let records = vec![claim("a", "owner", "a", 1), claim("a", "owner", "b", 2)];
    let artifact = build(records, RetentionTable::Claim, PageCodecKey::raw());
    let mut resource = budget(8);
    let mut tree_reads = TreeReadSession::new(tree_limits()).unwrap();
    let mut data_reads = DataReadSession::new(
        data_limits(),
        PageCodecRuntime::isolated_with_builtins(),
        artifact.data_config,
    )
    .unwrap();
    let (tree, data) = open(&artifact, &mut resource, &mut tree_reads, &mut data_reads);
    let mut cursor = RetentionRangeCursor::open(
        RetentionRange::relationships(RetentionTable::Claim, "a", "owner").unwrap(),
        &tree,
        &data,
        &mut resource,
        &mut tree_reads,
        &mut data_reads,
        RetentionRangeLimits {
            maximum_pages: 8,
            maximum_records: 1,
            maximum_coalesced_pages: 8,
            maximum_coalesced_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    let record_limited_calls = artifact.data.calls.load(Ordering::Relaxed);
    assert!(cursor.next_record(&mut resource).unwrap().is_some());
    assert!(cursor.next_record(&mut resource).is_err());
    assert_eq!(cursor.receipt().records, 1);
    assert_eq!(
        artifact.data.calls.load(Ordering::Relaxed),
        record_limited_calls + 1
    );
    drop(cursor);

    let mut resource = budget(1);
    let mut cursor = RetentionRangeCursor::open(
        RetentionRange::relationships(RetentionTable::Claim, "a", "owner").unwrap(),
        &tree,
        &data,
        &mut resource,
        &mut tree_reads,
        &mut data_reads,
        range_limits(),
    )
    .unwrap();
    let candidate_limited_calls = artifact.data.calls.load(Ordering::Relaxed);
    assert!(cursor.next_record(&mut resource).unwrap().is_some());
    assert!(cursor.next_record(&mut resource).is_err());
    assert_eq!(cursor.receipt().records, 1);
    assert_eq!(
        artifact.data.calls.load(Ordering::Relaxed),
        candidate_limited_calls + 1
    );
    drop(cursor);

    let mut resource = budget(0);
    let mut cursor = RetentionRangeCursor::open(
        RetentionRange::relationships(RetentionTable::Claim, "a", "owner").unwrap(),
        &tree,
        &data,
        &mut resource,
        &mut tree_reads,
        &mut data_reads,
        range_limits(),
    )
    .unwrap();
    let zero_candidate_calls = artifact.data.calls.load(Ordering::Relaxed);
    assert_eq!(
        cursor.next_record(&mut resource).unwrap_err().code,
        "BUDGET_EXCEEDED"
    );
    assert_eq!(
        artifact.data.calls.load(Ordering::Relaxed),
        zero_candidate_calls
    );
}

#[test]
fn deterministic_closed_ranges_match_btree_oracle() {
    let records: Vec<_> = (0..40)
        .map(|id| claim("tenant", "owner", &format!("claim-{id:04}"), id + 1))
        .collect();
    let oracle: BTreeMap<_, _> = records
        .iter()
        .cloned()
        .map(|record| (record.encode_key().unwrap(), record))
        .collect();
    let artifact = build(records, RetentionTable::Claim, PageCodecKey::lz4_fast());
    let keys: Vec<_> = oracle.values().map(|record| record.key().clone()).collect();
    let mut state = 0x9e37_79b9_u32;
    for _ in 0..32 {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let first = state as usize % keys.len();
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        let last = first + state as usize % (keys.len() - first);
        let first_bytes = keys[first].encode().unwrap();
        let last_bytes = keys[last].encode().unwrap();
        let expected: Vec<_> = oracle
            .range(first_bytes..=last_bytes)
            .map(|(_, record)| record.clone())
            .collect();

        let mut resource = budget(64);
        let mut tree_reads = TreeReadSession::new(tree_limits()).unwrap();
        let mut data_reads = DataReadSession::new(
            data_limits(),
            PageCodecRuntime::isolated_with_builtins(),
            artifact.data_config,
        )
        .unwrap();
        let (tree, data) = open(&artifact, &mut resource, &mut tree_reads, &mut data_reads);
        let mut cursor = RetentionRangeCursor::open(
            RetentionRange::closed(&keys[first], &keys[last]).unwrap(),
            &tree,
            &data,
            &mut resource,
            &mut tree_reads,
            &mut data_reads,
            range_limits(),
        )
        .unwrap();
        assert_eq!(collect(&mut cursor, &mut resource).unwrap(), expected);
    }
}
