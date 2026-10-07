use std::sync::Arc;

use cognivium_common::{Deadline, Result, StableError};
use cognivium_retention_api::delta::{RetentionDeltaBatch, RetentionDeltaMutation};
use cognivium_retention_api::source::{
    RetentionExternalRecordSink, RetentionExternalRecordSource, RetentionRecordCursor,
    RetentionRecordSource,
};
use cognivium_retention_api::{ClaimValue, RetentionKey, RetentionRecord, RetentionTable};
use cognivium_types::CommitSeq;

#[derive(Debug)]
struct LogicalSource;

fn record() -> RetentionRecord {
    RetentionRecord::Claim {
        key: RetentionKey::Claim {
            tenant: "t".into(),
            evidence_id: "e".into(),
            claim_id: "c".into(),
        },
        value: ClaimValue {
            claim_system_from: 1,
            eligible_for_expiry: true,
        },
    }
}

impl RetentionExternalRecordSource for LogicalSource {
    fn scan(&self, deadline: Deadline, sink: &mut RetentionExternalRecordSink<'_>) -> Result<()> {
        for _ in 0..2 {
            deadline.check()?;
            if !sink(record())? {
                break;
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Cursor(Option<RetentionRecord>);

impl RetentionRecordCursor for Cursor {
    fn next_record(&mut self) -> Result<Option<RetentionRecord>> {
        Ok(self.0.take())
    }
}

impl RetentionRecordSource for LogicalSource {
    fn open(&self) -> Result<Box<dyn RetentionRecordCursor>> {
        Ok(Box::new(Cursor(Some(record()))))
    }
}

#[test]
fn logical_types_and_sources_are_shared_without_conversion_or_wrapping() {
    let paged_record: cognivium_retention_paged::format::RetentionRecord = record();
    let logical_record: RetentionRecord = paged_record;
    let batch = RetentionDeltaBatch {
        expected_previous: CommitSeq(0),
        commit_seq: CommitSeq(1),
        mutations: vec![RetentionDeltaMutation::Put(logical_record)],
    };
    let paged_batch: cognivium_retention_paged::delta::RetentionDeltaBatch = batch;
    assert_eq!(paged_batch.commit_seq, CommitSeq(1));
    let source: Arc<dyn RetentionExternalRecordSource> = Arc::new(LogicalSource);
    let paged_source: Arc<dyn cognivium_retention_paged::build::RetentionExternalRecordSource> =
        source;
    let profiled = cognivium_retention_paged::build::profile_external_retention_source(
        RetentionTable::Claim,
        1,
        paged_source,
        Deadline::unbounded(),
    )
    .unwrap();
    assert_eq!(profiled.shape().records, 2);
    assert_eq!(profiled.shape().key_bytes, 18);
    assert_eq!(profiled.shape().value_bytes, 22);
    let source: &dyn cognivium_retention_paged::RetentionRecordSource = &LogicalSource;
    let mut cursor: Box<dyn cognivium_retention_paged::RetentionRecordCursor> =
        source.open().unwrap();
    assert_eq!(cursor.next_record().unwrap(), Some(record()));
    assert_eq!(cursor.next_record().unwrap(), None);
}

#[test]
fn logical_visitor_contract_preserves_stop_and_error_through_paged_trait_object() {
    let source: &dyn cognivium_retention_paged::build::RetentionExternalRecordSource =
        &LogicalSource;
    let mut seen = 0;
    source
        .scan(Deadline::unbounded(), &mut |_| {
            seen += 1;
            Ok(false)
        })
        .unwrap();
    assert_eq!(seen, 1);
    let error = source
        .scan(Deadline::unbounded(), &mut |_| {
            Err(StableError::new("SINK_FAILURE", "original sink failure"))
        })
        .unwrap_err();
    assert_eq!(error.code, "SINK_FAILURE");
    assert_eq!(error.message, "original sink failure");
}
