use std::cmp::Ordering;
use std::fmt;
use std::io::Write;

use cognivium_common::{Result, StableError};
use cognivium_graph_analytics_api::{
    Membership, ResultSink, ResultSinkReceipt, ResultStreamDeclaration, ResultStreamKind, Score,
    SimilarityResult,
};
use cognivium_index_api::ArtifactFileEmitter;
use cognivium_types::TenantId;

use super::record::{ResultTenantSpan, RunRecord};
use super::run::{RunSpec, RunSummary, maximum_run_bytes, write_run_with};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StagingResultKind {
    Scores,
    Memberships,
}

pub(crate) trait ResultStreamProducer: fmt::Debug + Send {
    fn produce(&mut self, sink: &mut dyn ResultSink) -> Result<()>;
}

#[derive(Debug)]
pub(crate) struct ResultRunEmitter {
    spec: RunSpec,
    file: StagingResultKind,
    expected_streams: u64,
    expected_rows: u64,
    maximum_payload_bytes: u64,
    maximum_bytes: u64,
    producer: Option<Box<dyn ResultStreamProducer>>,
    summary: Option<RunSummary>,
    receipt: Option<ResultSinkReceipt>,
}

impl ResultRunEmitter {
    pub(crate) fn new(
        spec: RunSpec,
        file: StagingResultKind,
        expected_streams: u64,
        expected_rows: u64,
        producer: Box<dyn ResultStreamProducer>,
    ) -> Result<Self> {
        let spec = spec.validate()?;
        if expected_streams == 0 && expected_rows != 0 {
            return Err(contract("result rows require at least one stream"));
        }
        let maximum_payload_bytes = expected_rows
            .checked_mul(u64::from(spec.maximum_record_bytes))
            .ok_or_else(|| limit("result staging payload bound overflow"))?;
        let maximum_bytes = maximum_run_bytes(expected_rows, maximum_payload_bytes)?;
        Ok(Self {
            spec,
            file,
            expected_streams,
            expected_rows,
            maximum_payload_bytes,
            maximum_bytes,
            producer: Some(producer),
            summary: None,
            receipt: None,
        })
    }

    pub(crate) fn summary(&self) -> Option<&RunSummary> {
        self.summary.as_ref()
    }

    pub(crate) fn receipt(&self) -> Option<ResultSinkReceipt> {
        self.receipt
    }
}

impl ArtifactFileEmitter for ResultRunEmitter {
    fn maximum_bytes(&self) -> u64 {
        self.maximum_bytes
    }

    fn emit(&mut self, output: &mut dyn Write) -> Result<()> {
        if self.summary.is_some() || self.receipt.is_some() {
            return Err(contract("result run emitter cannot be consumed twice"));
        }
        let mut producer = self
            .producer
            .take()
            .ok_or_else(|| contract("result run producer is absent"))?;
        let mut observed_receipt = None;
        let summary = write_run_with(
            self.spec,
            self.expected_rows,
            self.maximum_payload_bytes,
            output,
            |records| {
                let mut append = |record| records.emit(record);
                let mut sink =
                    StagingResultSink::new(self.file, self.expected_rows.max(1), &mut append)?;
                producer.produce(&mut sink)?;
                let receipt = sink.finish()?;
                if receipt.streams != self.expected_streams || receipt.rows != self.expected_rows {
                    return Err(contract(
                        "result producer receipt differs from frozen declaration",
                    ));
                }
                observed_receipt = Some(receipt);
                Ok(())
            },
        )?;
        if summary.records != self.expected_rows {
            return Err(contract("result run summary differs from producer rows"));
        }
        self.summary = Some(summary);
        self.receipt = observed_receipt;
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct ActiveStream {
    declaration: ResultStreamDeclaration,
    next_ordinal: u32,
    emitted: u64,
}

pub(crate) struct StagingResultSink<'a> {
    file: StagingResultKind,
    maximum_rows: u64,
    emit: &'a mut dyn FnMut(RunRecord) -> Result<()>,
    active: Option<ActiveStream>,
    previous: Option<ResultStreamDeclaration>,
    receipt: ResultSinkReceipt,
    poison: Option<StableError>,
    finished: bool,
}

impl fmt::Debug for StagingResultSink<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StagingResultSink")
            .field("file", &self.file)
            .field("maximum_rows", &self.maximum_rows)
            .field("active", &self.active)
            .field("previous", &self.previous)
            .field("receipt", &self.receipt)
            .field("poison", &self.poison)
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl<'a> StagingResultSink<'a> {
    pub(crate) fn new(
        file: StagingResultKind,
        maximum_rows: u64,
        emit: &'a mut dyn FnMut(RunRecord) -> Result<()>,
    ) -> Result<Self> {
        if maximum_rows == 0 {
            return Err(limit("result sink maximum rows must be non-zero"));
        }
        Ok(Self {
            file,
            maximum_rows,
            emit,
            active: None,
            previous: None,
            receipt: ResultSinkReceipt::default(),
            poison: None,
            finished: false,
        })
    }

    fn ready(&self) -> Result<()> {
        if let Some(error) = &self.poison {
            return Err(error.clone());
        }
        if self.finished {
            return Err(contract("result sink is already finished"));
        }
        Ok(())
    }

    fn fail<T>(&mut self, error: StableError) -> Result<T> {
        self.poison.get_or_insert_with(|| error.clone());
        Err(error)
    }

    fn require_active(
        &mut self,
        job_id: &str,
        tenant: &TenantId,
        kind: ResultStreamKind,
        ordinal: u32,
    ) -> Result<ResultTenantSpan> {
        self.ready()?;
        let Some(active) = &self.active else {
            return self.fail(contract("result row emitted outside an active stream"));
        };
        if active.declaration.kind != kind
            || active.declaration.job_id != job_id
            || &active.declaration.tenant != tenant
            || active.next_ordinal != ordinal
            || active.emitted >= active.declaration.expected_rows
        {
            return self.fail(contract(
                "result row type, identity, ordinal, or declared count differs",
            ));
        }
        ResultTenantSpan::new(
            active.declaration.tenant_range.first,
            active.declaration.tenant_range.last,
        )
        .inspect_err(|error| {
            self.poison.get_or_insert_with(|| error.clone());
        })
    }

    fn commit_row(&mut self, record: RunRecord, kind: ResultStreamKind) -> Result<()> {
        if let Err(error) = (self.emit)(record) {
            return self.fail(error);
        }
        let Some(active) = &mut self.active else {
            return self.fail(contract("result stream disappeared during emit"));
        };
        active.emitted = active
            .emitted
            .checked_add(1)
            .ok_or_else(|| limit("result stream row count overflow"))?;
        active.next_ordinal = active
            .next_ordinal
            .checked_add(1)
            .unwrap_or(active.next_ordinal);
        self.receipt.rows = add(self.receipt.rows, 1)?;
        match kind {
            ResultStreamKind::VertexScore => {
                self.receipt.scores = add(self.receipt.scores, 1)?;
            }
            ResultStreamKind::Similarity => {
                self.receipt.similarities = add(self.receipt.similarities, 1)?;
            }
            ResultStreamKind::Membership => {
                self.receipt.memberships = add(self.receipt.memberships, 1)?;
            }
        }
        if self.receipt.rows > self.maximum_rows {
            return self.fail(limit("result sink exceeded maximum rows"));
        }
        Ok(())
    }
}

impl ResultSink for StagingResultSink<'_> {
    fn begin_stream(&mut self, declaration: &ResultStreamDeclaration) -> Result<()> {
        self.ready()?;
        if self.active.is_some() {
            return self.fail(contract("result stream began before prior stream ended"));
        }
        if let Err(error) = declaration.validate() {
            return self.fail(error);
        }
        let file_matches = matches!(
            (self.file, declaration.kind),
            (
                StagingResultKind::Scores,
                ResultStreamKind::VertexScore | ResultStreamKind::Similarity
            ) | (StagingResultKind::Memberships, ResultStreamKind::Membership)
        );
        if !file_matches
            || self
                .receipt
                .rows
                .checked_add(declaration.expected_rows)
                .is_none_or(|rows| rows > self.maximum_rows)
        {
            return self.fail(limit(
                "result stream kind or declared rows exceed file plan",
            ));
        }
        if self
            .previous
            .as_ref()
            .is_some_and(|previous| compare(previous, declaration) != Ordering::Less)
        {
            return self.fail(contract("result streams are not in canonical order"));
        }
        self.active = Some(ActiveStream {
            declaration: declaration.clone(),
            next_ordinal: declaration.first_row_ordinal(),
            emitted: 0,
        });
        Ok(())
    }

    fn emit_score(&mut self, job_id: &str, tenant: &TenantId, row: Score) -> Result<()> {
        let span =
            self.require_active(job_id, tenant, ResultStreamKind::VertexScore, row.ordinal)?;
        if !span_contains(span, row.ordinal) {
            return self.fail(contract("score ordinal leaves tenant range"));
        }
        let record = RunRecord::score_result(job_id, tenant.as_str(), row.ordinal, row.value, span)
            .inspect_err(|error| {
                self.poison.get_or_insert_with(|| error.clone());
            })?;
        self.commit_row(record, ResultStreamKind::VertexScore)
    }

    fn emit_similarity(
        &mut self,
        job_id: &str,
        tenant: &TenantId,
        row: SimilarityResult,
    ) -> Result<()> {
        let span = self.require_active(
            job_id,
            tenant,
            ResultStreamKind::Similarity,
            row.pair_ordinal,
        )?;
        if !span_contains(span, row.left) || !span_contains(span, row.right) {
            return self.fail(contract("similarity endpoint leaves tenant range"));
        }
        let record = RunRecord::similarity_result(
            job_id,
            tenant.as_str(),
            row.pair_ordinal,
            (row.left, row.right),
            row.value,
            span,
        )
        .inspect_err(|error| {
            self.poison.get_or_insert_with(|| error.clone());
        })?;
        self.commit_row(record, ResultStreamKind::Similarity)
    }

    fn emit_membership(&mut self, job_id: &str, tenant: &TenantId, row: Membership) -> Result<()> {
        let span =
            self.require_active(job_id, tenant, ResultStreamKind::Membership, row.ordinal)?;
        if !span_contains(span, row.ordinal) || !span_contains(span, row.community) {
            return self.fail(contract("membership ordinal leaves tenant range"));
        }
        let record =
            RunRecord::membership_result(job_id, tenant.as_str(), row.ordinal, row.community, span)
                .inspect_err(|error| {
                    self.poison.get_or_insert_with(|| error.clone());
                })?;
        self.commit_row(record, ResultStreamKind::Membership)
    }

    fn end_stream(&mut self) -> Result<()> {
        self.ready()?;
        let Some(active) = self.active.take() else {
            return self.fail(contract("result end has no active stream"));
        };
        if active.emitted != active.declaration.expected_rows {
            self.active = Some(active);
            return self.fail(contract("result stream ended before declared row count"));
        }
        self.receipt.streams = add(self.receipt.streams, 1)?;
        self.previous = Some(active.declaration);
        Ok(())
    }

    fn finish(&mut self) -> Result<ResultSinkReceipt> {
        self.ready()?;
        if self.active.is_some() {
            return self.fail(contract("result sink finished with an active stream"));
        }
        let receipt = self.receipt.validate().inspect_err(|error| {
            self.poison.get_or_insert_with(|| error.clone());
        })?;
        self.finished = true;
        Ok(receipt)
    }
}

fn compare(left: &ResultStreamDeclaration, right: &ResultStreamDeclaration) -> Ordering {
    compare_text(&left.job_id, &right.job_id)
        .then_with(|| compare_text(left.tenant.as_str(), right.tenant.as_str()))
        .then_with(|| left.kind.cmp(&right.kind))
}

fn compare_text(left: &str, right: &str) -> Ordering {
    left.len()
        .cmp(&right.len())
        .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

fn span_contains(span: ResultTenantSpan, ordinal: u32) -> bool {
    (span.first..=span.last).contains(&ordinal)
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| limit("result sink row count overflow"))
}

fn contract(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_RESULT_SINK_CONTRACT", message)
}

fn limit(message: impl Into<String>) -> StableError {
    StableError::new("GRAPH_ANALYTICS_LIMIT", message)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::Arc;

    use cognivium_graph_analytics_api::GraphOrdinalRange;
    use cognivium_index_api::{ArtifactByteSource, ArtifactFileEmitter};
    use cognivium_types::CommitSeq;

    use super::*;
    use crate::external::run::RunReader;

    #[derive(Debug)]
    struct Bytes(Vec<u8>);

    impl ArtifactByteSource for Bytes {
        fn len(&self) -> u64 {
            self.0.len() as u64
        }

        fn read_exact_at(&self, offset: u64, output: &mut [u8]) -> io::Result<()> {
            let start = offset as usize;
            let end = start + output.len();
            output.copy_from_slice(
                self.0
                    .get(start..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "range"))?,
            );
            Ok(())
        }
    }

    fn declaration(kind: ResultStreamKind, expected_rows: u64) -> ResultStreamDeclaration {
        ResultStreamDeclaration {
            job_id: "rank".into(),
            tenant: TenantId::parse("tenant-a").unwrap(),
            kind,
            tenant_range: GraphOrdinalRange::new(10, 19).unwrap(),
            expected_rows,
        }
    }

    #[test]
    fn typed_rows_stream_to_records_with_conserved_receipt() {
        let mut records = Vec::new();
        let mut emit = |record| {
            records.push(record);
            Ok(())
        };
        let mut sink = StagingResultSink::new(StagingResultKind::Scores, 3, &mut emit).unwrap();
        let tenant = TenantId::parse("tenant-a").unwrap();
        sink.begin_stream(&declaration(ResultStreamKind::VertexScore, 2))
            .unwrap();
        sink.emit_score(
            "rank",
            &tenant,
            Score {
                ordinal: 10,
                value: -0.0,
            },
        )
        .unwrap();
        sink.emit_score(
            "rank",
            &tenant,
            Score {
                ordinal: 11,
                value: 0.5,
            },
        )
        .unwrap();
        sink.end_stream().unwrap();
        let receipt = sink.finish().unwrap();
        assert_eq!(receipt.rows, 2);
        assert_eq!(receipt.scores, 2);
        assert_eq!(records.len(), 2);
        assert_eq!(
            records[0].kind(),
            super::super::record::RecordKind::ScoreResult
        );
    }

    #[test]
    fn gap_type_boundary_and_short_stream_poison_permanently() {
        let mut emit = |_record| Ok(());
        let mut sink =
            StagingResultSink::new(StagingResultKind::Memberships, 2, &mut emit).unwrap();
        let tenant = TenantId::parse("tenant-a").unwrap();
        sink.begin_stream(&declaration(ResultStreamKind::Membership, 2))
            .unwrap();
        let error = sink
            .emit_membership(
                "rank",
                &tenant,
                Membership {
                    ordinal: 11,
                    community: 10,
                },
            )
            .unwrap_err();
        assert_eq!(sink.end_stream().unwrap_err(), error);

        let mut emit = |_record| Ok(());
        let mut short = StagingResultSink::new(StagingResultKind::Scores, 2, &mut emit).unwrap();
        short
            .begin_stream(&declaration(ResultStreamKind::VertexScore, 1))
            .unwrap();
        let error = short.end_stream().unwrap_err();
        assert_eq!(short.finish().unwrap_err(), error);
    }

    #[test]
    fn downstream_failure_and_nonfinite_score_poison_sink() {
        let downstream = StableError::new("TEST_WRITE", "write failed");
        let mut emit = |_record| Err(downstream.clone());
        let mut sink = StagingResultSink::new(StagingResultKind::Scores, 1, &mut emit).unwrap();
        let tenant = TenantId::parse("tenant-a").unwrap();
        sink.begin_stream(&declaration(ResultStreamKind::VertexScore, 1))
            .unwrap();
        assert_eq!(
            sink.emit_score(
                "rank",
                &tenant,
                Score {
                    ordinal: 10,
                    value: 1.0,
                }
            )
            .unwrap_err()
            .code,
            "TEST_WRITE"
        );
        assert_eq!(sink.finish().unwrap_err().code, "TEST_WRITE");

        let mut emit = |_record| Ok(());
        let mut nonfinite =
            StagingResultSink::new(StagingResultKind::Scores, 1, &mut emit).unwrap();
        nonfinite
            .begin_stream(&declaration(ResultStreamKind::VertexScore, 1))
            .unwrap();
        assert!(
            nonfinite
                .emit_score(
                    "rank",
                    &tenant,
                    Score {
                        ordinal: 10,
                        value: f64::INFINITY,
                    },
                )
                .is_err()
        );
        assert!(nonfinite.finish().is_err());
    }

    #[derive(Debug)]
    struct TwoScores;

    impl ResultStreamProducer for TwoScores {
        fn produce(&mut self, sink: &mut dyn ResultSink) -> Result<()> {
            let declaration = declaration(ResultStreamKind::VertexScore, 2);
            sink.begin_stream(&declaration)?;
            for ordinal in 10..12 {
                sink.emit_score(
                    "rank",
                    &declaration.tenant,
                    Score {
                        ordinal,
                        value: f64::from(ordinal),
                    },
                )?;
            }
            sink.end_stream()
        }
    }

    #[test]
    fn producer_pushes_directly_into_checked_run_writer() {
        let spec = RunSpec::new(32 * 1024, 32 * 1024, CommitSeq(8), b"result-run").unwrap();
        let mut emitter =
            ResultRunEmitter::new(spec, StagingResultKind::Scores, 1, 2, Box::new(TwoScores))
                .unwrap();
        let mut bytes = Vec::new();
        emitter.emit(&mut bytes).unwrap();
        assert_eq!(emitter.receipt().unwrap().scores, 2);
        let summary = emitter.summary().unwrap().clone();
        let mut reader = RunReader::open(Arc::new(Bytes(bytes)), spec, &summary).unwrap();
        assert_eq!(
            reader.next_record().unwrap().unwrap().kind(),
            super::super::record::RecordKind::ScoreResult
        );
        assert_eq!(
            reader.next_record().unwrap().unwrap().kind(),
            super::super::record::RecordKind::ScoreResult
        );
        assert!(reader.next_record().unwrap().is_none());
        assert!(emitter.emit(&mut Vec::new()).is_err());
    }
}
