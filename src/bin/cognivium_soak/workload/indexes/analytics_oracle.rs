use std::collections::BTreeSet;

use cognivium_graph_analytics_api::{AnalyticsResultRow, GraphAnalyticsResponse};
use cogniviumdb::Database;
use cogniviumdb::model::{GraphAnalyticsReadRequest, IndexHealthStatus};

use crate::error::{AppError, Result};

const QUERY_IO_BYTES: u64 = 2 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GraphAnalyticsExpectation {
    pub result_generation: u64,
    pub source_generation: u64,
    pub source_snapshot: u64,
    pub runtime_watermark: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StaleGraphAnalyticsEvidence {
    pub generation: u64,
    pub runtime_watermark: u64,
    pub trigger_sequence: u64,
}

pub(super) fn validate_stale(
    database: &Database,
    expectation: GraphAnalyticsExpectation,
) -> Result<StaleGraphAnalyticsEvidence> {
    let health = database.index_health("system")?;
    let record = health
        .iter()
        .find(|record| record.index_id == "claim-graph-analytics")
        .ok_or_else(|| AppError::corrupt("stale graph analytics runtime is absent from health"))?;
    let authority_head = database.metrics()?.commit_seq;
    let trigger = record
        .trigger_seq
        .filter(|trigger| *trigger > expectation.runtime_watermark && *trigger <= authority_head)
        .ok_or_else(|| {
            AppError::corrupt(format!(
                "stale graph analytics trigger is outside its window: source_snapshot={}, catalog_watermark={}, authority_head={}, trigger={:?}",
                expectation.source_snapshot,
                expectation.runtime_watermark,
                authority_head,
                record.trigger_seq
            ))
        })?;
    let expected_reason = format!("GRAPH_ANALYTICS_STALE_AT_{trigger}");
    if record.status != IndexHealthStatus::RebuildPending
        || record.runtime_generation != expectation.result_generation
        || record.catalog_generation != Some(expectation.result_generation)
        || record.runtime_watermark != authority_head
        || record.catalog_watermark != Some(expectation.runtime_watermark)
        || record.reason_code.as_deref() != Some(expected_reason.as_str())
        || record.attempts != 0
    {
        return Err(AppError::corrupt(format!(
            "stale graph analytics health differs from its active expectation: expectation={expectation:?}, authority_head={authority_head}, health={record:?}"
        )));
    }
    Ok(StaleGraphAnalyticsEvidence {
        generation: expectation.result_generation,
        runtime_watermark: authority_head,
        trigger_sequence: trigger,
    })
}

pub(super) fn validate(
    database: &Database,
    tenant: &str,
    expectation: GraphAnalyticsExpectation,
) -> Result<Vec<GraphAnalyticsResponse>> {
    if expectation.result_generation == 0
        || expectation.source_generation == 0
        || expectation.source_snapshot == 0
        || expectation.runtime_watermark < expectation.source_snapshot
    {
        return Err(AppError::corrupt(
            "graph analytics expectation contains a zero identity",
        ));
    }
    let jobs = [
        ("pagerank", "builtin.graph.pagerank", RowKind::Score),
        ("wcc", "builtin.graph.wcc", RowKind::Membership),
    ];
    let mut output = Vec::with_capacity(jobs.len() * 2);
    for (job, algorithm, row_kind) in jobs {
        let first = query(database, tenant, job, 0, expectation.source_snapshot)?;
        validate_response(&first, expectation, algorithm, row_kind)?;
        if first.rows.len() != 1 || first.next_offset != Some(1) {
            return Err(AppError::corrupt(
                "graph analytics first page did not prove a bounded continuation",
            ));
        }
        let second = query(database, tenant, job, 1, expectation.source_snapshot)?;
        validate_response(&second, expectation, algorithm, row_kind)?;
        if second.rows.len() != 1
            || second.next_offset.is_some_and(|offset| offset <= 1)
            || row_identity(&first.rows[0])? == row_identity(&second.rows[0])?
        {
            return Err(AppError::corrupt(
                "graph analytics continuation page is empty, duplicated or non-progressing",
            ));
        }
        if first.metadata != second.metadata {
            return Err(AppError::corrupt(
                "graph analytics pages disagree on execution metadata",
            ));
        }
        output.push(first);
        output.push(second);
    }
    Ok(output)
}

fn query(
    database: &Database,
    tenant: &str,
    job_id: &str,
    offset: u64,
    source_snapshot: u64,
) -> Result<GraphAnalyticsResponse> {
    Ok(database.graph_analytics(
        tenant,
        &GraphAnalyticsReadRequest {
            job_id: job_id.into(),
            offset,
            limit: 1,
            maximum_io_bytes: QUERY_IO_BYTES,
            expected_source_snapshot: Some(source_snapshot),
        },
    )?)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RowKind {
    Score,
    Membership,
}

fn validate_response(
    response: &GraphAnalyticsResponse,
    expectation: GraphAnalyticsExpectation,
    algorithm: &str,
    row_kind: RowKind,
) -> Result<()> {
    let metadata = &response.metadata;
    if response.result_generation.0 != expectation.result_generation
        || metadata.source_generation.0 != expectation.source_generation
        || metadata.source_snapshot.0 != expectation.source_snapshot
        || metadata.algorithm.id.as_str() != algorithm
        || metadata.algorithm.major != 1
        || metadata.algorithm.minor != 0
        || !metadata.converged
        || metadata.approximate
        || metadata.processed_vertices == 0
        || metadata.processed_edges == 0
        || response.stale
        || response.rows.is_empty()
    {
        return Err(AppError::corrupt(
            "graph analytics response differs from its active typed expectation",
        ));
    }
    let valid_rows = response.rows.iter().all(|row| match (row_kind, row) {
        (RowKind::Score, AnalyticsResultRow::Score { value, .. }) => {
            value.is_finite() && *value >= 0.0
        }
        (RowKind::Membership, AnalyticsResultRow::Membership { .. }) => true,
        _ => false,
    });
    if !valid_rows {
        return Err(AppError::corrupt(
            "graph analytics job returned an invalid typed result row",
        ));
    }
    Ok(())
}

fn row_identity(row: &AnalyticsResultRow) -> Result<BTreeSet<String>> {
    let identity = match row {
        AnalyticsResultRow::Score { vertex, .. }
        | AnalyticsResultRow::Membership { vertex, .. } => {
            BTreeSet::from([vertex.as_str().to_owned()])
        }
        AnalyticsResultRow::Similarity { left, right, .. } => {
            BTreeSet::from([left.as_str().to_owned(), right.as_str().to_owned()])
        }
    };
    if identity.is_empty() || identity.iter().any(String::is_empty) {
        Err(AppError::corrupt(
            "graph analytics result row has an empty Node identity",
        ))
    } else {
        Ok(identity)
    }
}
