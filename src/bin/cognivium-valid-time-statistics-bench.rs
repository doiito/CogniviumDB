use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use clap::Parser;
use cogniviumdb::model::{
    PhysicalOperator, QueryRequest, ResourcePayload, ResourceWriteRequest, StatisticsSource,
};
use cogniviumdb::{Database, DatabaseConfig};
use serde::Serialize;

const MAX_RECORDS: usize = 1_000_000;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 100_000)]
    records: usize,
    #[arg(long, default_value_t = 100)]
    plan_iterations: usize,
    #[arg(long, default_value_t = 100)]
    execute_iterations: usize,
}

#[derive(Debug, Serialize)]
struct Report {
    records: usize,
    distinct_temporal_endpoints: usize,
    write_seconds: f64,
    writes_per_second: f64,
    plan_iterations: usize,
    plan_p50_micros: u128,
    plan_p95_micros: u128,
    plan_p99_micros: u128,
    planned_operator: String,
    statistics_source: String,
    estimated_rows_bucket: usize,
    execute_iterations: usize,
    execute_p50_micros: u128,
    execute_p95_micros: u128,
    execute_p99_micros: u128,
    actual_operator: String,
    candidate_rows: usize,
    authoritative_rows_scanned: usize,
    restart_open_and_plan_micros: u128,
    restart_statistics_source: String,
    database_bytes: u64,
    commit_seq: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.records < 2
        || args.records > MAX_RECORDS
        || args.plan_iterations == 0
        || args.execute_iterations == 0
    {
        return Err(format!(
            "records must be within 2..={MAX_RECORDS} and iteration counts must be positive"
        )
        .into());
    }
    let db = Database::open(DatabaseConfig::new(&args.data_dir))?;
    let started = Instant::now();
    for number in 0..args.records {
        let start = i64::try_from(number)?
            .checked_mul(2)
            .ok_or("time overflow")?;
        db.upsert_resource(
            "benchmark",
            &format!("valid-time-statistics-{number}"),
            &ResourceWriteRequest {
                id: Some(format!("valid-time-statistics-{number:012}")),
                payload: ResourcePayload::Resource {
                    iri: format!("urn:benchmark:valid-time:{number}"),
                    types: vec!["benchmark".into()],
                    scope: "performance".into(),
                },
                attributes: BTreeMap::from([
                    ("valid_from".into(), serde_json::json!(start)),
                    ("valid_to".into(), serde_json::json!(start + 1)),
                ]),
                expected_version: None,
            },
        )?;
    }
    let write_seconds = started.elapsed().as_secs_f64();
    let target = i64::try_from(args.records / 2)? * 2;
    let plan_query = "EXPLAIN MATCH (r:Resource) RETURN r.id LIMIT 10";
    let analyze_query = "EXPLAIN ANALYZE MATCH (r:Resource) RETURN r.id LIMIT 10";
    let mut latencies = Vec::with_capacity(args.plan_iterations);
    let mut planned_operator = None;
    let mut estimated_rows_bucket = 0;
    for _ in 0..args.plan_iterations {
        let started = Instant::now();
        let response = db.query("benchmark", &request(plan_query, target, args.records))?;
        latencies.push(started.elapsed().as_micros());
        require_plan_contract(
            &response.plan.physical_operators,
            response.plan.statistics_source,
        )?;
        planned_operator = response.plan.physical_operators.first().copied();
        estimated_rows_bucket = response.plan.estimated_rows;
    }
    latencies.sort_unstable();

    let mut execute_latencies = Vec::with_capacity(args.execute_iterations);
    let mut candidate_rows = 0;
    let mut authoritative_rows_scanned = 0;
    for _ in 0..args.execute_iterations {
        let analyze_started = Instant::now();
        let analyzed = db.query("benchmark", &request(analyze_query, target, args.records))?;
        execute_latencies.push(analyze_started.elapsed().as_micros());
        if analyzed.rows.len() != 1
            || analyzed.plan.actual_access_operator != Some(PhysicalOperator::TemporalIndexLookup)
            || analyzed.plan.candidate_rows != Some(1)
            || analyzed.plan.scanned_rows != Some(1)
            || analyzed.plan.degraded
        {
            return Err("valid-time analyze contract failed".into());
        }
        candidate_rows = analyzed.plan.candidate_rows.unwrap_or_default();
        authoritative_rows_scanned = analyzed.plan.scanned_rows.unwrap_or_default();
    }
    execute_latencies.sort_unstable();
    let metrics = db.metrics()?;
    let database_bytes = directory_bytes(&args.data_dir)?;
    drop(db);

    let restart_started = Instant::now();
    let reopened = Database::open(DatabaseConfig::new(&args.data_dir))?;
    let restarted = reopened.query("benchmark", &request(plan_query, target, args.records))?;
    let restart_open_and_plan_micros = restart_started.elapsed().as_micros();
    require_plan_contract(
        &restarted.plan.physical_operators,
        restarted.plan.statistics_source,
    )?;

    let report = Report {
        records: args.records,
        distinct_temporal_endpoints: args.records.saturating_mul(2),
        write_seconds,
        writes_per_second: args.records as f64 / write_seconds,
        plan_iterations: args.plan_iterations,
        plan_p50_micros: percentile(&latencies, 50),
        plan_p95_micros: percentile(&latencies, 95),
        plan_p99_micros: percentile(&latencies, 99),
        planned_operator: format!(
            "{:?}",
            planned_operator.ok_or("planner did not emit an operator")?
        ),
        statistics_source: format!("{:?}", StatisticsSource::IncrementalCatalog),
        estimated_rows_bucket,
        execute_iterations: args.execute_iterations,
        execute_p50_micros: percentile(&execute_latencies, 50),
        execute_p95_micros: percentile(&execute_latencies, 95),
        execute_p99_micros: percentile(&execute_latencies, 99),
        actual_operator: format!("{:?}", PhysicalOperator::TemporalIndexLookup),
        candidate_rows,
        authoritative_rows_scanned,
        restart_open_and_plan_micros,
        restart_statistics_source: format!("{:?}", restarted.plan.statistics_source),
        database_bytes,
        commit_seq: metrics.commit_seq,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn request(cypher: &str, valid_time: i64, records: usize) -> QueryRequest {
    QueryRequest {
        cypher: cypher.into(),
        parameters: BTreeMap::new(),
        valid_time: Some(valid_time),
        max_rows: 10,
        max_scan_rows: records.saturating_mul(2).clamp(1, 10_000_000),
        max_join_build_rows: 100_000,
        max_path_frontier: 100_000,
        max_expanded_edges: 1_000_000,
        max_sort_rows: 100_000,
        deadline_ms: 30_000,
        consistency: "strict".into(),
    }
}

fn require_plan_contract(
    operators: &[PhysicalOperator],
    source: StatisticsSource,
) -> Result<(), Box<dyn std::error::Error>> {
    if operators.first() != Some(&PhysicalOperator::TemporalIndexLookup)
        || source != StatisticsSource::IncrementalCatalog
    {
        return Err("valid-time planner did not use fresh temporal statistics".into());
    }
    Ok(())
}

fn percentile(values: &[u128], percentile: usize) -> u128 {
    values[values.len() * percentile / 100]
}

fn directory_bytes(path: &Path) -> std::io::Result<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        if metadata.is_dir() {
            total += directory_bytes(&entry.path())?;
        } else {
            total += metadata.len();
        }
    }
    Ok(total)
}
