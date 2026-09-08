use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use cogniviumdb::model::{QueryRequest, ResourcePayload, ResourceWriteRequest};
use cogniviumdb::{Database, DatabaseConfig};
use serde::Serialize;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 10_000)]
    records: usize,
    #[arg(long, default_value_t = 100)]
    query_iterations: usize,
}

#[derive(Debug, Serialize)]
struct AccessMeasurement {
    p50_micros: u128,
    p95_micros: u128,
    p99_micros: u128,
    physical_operators: Vec<String>,
    actual_access_operator: String,
    candidate_rows: Option<usize>,
    authoritative_rows_scanned: usize,
}

#[derive(Debug, Serialize)]
struct Report {
    records: usize,
    write_seconds: f64,
    writes_per_second: f64,
    query_iterations: usize,
    selective_exact: AccessMeasurement,
    selective_prefix: AccessMeasurement,
    selective_range: AccessMeasurement,
    broad_scan: AccessMeasurement,
    database_bytes: u64,
    commit_seq: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if args.records < 2 || args.query_iterations == 0 {
        return Err("records must be at least 2 and query_iterations must be positive".into());
    }
    let db = Database::open(DatabaseConfig::new(&args.data_dir))?;
    let started = Instant::now();
    for number in 0..args.records {
        db.upsert_resource(
            "benchmark",
            &format!("resource-access-{number}"),
            &ResourceWriteRequest {
                id: Some(format!("resource-access-{number:012}")),
                payload: ResourcePayload::Resource {
                    iri: format!("urn:benchmark:resource:{number}"),
                    types: vec!["benchmark".into()],
                    scope: "performance".into(),
                },
                attributes: BTreeMap::from([
                    (
                        "selectivity".into(),
                        serde_json::json!(if number == 0 { "rare" } else { "common" }),
                    ),
                    ("ordinal".into(), serde_json::json!(number)),
                ]),
                expected_version: None,
            },
        )?;
    }
    let write_seconds = started.elapsed().as_secs_f64();
    let selective_exact = measure(
        &db,
        args.records,
        args.query_iterations,
        "MATCH (r:Resource) WHERE r.attr.selectivity = 'rare' RETURN r.id LIMIT 100",
        1,
        "ExactIndexLookup",
    )?;
    let selective_prefix = measure(
        &db,
        args.records,
        args.query_iterations,
        "MATCH (r:Resource) WHERE r.attr.selectivity STARTS WITH 'rar' RETURN r.id LIMIT 100",
        1,
        "PrefixIndexLookup",
    )?;
    let selective_range = measure(
        &db,
        args.records,
        args.query_iterations,
        "MATCH (r:Resource) WHERE r.attr.selectivity > 'q' RETURN r.id LIMIT 100",
        1,
        "RangeIndexLookup",
    )?;
    let broad_scan = measure(
        &db,
        args.records,
        args.query_iterations,
        "MATCH (r:Resource) WHERE r.kind = 'resource' RETURN r.id LIMIT 100",
        args.records.min(100),
        "AuthorityResourceScan",
    )?;
    let metrics = db.metrics()?;
    let report = Report {
        records: args.records,
        write_seconds,
        writes_per_second: args.records as f64 / write_seconds,
        query_iterations: args.query_iterations,
        selective_exact,
        selective_prefix,
        selective_range,
        broad_scan,
        database_bytes: directory_bytes(&args.data_dir)?,
        commit_seq: metrics.commit_seq,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn measure(
    db: &Database,
    records: usize,
    iterations: usize,
    cypher: &str,
    expected_rows: usize,
    expected_operator: &str,
) -> Result<AccessMeasurement, Box<dyn std::error::Error>> {
    let mut latencies = Vec::with_capacity(iterations);
    let mut physical_operators = Vec::new();
    let mut actual_access_operator = String::new();
    let mut candidate_rows = None;
    let mut authoritative_rows_scanned = 0;
    for _ in 0..iterations {
        let started = Instant::now();
        let result = db.query(
            "benchmark",
            &QueryRequest {
                cypher: cypher.into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 100,
                max_scan_rows: records.saturating_mul(2).clamp(1, 10_000_000),
                max_join_build_rows: 100_000,
                max_path_frontier: 100_000,
                max_expanded_edges: 1_000_000,
                max_sort_rows: 100_000,
                deadline_ms: 30_000,
                consistency: "strict".into(),
            },
        )?;
        latencies.push(started.elapsed().as_micros());
        if result.rows.len() != expected_rows || result.plan.degraded {
            return Err("query access benchmark correctness check failed".into());
        }
        let actual = result
            .plan
            .actual_access_operator
            .map(|operator| format!("{operator:?}"))
            .ok_or("query access benchmark did not report an actual operator")?;
        if actual != expected_operator {
            return Err(format!("expected {expected_operator}, got {actual}").into());
        }
        if physical_operators.is_empty() {
            physical_operators = result
                .plan
                .physical_operators
                .iter()
                .map(|operator| format!("{operator:?}"))
                .collect();
            actual_access_operator = actual;
            candidate_rows = result.plan.candidate_rows;
            authoritative_rows_scanned = result.plan.scanned_rows.unwrap_or_default();
        }
    }
    latencies.sort_unstable();
    Ok(AccessMeasurement {
        p50_micros: percentile(&latencies, 50),
        p95_micros: percentile(&latencies, 95),
        p99_micros: percentile(&latencies, 99),
        physical_operators,
        actual_access_operator,
        candidate_rows,
        authoritative_rows_scanned,
    })
}

fn percentile(values: &[u128], percentile: usize) -> u128 {
    values[values.len() * percentile / 100]
}

fn directory_bytes(path: &std::path::Path) -> std::io::Result<u64> {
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
