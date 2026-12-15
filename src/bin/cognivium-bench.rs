use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use cogniviumdb::model::{
    EvidenceInput, IndexActivationRequest, IndexBuildRequest, ObservationInput, QueryRequest,
    RetrievalMode, RetrievalRequest, TypedValue,
};
use cogniviumdb::{Database, DatabaseConfig};
use serde::Serialize;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 10_000)]
    records: usize,
    #[arg(long, default_value_t = 200)]
    query_iterations: usize,
    #[arg(long)]
    persistent_indexes: bool,
}

#[derive(Debug, Serialize)]
struct Report {
    records: usize,
    persistent_indexes: bool,
    write_seconds: f64,
    writes_per_second: f64,
    index_build_millis: Option<u128>,
    artifact_bytes: u64,
    query_iterations: usize,
    query_p50_micros: u128,
    query_p95_micros: u128,
    query_p99_micros: u128,
    planner_query_p50_micros: u128,
    planner_query_p95_micros: u128,
    planner_query_p99_micros: u128,
    planner_physical_operators: Vec<String>,
    database_bytes: u64,
    commit_seq: u64,
    text_index_generation: u64,
    vector_index_generation: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let db = Database::open(DatabaseConfig::new(&args.data_dir))?;
    let started = Instant::now();
    for index in 0..args.records {
        db.ingest(
            "benchmark",
            &format!("record-{index}"),
            ObservationInput {
                subject: format!("entity:device-{}", index % 1000),
                predicate: "reports".into(),
                object: TypedValue::String(format!("knowledge event {index}")),
                valid_from: 0,
                valid_to: None,
                confidence: 0.95,
                evidence: EvidenceInput {
                    artifact_id: None,
                    artifact_uri: format!("urn:benchmark:{index}"),
                    content_hash: format!("sha256:{index:064x}"),
                    locator: "record:0".into(),
                    trust: 0.9,
                },
                text: format!("设备状态知识 event number {index}"),
                embedding: vec![index as f32 % 17.0, 1.0, 0.5],
                context_hash: None,
                attributes: BTreeMap::new(),
            },
        )?;
    }
    let write_seconds = started.elapsed().as_secs_f64();
    let index_build_millis = if args.persistent_indexes {
        let started = Instant::now();
        db.build_index_generation(
            "system",
            "benchmark-bm25-build",
            &IndexBuildRequest {
                index_id: "claim-fulltext".into(),
                provider: "builtin.bm25".into(),
                config: serde_json::json!({}),
            },
        )?;
        db.activate_index_generation(
            "system",
            "claim-fulltext",
            "benchmark-bm25-activate",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )?;
        db.build_index_generation(
            "system",
            "benchmark-ann-build",
            &IndexBuildRequest {
                index_id: "claim-vector".into(),
                provider: "builtin.ann".into(),
                config: serde_json::json!({"dimension": 3}),
            },
        )?;
        db.activate_index_generation(
            "system",
            "claim-vector",
            "benchmark-ann-activate",
            &IndexActivationRequest {
                generation: 2,
                expected_active_generation: None,
            },
        )?;
        Some(started.elapsed().as_millis())
    } else {
        None
    };
    if args.query_iterations == 0 {
        return Err("query_iterations must be positive".into());
    }
    let query_iterations = args.query_iterations;
    let mut latencies = Vec::with_capacity(query_iterations);
    for _ in 0..query_iterations {
        let started = Instant::now();
        let result = db.retrieve(
            "benchmark",
            &RetrievalRequest {
                max_index_work: RetrievalRequest::DEFAULT_MAX_INDEX_WORK,
                query: "42".into(),
                query_vector: vec![1.0, 1.0, 0.5],
                max_hops: 2,
                max_candidates: 100,
                max_evidence: 30,
                valid_time: Some(1),
                snapshot_seq: None,
                mode: RetrievalMode::Strict,
                ..RetrievalRequest::default()
            },
        )?;
        if result.facts.is_empty() {
            return Err("benchmark correctness check returned no facts".into());
        }
        latencies.push(started.elapsed().as_micros());
    }
    latencies.sort_unstable();
    let mut planner_latencies = Vec::with_capacity(query_iterations);
    let mut planner_physical_operators = Vec::new();
    for _ in 0..query_iterations {
        let started = Instant::now();
        let result = db.query(
            "benchmark",
            &QueryRequest {
                cypher: "MATCH (c:Claim) RETURN c.subject ORDER BY c.subject DESC LIMIT 100".into(),
                parameters: BTreeMap::new(),
                valid_time: Some(1),
                max_rows: 100,
                max_scan_rows: args.records.saturating_mul(2).clamp(1, 10_000_000),
                max_join_build_rows: args.records.clamp(1, 1_000_000),
                max_path_frontier: 100_000,
                max_expanded_edges: 1_000_000,
                max_sort_rows: args.records.clamp(1, 1_000_000),
                deadline_ms: 30_000,
                consistency: "strict".into(),
            },
        )?;
        if result.rows.len() != args.records.min(100) {
            return Err("planner benchmark returned an unexpected row count".into());
        }
        planner_latencies.push(started.elapsed().as_micros());
        if planner_physical_operators.is_empty() {
            planner_physical_operators = result
                .plan
                .physical_operators
                .iter()
                .map(|operator| format!("{operator:?}"))
                .collect();
        }
    }
    planner_latencies.sort_unstable();
    let metrics = db.metrics()?;
    let database_bytes = directory_bytes(&args.data_dir)?;
    let report = Report {
        records: args.records,
        persistent_indexes: args.persistent_indexes,
        write_seconds,
        writes_per_second: args.records as f64 / write_seconds,
        index_build_millis,
        artifact_bytes: directory_bytes(&args.data_dir.join("index-artifacts"))?,
        query_iterations,
        query_p50_micros: latencies[query_iterations / 2],
        query_p95_micros: latencies[query_iterations * 95 / 100],
        query_p99_micros: latencies[query_iterations * 99 / 100],
        planner_query_p50_micros: planner_latencies[query_iterations / 2],
        planner_query_p95_micros: planner_latencies[query_iterations * 95 / 100],
        planner_query_p99_micros: planner_latencies[query_iterations * 99 / 100],
        planner_physical_operators,
        database_bytes,
        commit_seq: metrics.commit_seq,
        text_index_generation: metrics.claim_index_generation,
        vector_index_generation: metrics.claim_vector_index_generation,
    };
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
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
