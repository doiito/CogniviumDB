use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use cogniviumdb::model::{EvidenceInput, ObservationInput, RetrievalRequest, TypedValue};
use cogniviumdb::{Database, DatabaseConfig};
use serde::Serialize;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 10_000)]
    records: usize,
}

#[derive(Debug, Serialize)]
struct Report {
    records: usize,
    write_seconds: f64,
    writes_per_second: f64,
    query_iterations: usize,
    query_p50_micros: u128,
    query_p95_micros: u128,
    database_bytes: u64,
    commit_seq: u64,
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
    let query_iterations = 200;
    let mut latencies = Vec::with_capacity(query_iterations);
    for _ in 0..query_iterations {
        let started = Instant::now();
        let result = db.retrieve(
            "benchmark",
            &RetrievalRequest {
                query: "设备状态知识".into(),
                query_vector: vec![1.0, 1.0, 0.5],
                max_hops: 2,
                max_candidates: 100,
                max_evidence: 30,
                valid_time: Some(1),
                snapshot_seq: None,
            },
        )?;
        if result.facts.is_empty() {
            return Err("benchmark correctness check returned no facts".into());
        }
        latencies.push(started.elapsed().as_micros());
    }
    latencies.sort_unstable();
    let metrics = db.metrics()?;
    let database_bytes = directory_bytes(&args.data_dir)?;
    let report = Report {
        records: args.records,
        write_seconds,
        writes_per_second: args.records as f64 / write_seconds,
        query_iterations,
        query_p50_micros: latencies[query_iterations / 2],
        query_p95_micros: latencies[query_iterations * 95 / 100],
        database_bytes,
        commit_seq: metrics.commit_seq,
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
