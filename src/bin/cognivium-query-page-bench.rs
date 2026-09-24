use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use cognivium_testkit::benchmark::{
    current_thread_schedstat, process_io_counters, thread_schedstat_delta,
};
use cogniviumdb::model::{
    QueryPageExecution, QueryPageRequest, QueryRequest, ResourcePayload, ResourceWriteRequest,
};
use cogniviumdb::{Database, DatabaseConfig};
use serde::Serialize;

#[derive(Debug, Parser)]
struct Args {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 10_000)]
    records: usize,
    #[arg(long, default_value_t = 256)]
    page_rows: usize,
    #[arg(long, default_value_t = 30)]
    iterations: usize,
    #[arg(long, default_value_t = false)]
    full_traversal: bool,
    #[arg(long, default_value_t = false)]
    reuse_existing: bool,
}

#[derive(Debug, Clone, Serialize)]
struct Sample {
    wall_nanos: u64,
    cpu_nanos: u64,
    run_delay_nanos: u64,
    process_read_bytes: Option<u64>,
    process_read_calls: Option<u64>,
    query_result_retained_bytes: usize,
    source_scanned_rows: usize,
    ordered_identity_candidates: usize,
    authority_point_reads: usize,
    authority_point_batch_calls: usize,
    pages: usize,
    output_rows: usize,
}

#[derive(Debug, Serialize)]
struct Distribution {
    minimum: u64,
    p50: u64,
    p95: u64,
    p99: u64,
    maximum: u64,
}

#[derive(Debug, Serialize)]
struct ModeReport {
    wall_nanos: Distribution,
    cpu_nanos: Distribution,
    run_delay_nanos: Distribution,
    retained_bytes: Distribution,
    process_read_bytes: Option<Distribution>,
    process_read_calls: Option<Distribution>,
    samples: Vec<Sample>,
}

#[derive(Debug, Serialize)]
struct Report {
    schema: &'static str,
    architecture: &'static str,
    filesystem: Option<String>,
    cache_regime: &'static str,
    scope: &'static str,
    records: usize,
    page_rows: usize,
    iterations: usize,
    write_wall_nanos: u64,
    database_bytes: u64,
    materialized: ModeReport,
    streaming: ModeReport,
    semantics_equal: bool,
    streaming_memory_gate_passed: bool,
    streaming_batch_gate_passed: bool,
    physical_hdd_certified: bool,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    if !(2..=10_000).contains(&args.records)
        || args.page_rows == 0
        || args.page_rows > 4_096
        || args.page_rows >= args.records
        || args.iterations == 0
    {
        return Err("records must be 2..10000, page_rows must be 1..4096 and below records, and iterations must be positive".into());
    }
    let write_wall_nanos = prepare_dataset(&args)?;

    let query = QueryRequest {
        cypher: format!("MATCH (r:Resource) RETURN r.id LIMIT {}", args.records),
        parameters: BTreeMap::new(),
        valid_time: Some(1),
        max_rows: args.records,
        max_scan_rows: args.records,
        max_join_build_rows: 100_000,
        max_path_frontier: 100_000,
        max_expanded_edges: 1_000_000,
        max_sort_rows: 100_000,
        deadline_ms: 30_000,
        consistency: "strict".into(),
    };
    let mut materialized = Vec::new();
    let mut streaming = Vec::new();
    let mut materialized_oracle = None;
    let mut semantics_equal = true;
    for iteration in 0..args.iterations {
        let order = if iteration % 2 == 0 {
            [
                QueryPageExecution::Materialized,
                QueryPageExecution::Streaming,
            ]
        } else {
            [
                QueryPageExecution::Streaming,
                QueryPageExecution::Materialized,
            ]
        };
        for execution in order {
            let (sample, rows) = measure(&args, &query, execution)?;
            match execution {
                QueryPageExecution::Materialized => {
                    if let Some(oracle) = &materialized_oracle {
                        semantics_equal &= oracle == &rows;
                    } else {
                        materialized_oracle = Some(rows);
                    }
                    materialized.push(sample);
                }
                QueryPageExecution::Streaming => {
                    if let Some(oracle) = &materialized_oracle {
                        semantics_equal &= oracle == &rows;
                    }
                    streaming.push(sample);
                }
                QueryPageExecution::Auto => unreachable!("benchmark uses explicit modes"),
            }
        }
    }
    let streaming_peak = streaming
        .iter()
        .map(|sample| sample.query_result_retained_bytes)
        .max()
        .unwrap_or(usize::MAX);
    let materialized_floor = materialized
        .iter()
        .map(|sample| sample.query_result_retained_bytes)
        .min()
        .unwrap_or_default();
    let streaming_memory_gate_passed = streaming_peak < materialized_floor;
    let streaming_batch_gate_passed = streaming.iter().all(|sample| {
        sample.authority_point_reads > 0
            && sample.authority_point_batch_calls > 0
            && sample.authority_point_batch_calls < sample.authority_point_reads
    });
    let report = Report {
        schema: "cognivium-query-page-ab-v2",
        architecture: std::env::consts::ARCH,
        filesystem: filesystem(&args.data_dir),
        cache_regime: "alternating-warm-uncontrolled",
        scope: if args.full_traversal {
            "full-traversal"
        } else {
            "first-page"
        },
        records: args.records,
        page_rows: args.page_rows,
        iterations: args.iterations,
        write_wall_nanos,
        database_bytes: directory_bytes(&args.data_dir)?,
        materialized: summarize(materialized),
        streaming: summarize(streaming),
        semantics_equal,
        streaming_memory_gate_passed,
        streaming_batch_gate_passed,
        physical_hdd_certified: false,
    };
    if !report.semantics_equal
        || !report.streaming_memory_gate_passed
        || !report.streaming_batch_gate_passed
    {
        return Err("query page correctness, memory, or batching gate failed".into());
    }
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn prepare_dataset(args: &Args) -> Result<u64, Box<dyn std::error::Error>> {
    if args.reuse_existing {
        if !args.data_dir.is_dir() {
            return Err("reused benchmark data_dir must be an existing directory".into());
        }
        let db = Database::open(DatabaseConfig::new(&args.data_dir))?;
        if usize::try_from(db.metrics()?.commit_seq).ok() != Some(args.records) {
            return Err("reused benchmark dataset commit count does not match records".into());
        }
        return Ok(0);
    }
    if args.data_dir.exists() {
        return Err("benchmark data_dir must not already exist".into());
    }
    let write_started = Instant::now();
    let db = Database::open(DatabaseConfig::new(&args.data_dir))?;
    for number in 0..args.records {
        db.upsert_resource(
            "query-page-benchmark",
            &format!("query-page-benchmark-write-{number}"),
            &ResourceWriteRequest {
                id: Some(format!("query-page-benchmark-{number:012}")),
                payload: ResourcePayload::Resource {
                    iri: format!("urn:query-page-benchmark:{number}"),
                    types: vec!["query-page-benchmark".into()],
                    scope: "performance".into(),
                },
                attributes: BTreeMap::from([("ordinal".into(), serde_json::json!(number))]),
                expected_version: None,
            },
        )?;
    }
    db.checkpoint()?;
    Ok(nanos(write_started.elapsed().as_nanos()))
}

fn measure(
    args: &Args,
    query: &QueryRequest,
    execution: QueryPageExecution,
) -> Result<(Sample, Vec<serde_json::Value>), Box<dyn std::error::Error>> {
    let db = Database::open(DatabaseConfig::new(&args.data_dir))?;
    let before_io = process_io_counters();
    let before_cpu = current_thread_schedstat()?;
    let started = Instant::now();
    let mut response = db.query_page(
        "query-page-benchmark",
        &QueryPageRequest {
            query: Some(query.clone()),
            continuation: None,
            page_rows: Some(args.page_rows),
            execution: Some(execution),
        },
    )?;
    if response.rows.len() != args.page_rows || response.complete || response.continuation.is_none()
    {
        return Err("benchmark first page shape is invalid".into());
    }
    let mut rows = Vec::new();
    rows.extend(response.rows.iter().cloned());
    let mut pages = 1_usize;
    let mut retained_peak = db.metrics()?.query_result_memory.used;
    if args.full_traversal {
        while let Some(continuation) = response.continuation.clone() {
            drop(response);
            response = db.query_page(
                "query-page-benchmark",
                &QueryPageRequest {
                    query: None,
                    continuation: Some(continuation),
                    page_rows: None,
                    execution: None,
                },
            )?;
            pages = pages.checked_add(1).ok_or("page counter overflowed")?;
            rows.extend(response.rows.iter().cloned());
            retained_peak = retained_peak.max(db.metrics()?.query_result_memory.used);
        }
        if !response.complete || rows.len() != args.records {
            return Err("benchmark full traversal shape is invalid".into());
        }
    }
    let wall_nanos = nanos(started.elapsed().as_nanos());
    let cpu = thread_schedstat_delta(before_cpu, current_thread_schedstat()?)?;
    let after_io = process_io_counters();
    let (process_read_bytes, process_read_calls) = match (before_io, after_io) {
        (Some(before), Some(after)) => (
            Some(after.storage_bytes[0].saturating_sub(before.storage_bytes[0])),
            Some(after.read_write_calls[0].saturating_sub(before.read_write_calls[0])),
        ),
        _ => (None, None),
    };
    let sample = Sample {
        wall_nanos,
        cpu_nanos: cpu.execution_ns,
        run_delay_nanos: cpu.run_delay_ns,
        process_read_bytes,
        process_read_calls,
        query_result_retained_bytes: retained_peak,
        source_scanned_rows: response.receipt.source_scanned_rows.unwrap_or_default(),
        ordered_identity_candidates: response.receipt.ordered_identity_candidates,
        authority_point_reads: response.receipt.authority_point_reads,
        authority_point_batch_calls: response.receipt.authority_point_batch_calls,
        pages,
        output_rows: rows.len(),
    };
    Ok((sample, rows))
}

fn summarize(samples: Vec<Sample>) -> ModeReport {
    ModeReport {
        wall_nanos: distribution(samples.iter().map(|sample| sample.wall_nanos)),
        cpu_nanos: distribution(samples.iter().map(|sample| sample.cpu_nanos)),
        run_delay_nanos: distribution(samples.iter().map(|sample| sample.run_delay_nanos)),
        retained_bytes: distribution(
            samples.iter().map(|sample| {
                u64::try_from(sample.query_result_retained_bytes).unwrap_or(u64::MAX)
            }),
        ),
        process_read_bytes: optional_distribution(
            samples.iter().map(|sample| sample.process_read_bytes),
        ),
        process_read_calls: optional_distribution(
            samples.iter().map(|sample| sample.process_read_calls),
        ),
        samples,
    }
}

fn optional_distribution(values: impl Iterator<Item = Option<u64>>) -> Option<Distribution> {
    let values = values.collect::<Option<Vec<_>>>()?;
    Some(distribution(values.into_iter()))
}

fn distribution(values: impl Iterator<Item = u64>) -> Distribution {
    let mut values = values.collect::<Vec<_>>();
    values.sort_unstable();
    Distribution {
        minimum: values[0],
        p50: percentile(&values, 50),
        p95: percentile(&values, 95),
        p99: percentile(&values, 99),
        maximum: *values.last().unwrap_or(&values[0]),
    }
}

fn percentile(values: &[u64], percentile: usize) -> u64 {
    values[(values.len() - 1) * percentile / 100]
}

fn nanos(value: u128) -> u64 {
    value.try_into().unwrap_or(u64::MAX)
}

fn filesystem(path: &std::path::Path) -> Option<String> {
    std::process::Command::new("findmnt")
        .args(["-T", path.to_str()?, "-n", "-o", "SOURCE,FSTYPE"])
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| String::from_utf8(output.stdout).ok())
        .map(|value| value.trim().to_owned())
}

fn directory_bytes(path: &std::path::Path) -> std::io::Result<u64> {
    let mut total = 0_u64;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        total = total.saturating_add(if metadata.is_dir() {
            directory_bytes(&entry.path())?
        } else {
            metadata.len()
        });
    }
    Ok(total)
}
