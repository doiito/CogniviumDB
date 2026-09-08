use std::path::PathBuf;
use std::time::{Duration, Instant};

use clap::Parser;
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, SnapshotReader, StorageEngine,
};
use cognivium_storage_local::LocalStorage;
use cognivium_types::{CommitSeq, ResourceId};
use serde::Serialize;

const TYPE_URL: &str = "cognivium.benchmark.row";

#[derive(Debug, Parser)]
struct Arguments {
    #[arg(long)]
    data_dir: PathBuf,
    #[arg(long, default_value_t = 100_000)]
    records: usize,
    #[arg(long, default_value_t = 1_000)]
    point_iterations: usize,
    #[arg(long, default_value_t = 5)]
    scan_iterations: usize,
    #[arg(long, default_value_t = 128)]
    payload_bytes: usize,
}

#[derive(Debug, Serialize)]
struct Latency {
    p50_micros: u128,
    p95_micros: u128,
    p99_micros: u128,
}

#[derive(Debug, Serialize)]
struct Report {
    records: usize,
    payload_bytes: usize,
    publish_seconds: f64,
    publishes_per_second: f64,
    checkpoint_micros: u128,
    segment_bytes: u64,
    reopen_micros: u128,
    point_get: Latency,
    full_batch_scan: Latency,
    scan_rows: usize,
    scan_digest: String,
    delta_apply_micros: u128,
    post_delta_rows: usize,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    if arguments.records < 10
        || arguments.records > 1_000_000
        || arguments.point_iterations == 0
        || arguments.scan_iterations == 0
        || arguments.payload_bytes == 0
        || arguments.payload_bytes > 1024 * 1024
    {
        return Err(
            "records must be 10..=1000000, iterations positive and payload 1..=1MiB".into(),
        );
    }
    let report = run(&arguments)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn run(arguments: &Arguments) -> Result<Report, Box<dyn std::error::Error>> {
    let storage = LocalStorage::open(&arguments.data_dir)?;
    if storage.head()? != CommitSeq(0) {
        return Err("benchmark data directory must be empty".into());
    }
    let started = Instant::now();
    for ordinal in 0..arguments.records {
        publish(
            &storage,
            u64::try_from(ordinal + 1)?,
            &resource_id(ordinal)?,
            &payload(ordinal, arguments.payload_bytes),
            MutationOperation::Put,
        )?;
    }
    let publish_elapsed = started.elapsed();
    let checkpoint_started = Instant::now();
    storage.checkpoint(CommitSeq(u64::try_from(arguments.records)?))?;
    let checkpoint_micros = checkpoint_started.elapsed().as_micros();
    let segment_bytes = storage
        .backup_files()?
        .iter()
        .try_fold(0u64, |bytes, path| {
            std::fs::metadata(path).map(|metadata| bytes.saturating_add(metadata.len()))
        })?;
    drop(storage);

    let reopen_started = Instant::now();
    let storage = LocalStorage::open(&arguments.data_dir)?;
    let snapshot = storage.snapshot(CommitSeq(u64::try_from(arguments.records)?))?;
    let reopen_micros = reopen_started.elapsed().as_micros();
    let mut point_latencies = Vec::with_capacity(arguments.point_iterations);
    for iteration in 0..arguments.point_iterations {
        let ordinal = iteration.wrapping_mul(7_919) % arguments.records;
        let id = resource_id(ordinal)?;
        let started = Instant::now();
        let actual = snapshot.get(&id)?.ok_or("point lookup missed a row")?;
        point_latencies.push(started.elapsed());
        if actual != payload(ordinal, arguments.payload_bytes) {
            return Err("point lookup disagrees with benchmark oracle".into());
        }
    }

    let expected_digest = expected_scan_digest(arguments.records, arguments.payload_bytes)?;
    let mut scan_latencies = Vec::with_capacity(arguments.scan_iterations);
    let mut scan_rows = 0;
    let mut scan_digest = String::new();
    for _ in 0..arguments.scan_iterations {
        let started = Instant::now();
        let (rows, digest) = scan(&*snapshot)?;
        scan_latencies.push(started.elapsed());
        if rows != arguments.records || digest != expected_digest {
            return Err("batch scan disagrees with benchmark oracle".into());
        }
        scan_rows = rows;
        scan_digest = digest;
    }

    let midpoint = arguments.records / 2;
    let delta_started = Instant::now();
    publish(
        &storage,
        u64::try_from(arguments.records + 1)?,
        &resource_id(midpoint)?,
        b"updated",
        MutationOperation::Put,
    )?;
    publish(
        &storage,
        u64::try_from(arguments.records + 2)?,
        &resource_id(midpoint + 1)?,
        b"",
        MutationOperation::Delete,
    )?;
    let delta_apply_micros = delta_started.elapsed().as_micros();
    let current = storage.snapshot(CommitSeq(u64::try_from(arguments.records + 2)?))?;
    if current.get(&resource_id(midpoint)?)? != Some(b"updated".to_vec())
        || current.get(&resource_id(midpoint + 1)?)?.is_some()
        || snapshot.get(&resource_id(midpoint)?)?
            != Some(payload(midpoint, arguments.payload_bytes))
    {
        return Err("base+delta snapshot visibility disagrees with oracle".into());
    }
    let post_delta_rows = count(&*current)?;
    if post_delta_rows != arguments.records - 1 {
        return Err("post-delta scan count disagrees with oracle".into());
    }

    Ok(Report {
        records: arguments.records,
        payload_bytes: arguments.payload_bytes,
        publish_seconds: publish_elapsed.as_secs_f64(),
        publishes_per_second: arguments.records as f64 / publish_elapsed.as_secs_f64(),
        checkpoint_micros,
        segment_bytes,
        reopen_micros,
        point_get: latency(&mut point_latencies),
        full_batch_scan: latency(&mut scan_latencies),
        scan_rows,
        scan_digest,
        delta_apply_micros,
        post_delta_rows,
    })
}

fn publish(
    storage: &LocalStorage,
    seq: u64,
    id: &ResourceId,
    payload: &[u8],
    operation: MutationOperation,
) -> Result<(), Box<dyn std::error::Error>> {
    let prepared = storage.prepare(&MutationBatch {
        mutations: vec![Mutation {
            resource_id: id.clone(),
            type_url: TYPE_URL.into(),
            schema_version: 1,
            operation,
            payload: payload.to_vec(),
        }],
    })?;
    storage.publish(
        prepared,
        CommitReceipt {
            commit_seq: CommitSeq(seq),
            durable_lsn: seq,
        },
    )?;
    Ok(())
}

fn scan(snapshot: &dyn SnapshotReader) -> Result<(usize, String), Box<dyn std::error::Error>> {
    let mut rows = 0usize;
    let mut hasher = blake3::Hasher::new();
    snapshot.scan_type_batches(TYPE_URL, 4_096, &mut |batch| {
        for row in batch {
            rows += 1;
            hasher.update(row.resource_id.as_str().as_bytes());
            hasher.update(&row.payload);
        }
        Ok(true)
    })?;
    Ok((rows, hasher.finalize().to_hex().to_string()))
}

fn count(snapshot: &dyn SnapshotReader) -> Result<usize, Box<dyn std::error::Error>> {
    let mut rows = 0usize;
    snapshot.scan_type_batches(TYPE_URL, 4_096, &mut |batch| {
        rows += batch.len();
        Ok(true)
    })?;
    Ok(rows)
}

fn expected_scan_digest(
    records: usize,
    payload_bytes: usize,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut hasher = blake3::Hasher::new();
    for ordinal in 0..records {
        hasher.update(resource_id(ordinal)?.as_str().as_bytes());
        hasher.update(&payload(ordinal, payload_bytes));
    }
    Ok(hasher.finalize().to_hex().to_string())
}

fn resource_id(ordinal: usize) -> Result<ResourceId, Box<dyn std::error::Error>> {
    Ok(ResourceId::parse(format!("storage-row-{ordinal:012}"))?)
}

fn payload(ordinal: usize, length: usize) -> Vec<u8> {
    let mut payload = vec![b'x'; length];
    let prefix = format!("row:{ordinal:012}:");
    let copied = prefix.len().min(payload.len());
    payload[..copied].copy_from_slice(&prefix.as_bytes()[..copied]);
    payload
}

fn latency(values: &mut [Duration]) -> Latency {
    values.sort_unstable();
    Latency {
        p50_micros: percentile(values, 50).as_micros(),
        p95_micros: percentile(values, 95).as_micros(),
        p99_micros: percentile(values, 99).as_micros(),
    }
}

fn percentile(values: &[Duration], percentile: usize) -> Duration {
    let index = (values.len() - 1) * percentile / 100;
    values[index]
}
