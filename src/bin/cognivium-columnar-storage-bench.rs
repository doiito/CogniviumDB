use std::path::PathBuf;
use std::time::{Duration, Instant};

use clap::Parser;
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, SnapshotReader, StorageEngine,
};
use cognivium_storage_local::{LocalStorage, LocalStorageConfig, RunLevelMetrics};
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
    #[arg(long, default_value_t = 10_000)]
    freeze_rows: usize,
    #[arg(long, default_value_t = 4)]
    compaction_fan_in: usize,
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
    freeze_rows: usize,
    compaction_fan_in: usize,
    publish_seconds: f64,
    publishes_per_second: f64,
    delta_flush_micros: u128,
    freezes_total: u64,
    compactions_total: u64,
    run_levels: Vec<RunLevelMetrics>,
    run_artifact_bytes: u64,
    run_managed_bytes: u64,
    run_physical_amplification_millis: u64,
    run_purged_files_total: u64,
    run_purged_bytes_total: u64,
    run_reopen_micros: u128,
    run_point_get: Latency,
    run_full_batch_scan: Latency,
    checkpoint_micros: u128,
    checkpoint_managed_bytes_before_reclaim: u64,
    reclaim_micros: u128,
    reclaimed_files: usize,
    reclaimed_bytes: u64,
    post_reclaim_active_bytes: u64,
    post_reclaim_managed_bytes: u64,
    post_reclaim_physical_amplification_millis: u64,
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
        || arguments.freeze_rows < 1_000
        || arguments.freeze_rows > 250_000
        || !(2..=16).contains(&arguments.compaction_fan_in)
    {
        return Err("records must be 10..=1000000, iterations positive, payload 1..=1MiB, freeze rows 1000..=250000 and fan-in 2..=16".into());
    }
    let report = run(&arguments)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn run(arguments: &Arguments) -> Result<Report, Box<dyn std::error::Error>> {
    let mut config = LocalStorageConfig::default();
    config.freeze_rows = arguments.freeze_rows;
    config.compaction_fan_in = arguments.compaction_fan_in;
    config.l0_hard_runs = (arguments.compaction_fan_in * 2).max(16);
    config.max_active_runs = config.l0_hard_runs.max(128);
    let storage = LocalStorage::open_with_config(&arguments.data_dir, config.clone())?;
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
    let flush_started = Instant::now();
    storage.flush_delta()?;
    let delta_flush_micros = flush_started.elapsed().as_micros();
    let run_state = storage.maintenance_snapshot()?;
    if run_state.durable_delta_watermark != CommitSeq(u64::try_from(arguments.records)?)
        || run_state.memtable_rows != 0
    {
        return Err("delta flush did not make the published head durable".into());
    }
    let run_artifact_bytes = active_bytes(&storage)?;
    drop(storage);

    let run_reopen_started = Instant::now();
    let storage = LocalStorage::open_with_config(&arguments.data_dir, config.clone())?;
    let run_snapshot = storage.snapshot(CommitSeq(u64::try_from(arguments.records)?))?;
    let run_reopen_micros = run_reopen_started.elapsed().as_micros();
    let expected_digest = expected_scan_digest(arguments.records, arguments.payload_bytes)?;
    let (run_point_get, run_full_batch_scan, run_rows, run_digest) =
        measure_snapshot(&*run_snapshot, arguments)?;
    if run_rows != arguments.records || run_digest != expected_digest {
        return Err("persistent run scan disagrees with benchmark oracle".into());
    }
    let checkpoint_started = Instant::now();
    storage.checkpoint(CommitSeq(u64::try_from(arguments.records)?))?;
    let checkpoint_micros = checkpoint_started.elapsed().as_micros();
    let before_reclaim = storage.maintenance_snapshot()?;
    if before_reclaim.retired_pending == 0 {
        return Err("pinned run snapshot did not defer retired file reclamation".into());
    }
    drop(run_snapshot);
    let reclaim_started = Instant::now();
    let reclaimed = storage.reclaim_storage()?;
    let reclaim_micros = reclaim_started.elapsed().as_micros();
    let after_reclaim = storage.maintenance_snapshot()?;
    if after_reclaim.retired_pending != 0
        || after_reclaim.managed_bytes != after_reclaim.active_bytes
    {
        return Err("storage reclamation did not converge to the active view".into());
    }
    let segment_bytes = storage
        .backup_files()?
        .iter()
        .try_fold(0u64, |bytes, path| {
            std::fs::metadata(path).map(|metadata| bytes.saturating_add(metadata.len()))
        })?;
    drop(storage);

    let reopen_started = Instant::now();
    let storage = LocalStorage::open_with_config(&arguments.data_dir, config)?;
    let snapshot = storage.snapshot(CommitSeq(u64::try_from(arguments.records)?))?;
    let reopen_micros = reopen_started.elapsed().as_micros();
    let (point_get, full_batch_scan, scan_rows, scan_digest) =
        measure_snapshot(&*snapshot, arguments)?;
    if scan_rows != arguments.records || scan_digest != expected_digest {
        return Err("base scan disagrees with benchmark oracle".into());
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
        freeze_rows: arguments.freeze_rows,
        compaction_fan_in: arguments.compaction_fan_in,
        publish_seconds: publish_elapsed.as_secs_f64(),
        publishes_per_second: arguments.records as f64 / publish_elapsed.as_secs_f64(),
        delta_flush_micros,
        freezes_total: run_state.freezes_total,
        compactions_total: run_state.compactions_total,
        run_levels: run_state.levels,
        run_artifact_bytes,
        run_managed_bytes: run_state.managed_bytes,
        run_physical_amplification_millis: run_state.physical_amplification_millis,
        run_purged_files_total: run_state.purged_files_total,
        run_purged_bytes_total: run_state.purged_bytes_total,
        run_reopen_micros,
        run_point_get,
        run_full_batch_scan,
        checkpoint_micros,
        checkpoint_managed_bytes_before_reclaim: before_reclaim.managed_bytes,
        reclaim_micros,
        reclaimed_files: reclaimed.purged_files,
        reclaimed_bytes: reclaimed.purged_bytes,
        post_reclaim_active_bytes: after_reclaim.active_bytes,
        post_reclaim_managed_bytes: after_reclaim.managed_bytes,
        post_reclaim_physical_amplification_millis: after_reclaim.physical_amplification_millis,
        segment_bytes,
        reopen_micros,
        point_get,
        full_batch_scan,
        scan_rows,
        scan_digest,
        delta_apply_micros,
        post_delta_rows,
    })
}

fn measure_snapshot(
    snapshot: &dyn SnapshotReader,
    arguments: &Arguments,
) -> Result<(Latency, Latency, usize, String), Box<dyn std::error::Error>> {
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
        let (rows, digest) = scan(snapshot)?;
        scan_latencies.push(started.elapsed());
        if rows != arguments.records || digest != expected_digest {
            return Err("batch scan disagrees with benchmark oracle".into());
        }
        scan_rows = rows;
        scan_digest = digest;
    }
    Ok((
        latency(&mut point_latencies),
        latency(&mut scan_latencies),
        scan_rows,
        scan_digest,
    ))
}

fn active_bytes(storage: &LocalStorage) -> Result<u64, Box<dyn std::error::Error>> {
    storage
        .backup_files()?
        .iter()
        .try_fold(0u64, |bytes, path| {
            std::fs::metadata(path)
                .map(|metadata| bytes.saturating_add(metadata.len()))
                .map_err(Into::into)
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
