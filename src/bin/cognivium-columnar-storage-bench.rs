use std::path::PathBuf;
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use cognivium_storage_api::{
    CommitReceipt, Mutation, MutationBatch, MutationOperation, SnapshotReader, StorageEngine,
};
use cognivium_storage_columnar::PayloadCompression;
use cognivium_storage_local::{LocalStorage, LocalStorageConfig, RunLevelMetrics};
use cognivium_types::{CommitSeq, ResourceId};
use serde::Serialize;

const TYPE_URL: &str = "cognivium.benchmark.row";
const OTHER_TYPE_URL: &str = "cognivium.benchmark.other";

#[derive(Debug, Clone, Copy, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum CompressionMode {
    Raw,
    #[value(alias = "zstd-level1")]
    AdaptiveZstdLevel1,
    #[value(alias = "lz4-fast")]
    AdaptiveLz4Fast,
}

impl From<CompressionMode> for PayloadCompression {
    fn from(value: CompressionMode) -> Self {
        match value {
            CompressionMode::Raw => Self::Raw,
            CompressionMode::AdaptiveZstdLevel1 => Self::AdaptiveZstdLevel1,
            CompressionMode::AdaptiveLz4Fast => Self::AdaptiveLz4Fast,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum, Serialize)]
#[serde(rename_all = "snake_case")]
enum PayloadPattern {
    Compressible,
    DeterministicRandom,
}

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
    #[arg(long, value_enum, default_value_t = PayloadPattern::Compressible)]
    payload_pattern: PayloadPattern,
    #[arg(long, default_value_t = 1)]
    match_every: usize,
    #[arg(long, default_value_t = 2_048)]
    row_group_rows: usize,
    #[arg(long, default_value_t = 32 * 1024)]
    payload_page_bytes: usize,
    #[arg(long, default_value_t = 1024 * 1024)]
    read_extent_bytes: usize,
    #[arg(long, value_enum, default_value_t = CompressionMode::Raw)]
    compression: CompressionMode,
    #[arg(long, default_value_t = 10_000)]
    freeze_rows: usize,
    #[arg(long, default_value_t = 4)]
    compaction_fan_in: usize,
    #[arg(long, default_value_t = 250_000)]
    base_segment_rows: usize,
    #[arg(long, default_value_t = 256 * 1024 * 1024)]
    base_segment_bytes: usize,
}

#[derive(Debug, Serialize)]
struct Latency {
    p50_micros: u128,
    p95_micros: u128,
    p99_micros: u128,
}

#[derive(Debug, Serialize)]
struct Report {
    architecture: &'static str,
    operating_system: &'static str,
    records: usize,
    payload_bytes: usize,
    payload_pattern: PayloadPattern,
    match_every: usize,
    row_group_rows: usize,
    payload_page_bytes: usize,
    read_extent_bytes: usize,
    compression: CompressionMode,
    freeze_rows: usize,
    compaction_fan_in: usize,
    base_segment_target_rows: usize,
    base_segment_target_bytes: usize,
    publish_seconds: f64,
    publishes_per_second: f64,
    delta_flush_micros: u128,
    freezes_total: u64,
    compactions_total: u64,
    last_compaction_input_rows: usize,
    last_compaction_input_bytes: usize,
    last_compaction_output_rows: usize,
    last_compaction_output_bytes: usize,
    last_compaction_max_buffered_rows: usize,
    last_compaction_max_buffered_bytes: usize,
    last_compaction_elapsed_micros: u64,
    compaction_max_input_rows: usize,
    compaction_max_input_bytes: usize,
    compaction_max_buffered_rows: usize,
    compaction_max_buffered_bytes: usize,
    run_levels: Vec<RunLevelMetrics>,
    run_artifact_bytes: u64,
    run_managed_bytes: u64,
    run_physical_amplification_millis: u64,
    run_purged_files_total: u64,
    run_purged_bytes_total: u64,
    run_reopen_micros: u128,
    run_point_get: Latency,
    run_full_batch_scan: Latency,
    run_source_file_readers: usize,
    run_source_format_v3_readers: usize,
    run_source_read_calls: u64,
    run_source_read_bytes: u64,
    run_source_read_errors: u64,
    run_lazy_metadata_read_calls: u64,
    run_lazy_metadata_read_bytes: u64,
    run_lazy_payload_materializations: u64,
    run_lazy_payload_read_pages: u64,
    run_lazy_payload_read_extents: u64,
    run_lazy_payload_extent_cache_hits: u64,
    run_lazy_payload_read_bytes: u64,
    run_lazy_payload_decoded_bytes: u64,
    run_lazy_payload_available_bytes: u64,
    run_lazy_payload_materialized_bytes: u64,
    checkpoint_micros: u128,
    checkpoint_internal_micros: u64,
    checkpoint_input_rows: usize,
    checkpoint_base_segments: usize,
    checkpoint_base_rows: u64,
    checkpoint_base_bytes: u64,
    checkpoint_min_segment_rows: u64,
    checkpoint_max_segment_rows: u64,
    checkpoint_average_segment_rows: u64,
    checkpoint_min_segment_bytes: u64,
    checkpoint_max_segment_bytes: u64,
    checkpoint_average_segment_bytes: u64,
    checkpoint_max_buffered_rows: usize,
    checkpoint_max_buffered_bytes: usize,
    checkpoint_encoded_bytes: usize,
    checkpoint_row_group_cache_registered_segments: usize,
    checkpoint_row_group_cache_registered_groups: usize,
    checkpoint_row_group_cache_registered_estimated_bytes: usize,
    checkpoint_row_group_cache_groups: usize,
    checkpoint_row_group_cache_estimated_bytes: usize,
    checkpoint_row_group_cache_pinned_groups: usize,
    checkpoint_row_group_cache_hits: u64,
    checkpoint_row_group_cache_misses: u64,
    checkpoint_row_group_cache_insertions: u64,
    checkpoint_row_group_cache_evictions: u64,
    checkpoint_row_group_cache_oversized_bypasses: u64,
    checkpoint_row_group_cache_capacity_bypasses: u64,
    checkpoint_row_group_cache_duplicate_decodes: u64,
    checkpoint_row_group_cache_pinned_eviction_skips: u64,
    checkpoint_source_file_readers: usize,
    checkpoint_source_read_calls: u64,
    checkpoint_source_read_bytes: u64,
    checkpoint_source_read_errors: u64,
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
    point_gets_measured: u64,
    point_base_readers_touched: u64,
    point_cache_registered_segments: usize,
    point_cache_registered_groups: usize,
    point_cache_registered_estimated_bytes: usize,
    point_cache_groups: usize,
    point_cache_estimated_bytes: usize,
    point_cache_pinned_groups: usize,
    point_cache_hits: u64,
    point_cache_misses: u64,
    point_cache_insertions: u64,
    point_cache_evictions: u64,
    point_cache_oversized_bypasses: u64,
    point_cache_capacity_bypasses: u64,
    point_cache_duplicate_decodes: u64,
    point_cache_pinned_eviction_skips: u64,
    point_source_file_readers: usize,
    point_source_format_v3_readers: usize,
    point_source_read_calls: u64,
    point_source_read_bytes: u64,
    point_source_read_errors: u64,
    point_lazy_metadata_read_calls: u64,
    point_lazy_metadata_read_bytes: u64,
    point_lazy_payload_materializations: u64,
    point_lazy_payload_read_pages: u64,
    point_lazy_payload_read_extents: u64,
    point_lazy_payload_extent_cache_hits: u64,
    point_lazy_payload_read_bytes: u64,
    point_lazy_payload_decoded_bytes: u64,
    point_lazy_payload_available_bytes: u64,
    point_lazy_payload_materialized_bytes: u64,
    full_batch_scan: Latency,
    scan_rows: usize,
    scan_digest: String,
    delta_apply_micros: u128,
    post_delta_rows: usize,
    rss_after_publish_kib: Option<u64>,
    rss_after_run_query_kib: Option<u64>,
    rss_after_checkpoint_kib: Option<u64>,
    rss_after_reclaim_kib: Option<u64>,
    rss_after_base_query_kib: Option<u64>,
    peak_rss_kib: Option<u64>,
    process_io: Option<ProcessIo>,
}

#[derive(Debug, Serialize)]
struct ProcessIo {
    read_characters: u64,
    write_characters: u64,
    read_syscalls: u64,
    write_syscalls: u64,
    storage_read_bytes: u64,
    storage_write_bytes: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    if arguments.records < 10
        || arguments.records > 1_000_000
        || arguments.point_iterations == 0
        || arguments.scan_iterations == 0
        || arguments.payload_bytes == 0
        || arguments.payload_bytes > 1024 * 1024
        || arguments.match_every == 0
        || arguments.match_every > arguments.records
        || arguments.row_group_rows == 0
        || arguments.row_group_rows > 65_536
        || arguments.payload_page_bytes < 16 * 1024
        || arguments.payload_page_bytes > 64 * 1024
        || !arguments.payload_page_bytes.is_power_of_two()
        || arguments.read_extent_bytes < 256 * 1024
        || arguments.read_extent_bytes > 4 * 1024 * 1024
        || !arguments.read_extent_bytes.is_power_of_two()
        || arguments.read_extent_bytes < arguments.payload_page_bytes
        || arguments.freeze_rows < 1_000
        || arguments.freeze_rows > 250_000
        || arguments.base_segment_rows == 0
        || arguments.base_segment_rows > 10_000_000
        || arguments.base_segment_bytes < 1024 * 1024
        || arguments.base_segment_bytes > 1024 * 1024 * 1024
        || !(2..=16).contains(&arguments.compaction_fan_in)
    {
        return Err("records must be 10..=1000000, iterations positive, payload 1..=1MiB, match-every 1..=records, row group rows 1..=65536, payload page a power-of-two 16..=64KiB, read extent a power-of-two 256KiB..=4MiB and not smaller than a page, freeze rows 1000..=250000, base rows 1..=10m, base bytes 1MiB..=1GiB and fan-in 2..=16".into());
    }
    let report = run(&arguments)?;
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn run(arguments: &Arguments) -> Result<Report, Box<dyn std::error::Error>> {
    let defaults = LocalStorageConfig::default();
    let mut columnar = defaults.columnar.clone();
    columnar.row_group_rows = arguments.row_group_rows;
    columnar.payload_page_bytes = arguments.payload_page_bytes;
    columnar.max_read_extent_bytes = arguments.read_extent_bytes;
    columnar.payload_compression = arguments.compression.into();
    let l0_hard_runs = (arguments.compaction_fan_in * 2).max(16);
    let config = LocalStorageConfig {
        columnar,
        freeze_rows: arguments.freeze_rows,
        compaction_fan_in: arguments.compaction_fan_in,
        l0_hard_runs,
        max_active_runs: l0_hard_runs.max(128),
        base_segment_target_rows: arguments.base_segment_rows,
        base_segment_target_bytes: arguments.base_segment_bytes,
        ..defaults
    };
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
            benchmark_type(ordinal, arguments.match_every),
            &payload(ordinal, arguments.payload_bytes, arguments.payload_pattern),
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
    let rss_after_publish_kib = process_status_kib("VmRSS:");
    drop(storage);

    let run_reopen_started = Instant::now();
    let storage = LocalStorage::open_with_config(&arguments.data_dir, config.clone())?;
    let run_snapshot = storage.snapshot(CommitSeq(u64::try_from(arguments.records)?))?;
    let run_reopen_micros = run_reopen_started.elapsed().as_micros();
    let expected_digest = expected_scan_digest(
        arguments.records,
        arguments.payload_bytes,
        arguments.match_every,
        arguments.payload_pattern,
    )?;
    let expected_rows = arguments.records.div_ceil(arguments.match_every);
    let (run_point_get, run_full_batch_scan, run_rows, run_digest) =
        measure_snapshot(&*run_snapshot, arguments)?;
    if run_rows != expected_rows || run_digest != expected_digest {
        return Err("persistent run scan disagrees with benchmark oracle".into());
    }
    let run_query_state = storage.maintenance_snapshot()?;
    let rss_after_run_query_kib = process_status_kib("VmRSS:");
    let checkpoint_started = Instant::now();
    storage.checkpoint(CommitSeq(u64::try_from(arguments.records)?))?;
    let checkpoint_micros = checkpoint_started.elapsed().as_micros();
    let before_reclaim = storage.maintenance_snapshot()?;
    if before_reclaim.retired_pending == 0 {
        return Err("pinned run snapshot did not defer retired file reclamation".into());
    }
    let rss_after_checkpoint_kib = process_status_kib("VmRSS:");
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
    let rss_after_reclaim_kib = process_status_kib("VmRSS:");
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
    if scan_rows != expected_rows || scan_digest != expected_digest {
        return Err("base scan disagrees with benchmark oracle".into());
    }
    let base_query_state = storage.maintenance_snapshot()?;
    if base_query_state.point_gets_total != u64::try_from(arguments.point_iterations)?
        || base_query_state.point_base_readers_touched_total
            != u64::try_from(arguments.point_iterations)?
    {
        return Err("multi-base point routing touched an unexpected number of readers".into());
    }
    let rss_after_base_query_kib = process_status_kib("VmRSS:");

    let midpoint = arguments.records / 2;
    let delta_started = Instant::now();
    publish(
        &storage,
        u64::try_from(arguments.records + 1)?,
        &resource_id(midpoint)?,
        benchmark_type(midpoint, arguments.match_every),
        b"updated",
        MutationOperation::Put,
    )?;
    publish(
        &storage,
        u64::try_from(arguments.records + 2)?,
        &resource_id(midpoint + 1)?,
        benchmark_type(midpoint + 1, arguments.match_every),
        b"",
        MutationOperation::Delete,
    )?;
    let delta_apply_micros = delta_started.elapsed().as_micros();
    let current = storage.snapshot(CommitSeq(u64::try_from(arguments.records + 2)?))?;
    if current.get(&resource_id(midpoint)?)? != Some(b"updated".to_vec())
        || current.get(&resource_id(midpoint + 1)?)?.is_some()
        || snapshot.get(&resource_id(midpoint)?)?
            != Some(payload(
                midpoint,
                arguments.payload_bytes,
                arguments.payload_pattern,
            ))
    {
        return Err("base+delta snapshot visibility disagrees with oracle".into());
    }
    let post_delta_rows = count(&*current)?;
    let expected_post_delta =
        expected_rows - usize::from(is_match(midpoint + 1, arguments.match_every));
    if post_delta_rows != expected_post_delta {
        return Err("post-delta scan count disagrees with oracle".into());
    }

    Ok(Report {
        architecture: std::env::consts::ARCH,
        operating_system: std::env::consts::OS,
        records: arguments.records,
        payload_bytes: arguments.payload_bytes,
        payload_pattern: arguments.payload_pattern,
        match_every: arguments.match_every,
        row_group_rows: arguments.row_group_rows,
        payload_page_bytes: arguments.payload_page_bytes,
        read_extent_bytes: arguments.read_extent_bytes,
        compression: arguments.compression,
        freeze_rows: arguments.freeze_rows,
        compaction_fan_in: arguments.compaction_fan_in,
        base_segment_target_rows: arguments.base_segment_rows,
        base_segment_target_bytes: arguments.base_segment_bytes,
        publish_seconds: publish_elapsed.as_secs_f64(),
        publishes_per_second: arguments.records as f64 / publish_elapsed.as_secs_f64(),
        delta_flush_micros,
        freezes_total: run_state.freezes_total,
        compactions_total: run_state.compactions_total,
        last_compaction_input_rows: run_state.last_compaction_input_rows,
        last_compaction_input_bytes: run_state.last_compaction_input_bytes,
        last_compaction_output_rows: run_state.last_compaction_output_rows,
        last_compaction_output_bytes: run_state.last_compaction_output_bytes,
        last_compaction_max_buffered_rows: run_state.last_compaction_max_buffered_rows,
        last_compaction_max_buffered_bytes: run_state.last_compaction_max_buffered_bytes,
        last_compaction_elapsed_micros: run_state.last_compaction_elapsed_micros,
        compaction_max_input_rows: run_state.compaction_max_input_rows,
        compaction_max_input_bytes: run_state.compaction_max_input_bytes,
        compaction_max_buffered_rows: run_state.compaction_max_buffered_rows,
        compaction_max_buffered_bytes: run_state.compaction_max_buffered_bytes,
        run_levels: run_state.levels,
        run_artifact_bytes,
        run_managed_bytes: run_state.managed_bytes,
        run_physical_amplification_millis: run_state.physical_amplification_millis,
        run_purged_files_total: run_state.purged_files_total,
        run_purged_bytes_total: run_state.purged_bytes_total,
        run_reopen_micros,
        run_point_get,
        run_full_batch_scan,
        run_source_file_readers: run_query_state.source_file_readers,
        run_source_format_v3_readers: run_query_state.source_format_v3_readers,
        run_source_read_calls: run_query_state.source_read_calls,
        run_source_read_bytes: run_query_state.source_read_bytes,
        run_source_read_errors: run_query_state.source_read_errors,
        run_lazy_metadata_read_calls: run_query_state.lazy_metadata_read_calls,
        run_lazy_metadata_read_bytes: run_query_state.lazy_metadata_read_bytes,
        run_lazy_payload_materializations: run_query_state.lazy_payload_materializations,
        run_lazy_payload_read_pages: run_query_state.lazy_payload_read_pages,
        run_lazy_payload_read_extents: run_query_state.lazy_payload_read_extents,
        run_lazy_payload_extent_cache_hits: run_query_state.lazy_payload_extent_cache_hits,
        run_lazy_payload_read_bytes: run_query_state.lazy_payload_read_bytes,
        run_lazy_payload_decoded_bytes: run_query_state.lazy_payload_decoded_bytes,
        run_lazy_payload_available_bytes: run_query_state.lazy_payload_available_bytes,
        run_lazy_payload_materialized_bytes: run_query_state.lazy_payload_materialized_bytes,
        checkpoint_micros,
        checkpoint_internal_micros: before_reclaim.last_checkpoint_elapsed_micros,
        checkpoint_input_rows: before_reclaim.last_checkpoint_input_rows,
        checkpoint_base_segments: before_reclaim.base_segments,
        checkpoint_base_rows: before_reclaim.base_rows,
        checkpoint_base_bytes: before_reclaim.base_bytes,
        checkpoint_min_segment_rows: before_reclaim.base_min_segment_rows,
        checkpoint_max_segment_rows: before_reclaim.base_max_segment_rows,
        checkpoint_average_segment_rows: before_reclaim.base_average_segment_rows,
        checkpoint_min_segment_bytes: before_reclaim.base_min_segment_bytes,
        checkpoint_max_segment_bytes: before_reclaim.base_max_segment_bytes,
        checkpoint_average_segment_bytes: before_reclaim.base_average_segment_bytes,
        checkpoint_max_buffered_rows: before_reclaim.last_checkpoint_max_buffered_rows,
        checkpoint_max_buffered_bytes: before_reclaim.last_checkpoint_max_buffered_bytes,
        checkpoint_encoded_bytes: before_reclaim.last_checkpoint_encoded_bytes,
        checkpoint_row_group_cache_registered_segments: before_reclaim
            .row_group_cache_registered_segments,
        checkpoint_row_group_cache_registered_groups: before_reclaim
            .row_group_cache_registered_groups,
        checkpoint_row_group_cache_registered_estimated_bytes: before_reclaim
            .row_group_cache_registered_estimated_bytes,
        checkpoint_row_group_cache_groups: before_reclaim.row_group_cache_groups,
        checkpoint_row_group_cache_estimated_bytes: before_reclaim.row_group_cache_estimated_bytes,
        checkpoint_row_group_cache_pinned_groups: before_reclaim.row_group_cache_pinned_groups,
        checkpoint_row_group_cache_hits: before_reclaim.row_group_cache_hits,
        checkpoint_row_group_cache_misses: before_reclaim.row_group_cache_misses,
        checkpoint_row_group_cache_insertions: before_reclaim.row_group_cache_insertions,
        checkpoint_row_group_cache_evictions: before_reclaim.row_group_cache_evictions,
        checkpoint_row_group_cache_oversized_bypasses: before_reclaim
            .row_group_cache_oversized_bypasses,
        checkpoint_row_group_cache_capacity_bypasses: before_reclaim
            .row_group_cache_capacity_bypasses,
        checkpoint_row_group_cache_duplicate_decodes: before_reclaim
            .row_group_cache_duplicate_decodes,
        checkpoint_row_group_cache_pinned_eviction_skips: before_reclaim
            .row_group_cache_pinned_eviction_skips,
        checkpoint_source_file_readers: before_reclaim.source_file_readers,
        checkpoint_source_read_calls: before_reclaim.source_read_calls,
        checkpoint_source_read_bytes: before_reclaim.source_read_bytes,
        checkpoint_source_read_errors: before_reclaim.source_read_errors,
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
        point_gets_measured: base_query_state.point_gets_total,
        point_base_readers_touched: base_query_state.point_base_readers_touched_total,
        point_cache_registered_segments: base_query_state.row_group_cache_registered_segments,
        point_cache_registered_groups: base_query_state.row_group_cache_registered_groups,
        point_cache_registered_estimated_bytes: base_query_state
            .row_group_cache_registered_estimated_bytes,
        point_cache_groups: base_query_state.row_group_cache_groups,
        point_cache_estimated_bytes: base_query_state.row_group_cache_estimated_bytes,
        point_cache_pinned_groups: base_query_state.row_group_cache_pinned_groups,
        point_cache_hits: base_query_state.row_group_cache_hits,
        point_cache_misses: base_query_state.row_group_cache_misses,
        point_cache_insertions: base_query_state.row_group_cache_insertions,
        point_cache_evictions: base_query_state.row_group_cache_evictions,
        point_cache_oversized_bypasses: base_query_state.row_group_cache_oversized_bypasses,
        point_cache_capacity_bypasses: base_query_state.row_group_cache_capacity_bypasses,
        point_cache_duplicate_decodes: base_query_state.row_group_cache_duplicate_decodes,
        point_cache_pinned_eviction_skips: base_query_state.row_group_cache_pinned_eviction_skips,
        point_source_file_readers: base_query_state.source_file_readers,
        point_source_format_v3_readers: base_query_state.source_format_v3_readers,
        point_source_read_calls: base_query_state.source_read_calls,
        point_source_read_bytes: base_query_state.source_read_bytes,
        point_source_read_errors: base_query_state.source_read_errors,
        point_lazy_metadata_read_calls: base_query_state.lazy_metadata_read_calls,
        point_lazy_metadata_read_bytes: base_query_state.lazy_metadata_read_bytes,
        point_lazy_payload_materializations: base_query_state.lazy_payload_materializations,
        point_lazy_payload_read_pages: base_query_state.lazy_payload_read_pages,
        point_lazy_payload_read_extents: base_query_state.lazy_payload_read_extents,
        point_lazy_payload_extent_cache_hits: base_query_state.lazy_payload_extent_cache_hits,
        point_lazy_payload_read_bytes: base_query_state.lazy_payload_read_bytes,
        point_lazy_payload_decoded_bytes: base_query_state.lazy_payload_decoded_bytes,
        point_lazy_payload_available_bytes: base_query_state.lazy_payload_available_bytes,
        point_lazy_payload_materialized_bytes: base_query_state.lazy_payload_materialized_bytes,
        full_batch_scan,
        scan_rows,
        scan_digest,
        delta_apply_micros,
        post_delta_rows,
        rss_after_publish_kib,
        rss_after_run_query_kib,
        rss_after_checkpoint_kib,
        rss_after_reclaim_kib,
        rss_after_base_query_kib,
        peak_rss_kib: peak_rss_kib(),
        process_io: process_io(),
    })
}

fn peak_rss_kib() -> Option<u64> {
    process_status_kib("VmHWM:")
}

fn process_status_kib(name: &str) -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    status.lines().find_map(|line| {
        line.strip_prefix(name)?
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    })
}

fn process_io() -> Option<ProcessIo> {
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    let value = |name: &str| {
        io.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            (key == name).then(|| value.trim().parse().ok()).flatten()
        })
    };
    Some(ProcessIo {
        read_characters: value("rchar")?,
        write_characters: value("wchar")?,
        read_syscalls: value("syscr")?,
        write_syscalls: value("syscw")?,
        storage_read_bytes: value("read_bytes")?,
        storage_write_bytes: value("write_bytes")?,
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
        if actual != payload(ordinal, arguments.payload_bytes, arguments.payload_pattern) {
            return Err("point lookup disagrees with benchmark oracle".into());
        }
    }
    let expected_digest = expected_scan_digest(
        arguments.records,
        arguments.payload_bytes,
        arguments.match_every,
        arguments.payload_pattern,
    )?;
    let expected_rows = arguments.records.div_ceil(arguments.match_every);
    let mut scan_latencies = Vec::with_capacity(arguments.scan_iterations);
    let mut scan_rows = 0;
    let mut scan_digest = String::new();
    for _ in 0..arguments.scan_iterations {
        let started = Instant::now();
        let (rows, digest) = scan(snapshot)?;
        scan_latencies.push(started.elapsed());
        if rows != expected_rows || digest != expected_digest {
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
    type_url: &str,
    payload: &[u8],
    operation: MutationOperation,
) -> Result<(), Box<dyn std::error::Error>> {
    let prepared = storage.prepare(&MutationBatch {
        mutations: vec![Mutation {
            resource_id: id.clone(),
            type_url: type_url.into(),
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
    match_every: usize,
    pattern: PayloadPattern,
) -> Result<String, Box<dyn std::error::Error>> {
    let mut hasher = blake3::Hasher::new();
    for ordinal in 0..records {
        if !is_match(ordinal, match_every) {
            continue;
        }
        hasher.update(resource_id(ordinal)?.as_str().as_bytes());
        hasher.update(&payload(ordinal, payload_bytes, pattern));
    }
    Ok(hasher.finalize().to_hex().to_string())
}

fn benchmark_type(ordinal: usize, match_every: usize) -> &'static str {
    if is_match(ordinal, match_every) {
        TYPE_URL
    } else {
        OTHER_TYPE_URL
    }
}

fn is_match(ordinal: usize, match_every: usize) -> bool {
    ordinal.checked_rem(match_every) == Some(0)
}

fn resource_id(ordinal: usize) -> Result<ResourceId, Box<dyn std::error::Error>> {
    Ok(ResourceId::parse(format!("storage-row-{ordinal:012}"))?)
}

fn payload(ordinal: usize, length: usize, pattern: PayloadPattern) -> Vec<u8> {
    let mut payload = match pattern {
        PayloadPattern::Compressible => vec![b'x'; length],
        PayloadPattern::DeterministicRandom => deterministic_random_payload(ordinal, length),
    };
    let prefix = format!("row:{ordinal:012}:");
    let copied = prefix.len().min(payload.len());
    payload[..copied].copy_from_slice(&prefix.as_bytes()[..copied]);
    payload
}

fn deterministic_random_payload(ordinal: usize, length: usize) -> Vec<u8> {
    let mut state = (ordinal as u64)
        .wrapping_add(1)
        .wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut output = vec![0u8; length];
    for chunk in output.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
    }
    output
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
